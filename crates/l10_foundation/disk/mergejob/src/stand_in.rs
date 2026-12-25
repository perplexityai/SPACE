//! Stand-ins for everything the driver calls: served lists in memory, and a
//! helper, a control plane and a store that answer as they are told.

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use pplx_space_disk_merge::{
    BuildOutcome, BuildRequest, ClearRequest, Config, Helper, HelperGate, JOB_FILE, LayerIds,
    ListLayer, RegisterOutcome, Registry, RegistryOutcome, RegistryRequest, UploadOutcome,
    UploadRequest, Uploader, merged_file_name,
};
use tempfile::TempDir;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use uuid::Uuid;

use crate::{Driver, Served, ServedLists};

/// The list version that the control plane answers to every register.
pub(crate) const LIST_VERSION: u64 = 41;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Call {
    Build,
    Register,
    Upload,
    Clear,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mode {
    Answer,
    /// No answer, ever.
    Hang,
    /// The call fails or cannot be reached.
    Fail,
    /// The helper or the upload finds a difference.
    Differ,
    /// The control plane says no.
    Refuse,
    /// The call panics.
    Panic,
}

struct Vol {
    directory: TempDir,
    list: Vec<ListLayer>,
    moved: bool,
    epoch: u64,
}

#[derive(Default)]
struct Script {
    modes: HashMap<(Uuid, Call), Mode>,
    calls: Vec<(Uuid, Call, Instant)>,
}

pub(crate) struct World {
    lists: Mutex<BTreeMap<Uuid, Vol>>,
    script: Mutex<Script>,
    changes: watch::Sender<u64>,
    next_id: AtomicU64,
    passes: AtomicU64,
}

pub(crate) type TestDriver = Driver<World, World, World, World>;

/// One process: a driver and the task that runs it.
pub(crate) struct Process {
    pub(crate) driver: Arc<TestDriver>,
    task: JoinHandle<()>,
}

impl Process {
    pub(crate) async fn stop(self) {
        self.task.abort();
        assert!(self.task.await.unwrap_err().is_cancelled());
    }
}

pub(crate) fn volume(n: u128) -> Uuid {
    Uuid::from_u128(n)
}

impl World {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            lists: Mutex::default(),
            script: Mutex::default(),
            changes: watch::Sender::new(0),
            next_id: AtomicU64::new(1_000),
            passes: AtomicU64::new(0),
        })
    }

    pub(crate) fn start(self: &Arc<Self>) -> Process {
        let driver = Arc::new(Driver::new(
            Arc::clone(self),
            Arc::clone(self),
            Arc::clone(self),
            Arc::clone(self),
            self.clone(),
            HelperGate::new(NonZeroUsize::MIN),
            Config::default(),
        ));
        let running = Arc::clone(&driver);
        let task = tokio::spawn(async move { running.run().await });
        Process { driver, task }
    }

    fn lists(&self) -> MutexGuard<'_, BTreeMap<Uuid, Vol>> {
        self.lists.lock().unwrap()
    }

    fn script(&self) -> MutexGuard<'_, Script> {
        self.script.lock().unwrap()
    }

    fn changed(&self) {
        self.changes.send_modify(|n| *n += 1);
    }

    fn id(&self) -> Uuid {
        Uuid::from_u128(u128::from(self.next_id.fetch_add(1, Ordering::Relaxed)))
    }

    /// Serves a new volume with this many layers of one size.
    pub(crate) fn serve(&self, volume: Uuid, layers: usize) {
        self.lists().insert(
            volume,
            Vol {
                directory: tempfile::tempdir().unwrap(),
                list: Vec::new(),
                moved: false,
                epoch: 0,
            },
        );
        self.seal(volume, layers);
    }

    /// The volume leaves and is served again with the same id and layers,
    /// with no look of the driver between.
    pub(crate) fn serve_anew(&self, volume: Uuid) {
        {
            let mut lists = self.lists();
            let found = lists.get_mut(&volume).unwrap();
            found.directory = tempfile::tempdir().unwrap();
            found.epoch += 1;
        }
        self.changed();
    }

    /// Cuts the list back to its oldest `layers` layers.
    pub(crate) fn cut(&self, volume: Uuid, layers: usize) {
        self.lists().get_mut(&volume).unwrap().list.truncate(layers);
        self.changed();
    }

    pub(crate) fn epoch(&self, volume: Uuid) -> u64 {
        self.lists()[&volume].epoch
    }

    pub(crate) fn unserve(&self, volume: Uuid) {
        self.lists().remove(&volume);
        self.changed();
    }

    /// A save that adds `layers` layers. One that wrote nothing adds none
    /// and sends no change.
    pub(crate) fn seal(&self, volume: Uuid, layers: usize) {
        if layers == 0 {
            return;
        }
        let new: Vec<ListLayer> = (0..layers)
            .map(|_| {
                let id = self.id();
                ListLayer {
                    id,
                    size: 10,
                    holds_point: false,
                    mappings: 0,
                    digest: Some(format!("{:064x}", id.as_u128())),
                    file: Some(format!("{id}.layer")),
                    key: Some(format!("key-{id}")),
                }
            })
            .collect();
        self.lists().get_mut(&volume).unwrap().list.extend(new);
        self.changed();
    }

    pub(crate) fn edit(&self, volume: Uuid, edit: impl FnMut(&mut ListLayer)) {
        self.lists()
            .get_mut(&volume)
            .unwrap()
            .list
            .iter_mut()
            .for_each(edit);
        self.changed();
    }

    pub(crate) fn mark_moved(&self, volume: Uuid) {
        self.lists().get_mut(&volume).unwrap().moved = true;
        self.changed();
    }

    /// How often a driver looked over the served volumes.
    pub(crate) fn passes(&self) -> u64 {
        self.passes.load(Ordering::Relaxed)
    }

    pub(crate) fn layers(&self, volume: Uuid) -> usize {
        self.lists()[&volume].list.len()
    }

    pub(crate) fn set(&self, volume: Uuid, call: Call, mode: Mode) {
        self.script().modes.insert((volume, call), mode);
    }

    pub(crate) fn times(&self, volume: Uuid, call: Call) -> Vec<Instant> {
        self.script()
            .calls
            .iter()
            .filter(|(v, c, _)| (*v, *c) == (volume, call))
            .map(|(_, _, at)| *at)
            .collect()
    }

    /// Waits until the call was made `count` times in all.
    pub(crate) async fn until(&self, volume: Uuid, call: Call, count: usize) {
        for _ in 0..100_000 {
            if self.times(volume, call).len() >= count {
                return;
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        panic!("{call:?} was not called {count} times");
    }

    /// A seal that takes the offer, if there is one: the record first, then
    /// the driver, under the list's lock.
    pub(crate) fn adopt(&self, process: &Process, volume: Uuid) -> bool {
        let mut lists = self.lists();
        let epoch = lists[&volume].epoch;
        let Some(offer) = process.driver.ready_merge(volume, epoch).unwrap() else {
            return false;
        };
        assert_eq!(offer.list_version, LIST_VERSION);
        let list = &mut lists.get_mut(&volume).unwrap().list;
        let first = list.iter().position(|l| l.id == offer.run[0]).unwrap();
        let merged = ListLayer {
            id: offer.merged,
            size: offer.size,
            holds_point: false,
            mappings: 0,
            digest: Some(offer.digest),
            file: Some(offer.file),
            key: Some(offer.key),
        };
        list.splice(first..first + offer.run.len(), [merged]);
        process.driver.adopted(volume, offer.merged).unwrap();
        drop(lists);
        self.changed();
        true
    }

    /// The id of the merged layer and the tries of the job file.
    pub(crate) fn job(&self, volume: Uuid) -> (String, u64) {
        let path = self.lists()[&volume].directory.path().join(JOB_FILE);
        let text = fs::read_to_string(path).unwrap();
        let after = |name: &str| {
            let (_, rest) = text.split_once(name).unwrap();
            rest.trim_start_matches([':', '"', ' '])
                .split(['"', ',', '}'])
                .next()
                .unwrap()
                .to_owned()
        };
        (after("\"merged\""), after("\"tries\"").parse().unwrap())
    }

    /// Puts a list version into the job file, which holds none yet.
    pub(crate) fn save_list_version(&self, volume: Uuid, version: u64) {
        let path = self.lists()[&volume].directory.path().join(JOB_FILE);
        let text = fs::read_to_string(&path).unwrap();
        let rest = text.strip_prefix('{').unwrap();
        fs::write(path, format!("{{\"list_version\":{version},{rest}")).unwrap();
    }

    pub(crate) fn job_text(&self, volume: Uuid) -> String {
        let path = self.lists()[&volume].directory.path().join(JOB_FILE);
        fs::read_to_string(path).unwrap()
    }

    pub(crate) fn write_job_file(&self, volume: Uuid, bytes: &[u8]) {
        let path = self.lists()[&volume].directory.path().join(JOB_FILE);
        fs::write(path, bytes).unwrap();
    }

    /// Each file of the volume's directory with its bytes.
    pub(crate) fn files(&self, volume: Uuid) -> BTreeMap<String, Vec<u8>> {
        fs::read_dir(self.lists()[&volume].directory.path())
            .unwrap()
            .map(|entry| {
                let entry = entry.unwrap();
                let name = entry.file_name().into_string().unwrap();
                (name, fs::read(entry.path()).unwrap())
            })
            .collect()
    }

    async fn call(&self, volume: Uuid, call: Call) -> Mode {
        let mode = {
            let mut script = self.script();
            script.calls.push((volume, call, Instant::now()));
            script
                .modes
                .get(&(volume, call))
                .copied()
                .unwrap_or(Mode::Answer)
        };
        assert!(mode != Mode::Panic, "the stand-in panics");
        if mode == Mode::Hang {
            std::future::pending::<()>().await;
        }
        mode
    }
}

impl ServedLists for World {
    fn volumes(&self) -> Vec<Uuid> {
        self.passes.fetch_add(1, Ordering::Relaxed);
        self.lists().keys().copied().collect()
    }

    fn with_served(&self, volume: Uuid, f: &mut dyn FnMut(Served<'_>)) {
        if let Some(found) = self.lists().get(&volume) {
            f(Served {
                directory: found.directory.path(),
                list: &found.list,
                fence: 7,
                moved: found.moved,
                epoch: found.epoch,
            });
        }
    }

    fn changes(&self) -> watch::Receiver<u64> {
        self.changes.subscribe()
    }
}

impl Helper for World {
    async fn build(&self, request: &BuildRequest) -> BuildOutcome {
        let volume = self
            .lists()
            .iter()
            .find(|(_, v)| v.directory.path() == request.directory)
            .map(|(id, _)| *id)
            .unwrap();
        match self.call(volume, Call::Build).await {
            Mode::Answer => {
                fs::write(request.directory.join(&request.file), b"merged").unwrap();
                BuildOutcome::Built {
                    size: request.run.iter().map(|layer| layer.size).sum(),
                    digest: format!("{:064x}", request.merged.as_u128()),
                }
            }
            Mode::Differ => BuildOutcome::Mismatch,
            _ => BuildOutcome::Failed {
                reason: "helper failed".to_owned(),
            },
        }
    }
}

fn unreachable() -> RegistryOutcome {
    RegistryOutcome::Unreachable {
        reason: "no answer".to_owned(),
    }
}

impl Registry for World {
    async fn register(&self, request: RegistryRequest<'_>) -> RegisterOutcome {
        match self.call(request.volume, Call::Register).await {
            Mode::Answer => RegisterOutcome::Done {
                list_version: Some(LIST_VERSION),
            },
            Mode::Refuse => RegisterOutcome::Refused {
                reason: "a point".to_owned(),
            },
            _ => RegisterOutcome::Unreachable {
                reason: "no answer".to_owned(),
            },
        }
    }

    async fn clear(&self, request: ClearRequest<'_>) -> RegistryOutcome {
        match self.call(request.volume, Call::Clear).await {
            Mode::Answer => RegistryOutcome::Done,
            _ => unreachable(),
        }
    }
}

impl Uploader for World {
    async fn upload(&self, request: &UploadRequest) -> UploadOutcome {
        assert_eq!(
            request.path.file_name().unwrap().to_str(),
            Some(merged_file_name(request.merged).as_str())
        );
        match self.call(request.volume, Call::Upload).await {
            Mode::Answer => UploadOutcome::Stored {
                key: format!("stored/{}", request.merged),
            },
            Mode::Differ => UploadOutcome::Differs {
                reason: "not the file".to_owned(),
            },
            _ => UploadOutcome::Unreachable {
                reason: "no answer".to_owned(),
            },
        }
    }
}

impl LayerIds for World {
    fn new_layer_id(&self) -> Uuid {
        self.id()
    }
}
