//! Stand-ins for everything the driver calls: served lists in memory, and a
//! helper, a control plane and a store that answer as they are told.

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Waker};
use std::time::Duration;

use pplx_space_disk_merge::{
    BuildOutcome, BuildRequest, ClearRequest, Config, Helper, HelperGate, JOB_FILE, Layer,
    LayerIds, ListLayer, Offer, RegisterOutcome, Registry, RegistryOutcome, RegistryRequest,
    UploadOutcome, UploadRequest, Uploader, merged_file_name,
};
use tempfile::TempDir;
use tokio::runtime::Handle;
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use uuid::Uuid;

use crate::{Detach, Driver, Error, Served, ServedLists};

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
    /// The call answers once the test releases it.
    Held,
    /// The serving ends and the next one starts, in the same directory and
    /// with no change sent, and then the call answers. Once.
    EndsTheStay,
}

/// The caller's lock of the lists, held by a test.
pub(crate) struct Lists<'a>(MutexGuard<'a, BTreeMap<Uuid, Vol>>);

impl Lists<'_> {
    pub(crate) fn end(&self, volume: Uuid) {
        self.0[&volume].ended.store(true, Ordering::Release);
    }
}

struct Vol {
    directory: TempDir,
    list: Vec<ListLayer>,
    moved: bool,
    epoch: u64,
    ended: Arc<AtomicBool>,
}

impl Vol {
    /// Ends this serving and starts the next.
    fn next_stay(&mut self) {
        self.ended.store(true, Ordering::Release);
        self.ended = Arc::default();
        self.epoch += 1;
    }
}

#[derive(Default)]
struct Script {
    modes: HashMap<(Uuid, Call), Mode>,
    calls: Vec<(Uuid, Call, Instant)>,
    /// When the future of a call that hangs was dropped.
    dropped: Vec<(Uuid, Call, Instant)>,
    uploads: Vec<UploadRequest>,
    /// A call during which the record names a move.
    moves: Option<(Uuid, Call)>,
    /// A call during which the serving ends, with no next one yet.
    ends: Option<(Uuid, Call)>,
    files_at_move: BTreeMap<String, Vec<u8>>,
}

/// Lives as long as the future of a call that hangs.
struct Hung<'a> {
    world: &'a World,
    volume: Uuid,
    call: Call,
}

impl Drop for Hung<'_> {
    fn drop(&mut self) {
        let at = (self.volume, self.call, Instant::now());
        self.world.script().dropped.push(at);
    }
}

pub(crate) struct World {
    lists: Mutex<BTreeMap<Uuid, Vol>>,
    script: Mutex<Script>,
    changes: watch::Sender<u64>,
    next_id: AtomicU64,
    passes: AtomicU64,
    /// How often a driver asked for the lock of the lists.
    reached: AtomicU64,
    released: Semaphore,
    jump: Mutex<Option<Jump>>,
    in_volumes: Mutex<Option<Hook>>,
    after_look: Mutex<Option<Hook>>,
}

type Hook = Box<dyn FnOnce() + Send>;

/// Does something inside a pass, after the look at one volume.
struct Jump {
    volume: Uuid,
    /// A pass asks for a volume twice: to order it, then to look at it.
    asked: u8,
    then: Then,
}

enum Then {
    /// Moves the paused clock on.
    Advance(Duration),
    /// A save adds one layer to the volume.
    Seal,
    /// Runs what the test gave.
    Run(Box<dyn FnOnce() + Send>),
}

pub(crate) type TestDriver = Driver<World, World, World, World>;

/// One process: a driver and the task that runs it.
pub(crate) struct Process {
    pub(crate) driver: Arc<TestDriver>,
    world: Arc<World>,
    task: JoinHandle<()>,
}

impl Process {
    pub(crate) async fn stop(self) {
        self.task.abort();
        assert!(self.task.await.unwrap_err().is_cancelled());
    }

    /// Drops the call of `run` and makes another on the same driver.
    pub(crate) async fn run_again(self) -> Process {
        let Process {
            driver,
            world,
            task,
        } = self;
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        let running = Arc::clone(&driver);
        let task = tokio::spawn(async move { running.run().await });
        Process {
            driver,
            world,
            task,
        }
    }

    /// Asks for the offer of a save on the list as it is.
    pub(crate) fn ready_merge(&self, volume: Uuid, epoch: u64) -> Result<Option<Offer>, Error> {
        let list = self.world.list(volume);
        self.driver.ready_merge(volume, epoch, &list)
    }

    pub(crate) fn offer(&self, volume: Uuid, epoch: u64) -> Option<Uuid> {
        let offer = self.ready_merge(volume, epoch).unwrap();
        offer.map(|offer| offer.merged)
    }

    pub(crate) fn moved(&self, volume: Uuid, epoch: u64) -> Result<(), String> {
        self.driver
            .moved(volume, epoch)
            .map_err(|error| format!("{error:?}"))
    }

    pub(crate) fn drop_job(&self, volume: Uuid, epoch: u64) -> Result<(), String> {
        self.driver
            .drop_job(volume, epoch)
            .map_err(|error| format!("{error:?}"))
    }

    pub(crate) fn detach(&self, volume: Uuid, epoch: u64) -> Result<Detach, String> {
        self.driver
            .detach(volume, epoch)
            .map_err(|error| format!("{error:?}"))
    }

    pub(crate) fn list_cut(
        &self,
        volume: Uuid,
        epoch: u64,
        removed: &[Uuid],
    ) -> Result<(), String> {
        self.driver
            .list_cut(volume, epoch, removed)
            .map_err(|error| format!("{error:?}"))
    }

    pub(crate) fn adopted(&self, volume: Uuid, epoch: u64, merged: Uuid) -> Result<(), String> {
        self.driver
            .adopted(volume, epoch, merged)
            .map_err(|error| format!("{error:?}"))
    }

    pub(crate) fn refused(&self, volume: Uuid, epoch: u64, merged: Uuid) -> Result<(), String> {
        self.driver
            .refused(volume, epoch, merged)
            .map_err(|error| format!("{error:?}"))
    }

    pub(crate) fn not_taken(&self, volume: Uuid, epoch: u64, merged: Uuid) -> Result<(), String> {
        self.driver
            .not_taken(volume, epoch, merged)
            .map_err(|error| format!("{error:?}"))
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
            reached: AtomicU64::new(0),
            released: Semaphore::new(0),
            jump: Mutex::default(),
            in_volumes: Mutex::default(),
            after_look: Mutex::default(),
        })
    }

    pub(crate) fn start(self: &Arc<Self>) -> Process {
        self.start_with_acts_on(None)
    }

    pub(crate) fn start_with_acts_on(self: &Arc<Self>, acts: Option<Handle>) -> Process {
        self.start_with_places(NonZeroUsize::MIN, acts)
    }

    /// With `places` builds at the helper gate at a time.
    pub(crate) fn start_with_places(
        self: &Arc<Self>,
        places: NonZeroUsize,
        acts: Option<Handle>,
    ) -> Process {
        let driver = Arc::new(Driver::new(
            Arc::clone(self),
            Arc::clone(self),
            Arc::clone(self),
            Arc::clone(self),
            self.clone(),
            HelperGate::new(places),
            Config::default(),
        ));
        *driver.acts_on.lock().unwrap() = acts;
        let running = Arc::clone(&driver);
        let task = tokio::spawn(async move { running.run().await });
        Process {
            driver,
            world: Arc::clone(self),
            task,
        }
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
                ended: Arc::default(),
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
            found.next_stay();
        }
        self.changed();
    }

    /// As [`Self::serve_anew`], but the volume keeps its directory.
    pub(crate) fn serve_again_in_place(&self, volume: Uuid) {
        self.lists().get_mut(&volume).unwrap().next_stay();
        self.changed();
    }

    /// Sets the flag of the serving, which stays in the served list.
    pub(crate) fn set_ended(&self, volume: Uuid) {
        self.lists()[&volume].ended.store(true, Ordering::Release);
    }

    /// A next serving that is given the flag of the one before.
    pub(crate) fn next_epoch_with_the_same_flag(&self, volume: Uuid) {
        self.lists().get_mut(&volume).unwrap().epoch += 1;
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
        if let Some(gone) = self.lists().remove(&volume) {
            gone.ended.store(true, Ordering::Release);
        }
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

    /// While `call` runs, the record names the move and no change is sent.
    pub(crate) fn move_during(&self, volume: Uuid, call: Call) {
        self.script().moves = Some((volume, call));
    }

    /// The serving ends while `call` runs, before its answer.
    pub(crate) fn end_during(&self, volume: Uuid, call: Call) {
        self.script().ends = Some((volume, call));
    }

    /// The files of the volume when the record named the move.
    pub(crate) fn files_at_move(&self) -> BTreeMap<String, Vec<u8>> {
        self.script().files_at_move.clone()
    }

    /// Call it while the driver waits: its next pass takes this long more
    /// from the look at `volume` on.
    pub(crate) fn jump_in_the_next_pass(&self, volume: Uuid, by: Duration) {
        self.arm(volume, Then::Advance(by));
    }

    /// Call it while the driver waits: its next pass finds one layer more in
    /// `volume` only after it has looked at it.
    pub(crate) fn seal_in_the_next_pass(&self, volume: Uuid) {
        self.arm(volume, Then::Seal);
    }

    /// Runs `then` in the next pass, after the look at `volume`.
    pub(crate) fn run_in_the_next_pass(&self, volume: Uuid, then: impl FnOnce() + Send + 'static) {
        self.arm(volume, Then::Run(Box::new(then)));
    }

    /// Runs `then` once, after the next pass has taken the list of volumes.
    pub(crate) fn run_in_the_next_volumes(&self, then: impl FnOnce() + Send + 'static) {
        *self.in_volumes.lock().unwrap() = Some(Box::new(then));
        self.changed();
    }

    /// Runs `then` once, after the next call of `with_served` has returned
    /// from the driver. Sends no change.
    pub(crate) fn run_after_the_next_look(&self, then: impl FnOnce() + Send + 'static) {
        *self.after_look.lock().unwrap() = Some(Box::new(then));
    }

    fn arm(&self, volume: Uuid, then: Then) {
        *self.jump.lock().unwrap() = Some(Jump {
            volume,
            asked: 0,
            then,
        });
        self.changed();
    }

    pub(crate) fn ids(&self, volume: Uuid) -> Vec<Uuid> {
        self.lists()[&volume].list.iter().map(|l| l.id).collect()
    }

    fn jump_if_looked(&self, volume: Uuid) {
        let then = {
            let mut jump = self.jump.lock().unwrap();
            let Some(armed) = jump.as_mut().filter(|j| j.volume == volume) else {
                return;
            };
            armed.asked += 1;
            if armed.asked < 2 {
                return;
            }
            jump.take().map(|armed| armed.then)
        };
        let Some(then) = then else {
            return;
        };
        match then {
            Then::Advance(by) => {
                // The first poll moves the clock; the rest only yields.
                let mut advance = pin!(tokio::time::advance(by));
                let _ = advance
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()));
            }
            Then::Seal => self.seal(volume, 1),
            Then::Run(run) => run(),
        }
    }

    pub(crate) fn hold_lists(&self) -> Lists<'_> {
        Lists(self.lists())
    }

    pub(crate) fn reached(&self) -> u64 {
        self.reached.load(Ordering::SeqCst)
    }

    /// Lets one held call answer.
    pub(crate) fn release(&self) {
        self.released.add_permits(1);
    }

    pub(crate) fn job_path(&self, volume: Uuid) -> PathBuf {
        self.lists()[&volume].directory.path().join(JOB_FILE)
    }

    /// The list of `volume` as the pick sees it.
    pub(crate) fn pick_layers(&self, volume: Uuid) -> Vec<Layer> {
        self.lists()[&volume]
            .list
            .iter()
            .map(|layer| Layer {
                id: layer.id,
                size: layer.size,
                holds_point: layer.holds_point,
                mappings: layer.mappings,
                unproven: layer.digest.is_none(),
                stored: layer.key.is_some(),
            })
            .collect()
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

    pub(crate) fn dropped(&self, volume: Uuid, call: Call) -> Vec<Instant> {
        self.script()
            .dropped
            .iter()
            .filter(|(v, c, _)| (*v, *c) == (volume, call))
            .map(|(_, _, at)| *at)
            .collect()
    }

    /// What the store was asked to take from `volume`.
    pub(crate) fn uploads(&self, volume: Uuid) -> Vec<UploadRequest> {
        self.script()
            .uploads
            .iter()
            .filter(|request| request.volume == volume)
            .cloned()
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

    /// A seal that was given back lands after all, and no one tells the driver.
    pub(crate) fn land(&self, volume: Uuid, offer: &Offer) {
        let mut lists = self.lists();
        let list = &mut lists.get_mut(&volume).unwrap().list;
        let first = list.iter().position(|l| l.id == offer.run[0]).unwrap();
        let merged = ListLayer {
            id: offer.merged,
            size: offer.size,
            holds_point: false,
            mappings: 0,
            digest: Some(offer.digest.clone()),
            file: Some(offer.file.clone()),
            key: Some(offer.key.clone()),
        };
        list.splice(first..first + offer.run.len(), [merged]);
        drop(lists);
        self.changed();
    }

    /// A seal that takes the offer, if there is one: the record first, then
    /// the driver, under the list's lock.
    pub(crate) fn adopt(&self, process: &Process, volume: Uuid) -> bool {
        let mut lists = self.lists();
        let epoch = lists[&volume].epoch;
        let list = &lists[&volume].list;
        let Some(offer) = process.driver.ready_merge(volume, epoch, list).unwrap() else {
            return false;
        };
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
        process.adopted(volume, epoch, offer.merged).unwrap();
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

    /// The layers of the volume, or none for a volume that is not served.
    pub(crate) fn list(&self, volume: Uuid) -> Vec<ListLayer> {
        let found = self.lists().get(&volume).map(|v| v.list.clone());
        found.unwrap_or_default()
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
        let due = self.script().moves == Some((volume, call));
        if due {
            self.lists().get_mut(&volume).unwrap().moved = true;
            let files = self.files(volume);
            let mut script = self.script();
            script.moves = None;
            script.files_at_move = files;
        }
        assert!(mode != Mode::Panic, "the stand-in panics");
        let ends = self.script().ends == Some((volume, call));
        if ends {
            self.script().ends = None;
            self.set_ended(volume);
        }
        if mode == Mode::EndsTheStay {
            self.script().modes.remove(&(volume, call));
            self.lists().get_mut(&volume).unwrap().next_stay();
            return Mode::Answer;
        }
        if mode == Mode::Held {
            self.released.acquire().await.unwrap().forget();
            // The test may have said by now how the call is answered.
            let mode = self.script().modes.get(&(volume, call)).copied();
            return mode.filter(|m| *m != Mode::Held).unwrap_or(Mode::Answer);
        }
        if mode == Mode::Hang {
            let _hung = Hung {
                world: self,
                volume,
                call,
            };
            std::future::pending::<()>().await;
        }
        mode
    }
}

impl ServedLists for World {
    fn volumes(&self) -> Vec<Uuid> {
        self.reached.fetch_add(1, Ordering::SeqCst);
        self.passes.fetch_add(1, Ordering::Relaxed);
        let volumes = self.lists().keys().copied().collect();
        let then = self.in_volumes.lock().unwrap().take();
        if let Some(then) = then {
            then();
        }
        volumes
    }

    fn with_served(&self, volume: Uuid, f: &mut dyn FnMut(Served<'_>)) {
        self.reached.fetch_add(1, Ordering::SeqCst);
        if let Some(found) = self.lists().get(&volume) {
            f(Served {
                directory: found.directory.path(),
                list: &found.list,
                fence: 7,
                attachment: Uuid::from_u128(8),
                moved: found.moved,
                epoch: found.epoch,
                ended: &found.ended,
            });
        }
        let then = self.after_look.lock().unwrap().take();
        if let Some(then) = then {
            then();
        }
        self.jump_if_looked(volume);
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
            Mode::Answer => RegisterOutcome::Done,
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
            Mode::Refuse => RegistryOutcome::Refused {
                reason: "not this serving's row".to_owned(),
            },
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
        self.script().uploads.push(request.clone());
        match self.call(request.volume, Call::Upload).await {
            Mode::Answer => UploadOutcome::Stored {
                key: format!("stored/{}", request.merged),
            },
            Mode::Differ => UploadOutcome::Differs {
                reason: "not the file".to_owned(),
            },
            Mode::Refuse => UploadOutcome::Refused {
                reason: "too large".to_owned(),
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
