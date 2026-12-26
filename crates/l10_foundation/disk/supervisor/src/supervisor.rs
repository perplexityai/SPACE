//! The supervisor and its verbs.

use std::collections::{HashMap, HashSet};
use std::future::pending;
use std::io;
use std::os::unix::fs::DirBuilderExt as _;
#[cfg(test)]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use pplx_space_disk_record::{FailReason, Layer, Phase, Record, RecordDir, RecordError, WriteFile};
use pplx_space_keyed_lock::KeyedLock;
#[cfg(test)]
use tokio::sync::Notify;
use tokio::sync::{OnceCell, RwLock, RwLockReadGuard, watch};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::Instant;
use uuid::Uuid;

use crate::control::{Control, ControlError, Health, MgrPhase};
use crate::scan::{Scan, read_record, scan};
#[cfg(test)]
use crate::sweep::Hook;
use crate::sweep::{StartReport, sweep};
use crate::sync::{DeviceSync, Hold, Job, ServeId};
use crate::{
    CloseError, Config, Devices, Ended, Endpoint, Error, FillError, Host, HostState, MgrSpec,
    OwnerTags, StartFailure, Unreadable, VolumeList, Why, after, metrics, within,
};

/// The mode of a volume's directory that the supervisor makes.
const DIRECTORY_MODE: u32 = 0o700;
/// The text for a fill that does not answer.
const NO_ANSWER: &str = "no answer within the limit";

/// The volume to serve, as the caller gives it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VolumeSpec {
    /// The volume.
    pub id: Uuid,
    /// The one that the volume is served to.
    pub holder: String,
    /// The volume's bind counter.
    pub bind_counter: u64,
    /// The version of the volume's list of layers.
    pub list_version: u64,
    /// A counter of the caller; the record stores it.
    pub node_counter: u64,
    /// The sealed layers, oldest first.
    pub layers: Vec<Layer>,
    /// The file that takes the volume's writes.
    pub write: WriteFile,
}

/// How a stop ends the program.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopMode {
    /// Ask the program to end; kill it when that passes the stop's limit.
    Clean,
    /// Kill the program at once.
    Forced,
}

/// How a stop went.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Stopped {
    /// The program answered the request to end.
    pub clean_answered: bool,
    /// The program was killed.
    pub killed: bool,
    /// What became of the device, after the program was gone.
    pub device: DeviceEnd,
}

/// What the caller of [`Supervisor::forget`] says of the volume.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ForgetMode {
    /// The volume lives on. A record that names a layer with no key stays.
    VolumeKept,
    /// The volume was deleted, so no layer of it is needed again.
    VolumeDeleted,
}

/// What became of a volume's device at a stop or a forget.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeviceEnd {
    /// The device is ended.
    Ended,
    /// There was no device.
    NotThere,
    /// The device is another's and stays. This is an answer only for a volume
    /// that failed as not ours; for any other it is [`Error::Device`].
    NotOurs,
    /// No answer within [`Config::device_limit`]. The device is not known to
    /// be ended; the call to end it runs on.
    NotInTime,
}

/// The end of a device that was asked for.
type Ending = watch::Receiver<Option<Result<Ended, String>>>;

fn runs(end: &Ending) -> bool {
    end.borrow().is_none() && end.has_changed().is_ok()
}

/// How far a volume is, as the supervisor holds it in memory. It can be
/// behind the host: the supervisor does not watch a program.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VolumeState {
    /// The record says starting.
    Starting,
    /// The program serves the volume at this endpoint.
    Serving(Endpoint),
    /// The record says serving, and the program is gone or answers
    /// otherwise.
    Lost,
    /// The record says stopping.
    Stopping,
    /// The volume failed for this reason.
    Failed(FailReason),
}

/// The fills that a [`Supervisor`] acts through.
#[derive(Clone)]
pub struct Parts {
    /// Starts and ends the programs.
    pub host: Arc<dyn Host>,
    /// Calls a program.
    pub control: Arc<dyn Control>,
    /// Names the block device of a device ID.
    pub devices: Arc<dyn Devices>,
    /// Gives the tag of a new device.
    pub tags: Arc<dyn OwnerTags>,
    /// Holds a device open and syncs it.
    pub sync: Arc<dyn DeviceSync>,
}

/// A point of a verb. A test stops a supervisor at one, as the end of its
/// process would.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Step {
    ServeRecorded,
    ServeStarted,
    ServeDeviceEnded,
    StopRecorded,
    StopKilled,
    StopDeviceEnded,
    ForgetChecked,
    ForgetDeviceEnded,
    ForgetRemoved,
    SyncAsked,
    SyncFailed,
    RestAsked,
    RestRecorded,
    ReplaceChecked,
    ReplaceRecorded,
}

/// What [`Supervisor::open`] found for one record of this boot.
///
/// `running` is what the host says. It is `true` also when the host could
/// not say, so that the caller stops the program before anything else.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Found {
    /// The record says serving and the program serves the same device: the
    /// volume is served at this endpoint.
    Adopted(Endpoint),
    /// The record says serving and the program is gone or answers
    /// otherwise, for this reason. The volume has no endpoint.
    Lost(String),
    /// The record says starting. A repeat of the serve goes on with it.
    Starting {
        /// Whether the program runs.
        running: bool,
    },
    /// The record says stopping. A repeat of the stop ends it.
    Stopping {
        /// Whether the program runs.
        running: bool,
    },
    /// The record says failed.
    Failed {
        /// Whether the program runs.
        running: bool,
    },
}

/// What [`Supervisor::open`] found under the volumes root.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenReport {
    /// The volumes of this boot, in the order of their IDs.
    pub volumes: Vec<(Uuid, Found)>,
    /// The names of the directories that hold a record of another boot.
    /// Nothing more of them was read and nothing was changed.
    pub stale: Vec<String>,
    /// The entries that could not be read as a volume.
    pub unreadable: Vec<Unreadable>,
}

/// One volume in memory. A later task that watches a volume keeps its own
/// state here.
pub(crate) struct Entry {
    pub(crate) device_id: u32,
    pub(crate) owner_tag: u64,
    state: VolumeState,
    /// The open device, from before the endpoint is answered to the stop.
    pub(crate) held: Option<Arc<Hold>>,
    /// The last sync of the device.
    pub(crate) job: Option<Job>,
    /// The last end of the device.
    ending: Option<Ending>,
    /// Set when a flush of this serve failed, before the record says so.
    pub(crate) flush_failed: bool,
    /// Set when the record says that this serve failed.
    pub(crate) failure_recorded: bool,
}

impl Entry {
    fn new((device_id, owner_tag): ServeId, state: VolumeState) -> Self {
        Self {
            device_id,
            owner_tag,
            state,
            held: None,
            job: None,
            ending: None,
            flush_failed: false,
            failure_recorded: false,
        }
    }
}

/// What a test does with the volumes root after its sync.
#[cfg(test)]
pub(crate) type RootSync = Arc<dyn Fn(&std::fs::File) -> io::Result<()> + Send + Sync>;

pub(crate) struct Inner {
    pub(crate) config: Config,
    host: Arc<dyn Host>,
    pub(crate) control: Arc<dyn Control>,
    devices: Arc<dyn Devices>,
    pub(crate) tags: Arc<dyn OwnerTags>,
    sync: Arc<dyn DeviceSync>,
    /// A count that grows with each change of a volume's state.
    changes: watch::Sender<u64>,
    /// One lock for each volume: its verbs run one at a time.
    pub(crate) locks: Arc<KeyedLock<Uuid>>,
    /// An entry for each record of this boot, in every phase.
    entries: Mutex<HashMap<Uuid, Entry>>,
    /// Device IDs of forgotten volumes whose device is another's.
    foreign: Mutex<HashSet<u32>>,
    /// Whether the supervisor is closed. A step that writes holds it
    /// shared; the close takes it alone.
    closed: Arc<RwLock<bool>>,
    /// Set, under the lock of `entries`, when a close has looked for the
    /// failed flushes that no record says.
    pub(crate) close_looked: AtomicBool,
    /// Set by a test: run by each change of a record before its work.
    #[cfg(test)]
    pub(crate) at_change: Mutex<Option<Hook>>,
    /// Set by a test: the next change of a record does its work and ends as
    /// one whose directory sync failed.
    #[cfg(test)]
    fail_next_change: AtomicBool,
    /// Set by a test: each change of the record of a volume in here fails
    /// before its work.
    #[cfg(test)]
    pub(crate) unwritable: Mutex<HashSet<Uuid>>,
    /// Set by a test: the read of a record that brings this count to zero
    /// fails. Zero fails no read.
    #[cfg(test)]
    pub(crate) reads_to_a_failure: AtomicUsize,
    /// The report of the start. It is set when the start is done.
    started: OnceCell<StartReport>,
    #[cfg(test)]
    pub(crate) before_removal: Mutex<Option<Hook>>,
    /// The volumes whose failed start is about to get the mark.
    pub(crate) marking: Mutex<HashSet<Uuid>>,
    /// The step at which a test stops the supervisor, and where it is told.
    #[cfg(test)]
    pub(crate) stop_at: Mutex<Option<(Step, Arc<Notify>)>>,
    /// Lets the task at that step go on.
    #[cfg(test)]
    pub(crate) go: Notify,
    /// Set by a test: called with the volumes root after each sync of it.
    #[cfg(test)]
    pub(crate) at_root_sync: Mutex<Option<RootSync>>,
}

/// The proof that a close waits: held for one step that writes.
type Gate<'a> = RwLockReadGuard<'a, bool>;

/// The supervisor of the ublk-mgr programs of the volumes under one root.
/// A clone is another handle to the same supervisor.
#[derive(Clone)]
pub struct Supervisor {
    pub(crate) inner: Arc<Inner>,
}

pub(crate) async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, Error> {
    let done = tokio::task::spawn_blocking(work).await;
    done.map_err(|error| Error::Task(error.to_string()))
}

fn record_error(volume: Uuid, source: RecordError) -> Error {
    match source {
        RecordError::OtherBoot => Error::OtherBoot { volume },
        source => Error::Record { volume, source },
    }
}

/// Whether `spec` asks for the serve that `record` is of. A later change
/// edits a record's list of layers in place; this function is the one
/// place that says what the same serve is, and nothing else compares a
/// spec with a record.
fn same_serve(record: &Record, spec: &VolumeSpec) -> Result<(), Why> {
    if record.bind_counter != spec.bind_counter {
        return Err(Why::OtherBind);
    }
    let same = record.holder == spec.holder
        && record.list_version == spec.list_version
        && record.node_counter == spec.node_counter
        && record.layers.len() == spec.layers.len()
        // A replace takes over a key, a local file and its digest that the
        // list did not give; a repeat of that serve gives none again.
        && record.layers.iter().zip(&spec.layers).all(|(here, asked)| here.is_listed_as(asked))
        && record.write == spec.write;
    if same { Ok(()) } else { Err(Why::OtherSpec) }
}

/// Why a forget that keeps the volume keeps `record` too.
fn kept_for(record: &Record) -> Option<Why> {
    let unstored = record.layers.iter().any(|layer| layer.key.is_none());
    unstored.then_some(Why::LayerNotStored)
}

/// Whether the program that answers is the one of the record.
fn ours(device_id: u32, owner_tag: u64, health: &Health) -> Result<(), StartFailure> {
    if (health.device_id, health.owner_tag) == (device_id, owner_tag) {
        return Ok(());
    }
    Err(StartFailure::NotOurs {
        device_id: health.device_id,
        owner_tag: health.owner_tag,
    })
}

impl Inner {
    pub(crate) fn marks(&self) -> MutexGuard<'_, HashSet<Uuid>> {
        self.marking.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn entries(&self) -> MutexGuard<'_, HashMap<Uuid, Entry>> {
        self.entries.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Notes the state of a serve of the volume. An entry of the same serve
    /// keeps its open device.
    pub(crate) fn note(&self, volume: Uuid, serve: ServeId, state: VolumeState) {
        let mut entries = self.entries();
        match entries.get_mut(&volume) {
            Some(entry) if (entry.device_id, entry.owner_tag) == serve => {
                if entry.state == state {
                    return;
                }
                entry.state = state;
            }
            _ => drop(entries.insert(volume, Entry::new(serve, state))),
        }
        drop(entries);
        self.changed();
    }

    /// Adds the entry that the open found.
    fn insert(&self, volume: Uuid, entry: Entry) {
        self.entries().insert(volume, entry);
        self.changed();
    }

    /// Forgets the volume's entry, and so frees its device ID.
    fn remove_entry(&self, volume: Uuid) {
        let entry = self.entries().remove(&volume);
        if entry.is_some() {
            self.changed();
        }
    }

    fn changed(&self) {
        self.changes.send_modify(|count| *count += 1);
    }

    /// Keeps `hold` as the volume's open device.
    fn keep(&self, volume: Uuid, hold: Arc<Hold>) {
        if let Some(entry) = self.entries().get_mut(&volume) {
            entry.held = Some(hold);
        }
    }

    /// Gives up the volume's open device. Nothing waits for its close.
    fn let_go(&self, volume: Uuid) {
        if let Some(entry) = self.entries().get_mut(&volume) {
            entry.held = None;
            entry.job = None;
        }
    }

    /// Opens the device, unless the volume holds one already. A device that
    /// is opened here is kept only if, after the open, its ID still has the
    /// endpoint's numbers and the program still says that it is ours.
    async fn hold(
        &self,
        volume: Uuid,
        (device_id, owner_tag): ServeId,
        endpoint: &Endpoint,
    ) -> Result<Arc<Hold>, StartFailure> {
        let held = self
            .entries()
            .get(&volume)
            .and_then(|entry| entry.held.clone());
        if let Some(held) = held {
            return Ok(held);
        }
        let opened = self.sync.open(endpoint).await;
        let device = opened.map_err(|error| StartFailure::Open(error.to_string()))?;
        // Dropped on a thread of its own when a check below fails.
        let hold = Arc::new(Hold::new(device));
        let named = self.devices.number(device_id).await;
        let named = named.map_err(|error| StartFailure::Devices(error.to_string()))?;
        let (opened, named) = ((endpoint.major, endpoint.minor), (named.major, named.minor));
        if named != opened {
            return Err(StartFailure::Renumbered { opened, named });
        }
        let health = self.health(volume, self.config.control_limit).await;
        let health = health.map_err(|error| StartFailure::NoAnswer {
            last: error.to_string(),
        })?;
        ours(device_id, owner_tag, &health)?;
        // It can have stopped serving while the device was opened.
        match health.phase {
            MgrPhase::Serving => Ok(hold),
            MgrPhase::Starting => Err(StartFailure::NoAnswer {
                last: "the program starts".to_owned(),
            }),
            MgrPhase::Stopping => Err(StartFailure::MgrStopping),
            MgrPhase::Failed(reason) => Err(StartFailure::MgrFailed(reason)),
        }
    }

    /// Writes a failed flush that is not in the record yet, before a verb
    /// acts on the record. The caller holds the volume's lock. A write that
    /// fails makes the call an error, and each time it is logged. `true`
    /// means that the record, as the caller read it, did not say failed.
    pub(crate) async fn settle(&self, volume: Uuid, record: &mut Record) -> Result<bool, Error> {
        let serve = (record.device_id, record.owner_tag);
        let mut news = false;
        if self.flush_failed(volume, serve) {
            let written = self.fail(volume, serve).await;
            let written = written.inspect_err(|_| {
                tracing::error!(
                    %volume,
                    "a failed flush could not be written to the volume's record, \
                     so the call did nothing more"
                );
            });
            news = !matches!(record.phase, Phase::Failed(_));
            record.phase = Phase::Failed(written?);
        }
        Ok(news)
    }

    /// The serves with a failed flush that no record is known to say, in
    /// the order of their volumes.
    fn unrecorded(entries: &HashMap<Uuid, Entry>) -> Vec<(Uuid, ServeId)> {
        let unrecorded = |(volume, entry): (&Uuid, &Entry)| {
            let serve = (entry.device_id, entry.owner_tag);
            (entry.flush_failed && !entry.failure_recorded).then_some((*volume, serve))
        };
        let mut found: Vec<_> = entries.iter().filter_map(unrecorded).collect();
        found.sort_unstable();
        found
    }

    /// Begins, for each volume with a failed flush that its record may not
    /// say, one write of the failure into the record. It waits for no
    /// volume's lock: the verb that holds one writes the failure itself or
    /// meets [`Error::Closed`]. Each write is a task of its own, so that one
    /// that hangs holds up no other.
    fn record_failures(self: &Arc<Self>) -> Vec<JoinHandle<()>> {
        // After a close, or with one that waits, nothing more is written.
        if self.usable().is_err() {
            return Vec::new();
        }
        let record = |(volume, serve)| {
            let inner = Arc::clone(self);
            tokio::spawn(async move {
                let Ok(_held) = inner.locks.owned_gate(volume).try_lock() else {
                    return;
                };
                // The close names a volume whose write failed.
                drop(inner.fail(volume, serve).await);
            })
        };
        let found = Self::unrecorded(&self.entries());
        found.into_iter().map(record).collect()
    }

    fn foreign(&self) -> MutexGuard<'_, HashSet<u32>> {
        self.foreign.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether an end of the volume's device has no answer yet.
    fn ending(&self, volume: Uuid) -> bool {
        let entries = self.entries();
        let ending = entries.get(&volume).and_then(|entry| entry.ending.as_ref());
        ending.is_some_and(runs)
    }

    /// The end of the serve's device that has no answer yet, or a new one.
    /// The caller holds the volume's lock.
    fn begin_end(&self, volume: Uuid, serve: ServeId) -> Ending {
        let mut entries = self.entries();
        let mut entry = entries
            .get_mut(&volume)
            .filter(|entry| (entry.device_id, entry.owner_tag) == serve);
        let asked = entry.as_ref().and_then(|entry| entry.ending.clone());
        if let Some(asked) = asked.filter(runs) {
            return asked;
        }
        let (answer, ending) = watch::channel(None);
        if let Some(entry) = entry.as_mut() {
            entry.ending = Some(ending.clone());
        }
        let (devices, (device_id, owner_tag)) = (Arc::clone(&self.devices), serve);
        tokio::spawn(async move {
            let ended = devices.end(device_id, owner_tag).await;
            answer.send_replace(Some(ended.map_err(|error| error.to_string())));
        });
        ending
    }

    /// Ends the device of one serve of the volume, whose record is in `phase`.
    /// `held` is the volume's lock: it is given up before the wait.
    pub(crate) async fn end_device(
        &self,
        held: impl Sized,
        volume: Uuid,
        serve: ServeId,
        phase: Phase,
    ) -> Result<DeviceEnd, Error> {
        // A close waits for this step, as for a call that ends a program.
        let _writing = self.writing().await?;
        let mut ending = self.begin_end(volume, serve);
        drop(held);
        let limit = after(self.config.device_limit);
        let answered = within(limit, ending.wait_for(Option::is_some)).await;
        let Some(answered) = answered.map(|answer| answer.ok().and_then(|end| end.clone())) else {
            return Ok(DeviceEnd::NotInTime);
        };
        let failed = |source: String| Error::Device {
            volume,
            source: source.into(),
        };
        let lost = || Error::Task("the end of a device had no answer".to_owned());
        match answered.ok_or_else(lost)?.map_err(failed)? {
            Ended::Ended => Ok(DeviceEnd::Ended),
            Ended::NotThere => Ok(DeviceEnd::NotThere),
            Ended::NotOurs if phase == Phase::Failed(FailReason::NotOurs) => Ok(DeviceEnd::NotOurs),
            Ended::NotOurs => Err(failed("the device has another owner tag".to_owned())),
        }
    }

    /// Does nothing outside this crate's tests, where it can stop the calling
    /// task until the test lets it go.
    pub(crate) async fn at(&self, step: Step) {
        #[cfg(test)]
        {
            let told = {
                let stop = self.stop_at.lock().unwrap_or_else(PoisonError::into_inner);
                let told = stop.as_ref().filter(|(at, _)| *at == step);
                told.map(|(_, told)| Arc::clone(told))
            };
            if let Some(told) = told {
                told.notify_one();
                self.go.notified().await;
            }
        }
        #[cfg(not(test))]
        let _ = step;
    }

    /// `Ok` until the supervisor is closed, or a close waits.
    pub(crate) fn usable(&self) -> Result<(), Error> {
        match self.closed.try_read() {
            Ok(closed) if !*closed => Ok(()),
            _ => Err(Error::Closed),
        }
    }

    /// `Ok` when the start is done.
    fn started(&self, volume: Uuid) -> Result<(), Error> {
        if self.started.initialized() {
            Ok(())
        } else {
            Err(Error::NotStarted { volume })
        }
    }

    #[cfg(test)]
    pub(crate) fn hook(&self) -> Option<Hook> {
        let hook = self.before_removal.lock();
        hook.unwrap_or_else(PoisonError::into_inner).clone()
    }

    /// Takes the gate for one step that writes. A close waits until the
    /// gate is dropped; after a close there is no gate.
    pub(crate) async fn writing(&self) -> Result<Gate<'_>, Error> {
        let gate = self.closed.read().await;
        if *gate { Err(Error::Closed) } else { Ok(gate) }
    }

    /// Runs one call that acts on a program, as one step that writes.
    async fn step<T>(&self, call: impl Future<Output = T>) -> Result<T, Error> {
        let _gate = self.writing().await?;
        Ok(call.await)
    }

    /// Reads the volume's record.
    pub(crate) async fn read(&self, volume: Uuid) -> Result<Option<Record>, Error> {
        let (root, boot_id) = (
            self.config.volumes_root.clone(),
            self.config.boot_id.clone(),
        );
        let read = blocking(move || read_record(&root, volume, &boot_id)).await?;
        #[cfg(test)]
        let read = {
            let left = self.reads_to_a_failure.load(SeqCst);
            self.reads_to_a_failure
                .store(left.saturating_sub(1), SeqCst);
            match left {
                1 => Err(RecordError::Io(io::Error::other("a test failed this read"))),
                _ => read,
            }
        };
        read.map_err(|source| record_error(volume, source))
    }

    /// Runs one change of the volume's record; with `make` it makes the
    /// volume's directory first.
    pub(crate) async fn change(
        &self,
        _gate: &Gate<'_>,
        volume: Uuid,
        make: bool,
        work: impl FnOnce(&RecordDir) -> Result<(), RecordError> + Send + 'static,
    ) -> Result<(), Error> {
        let directory = self.config.directory_of(volume);
        let root = self.config.volumes_root.clone();
        #[cfg(test)]
        let at_root_sync = {
            let hook = self.at_root_sync.lock();
            hook.unwrap_or_else(PoisonError::into_inner).clone()
        };
        #[cfg(test)]
        let at_change = {
            let hook = self.at_change.lock();
            hook.unwrap_or_else(PoisonError::into_inner).clone()
        };
        #[cfg(test)]
        let unwritable = {
            let volumes = self.unwritable.lock();
            let volumes = volumes.unwrap_or_else(PoisonError::into_inner);
            volumes.contains(&volume)
        };
        let done = blocking(move || {
            #[cfg(test)]
            if let Some(hook) = at_change {
                hook().map_err(|source| Error::Directory { volume, source })?;
            }
            if make {
                let made = std::fs::DirBuilder::new()
                    .mode(DIRECTORY_MODE)
                    .create(&directory);
                match made {
                    Err(source) if source.kind() != io::ErrorKind::AlreadyExists => {
                        return Err(Error::Directory { volume, source });
                    }
                    _ => {}
                }
                // A crash must not lose the directory's name when the write
                // of its record was answered. A directory that was there can
                // be one whose sync failed, so it is synced too.
                let synced = std::fs::File::open(&root).and_then(|root| {
                    root.sync_all()?;
                    #[cfg(test)]
                    if let Some(hook) = &at_root_sync {
                        hook(&root)?;
                    }
                    Ok(())
                });
                synced.map_err(|source| Error::Directory { volume, source })?;
            }
            #[cfg(test)]
            if unwritable {
                let source = RecordError::Io(io::Error::other("a test failed this write"));
                return Err(record_error(volume, source));
            }
            let changed = RecordDir::open(&directory).and_then(|dir| work(&dir));
            changed.map_err(|source| record_error(volume, source))
        });
        let changed = done.await?;
        #[cfg(test)]
        let changed = changed.and_then(|()| match self.fail_next_change.swap(false, SeqCst) {
            true => Err(record_error(
                volume,
                RecordError::Io(io::Error::other("a test failed this sync")),
            )),
            false => Ok(()),
        });
        changed
    }

    /// Frees the volume's device ID after a change of its record that
    /// failed, but only when a read shows no record: the change can be in
    /// place all the same. A read that fails keeps the ID.
    async fn release(&self, volume: Uuid) {
        if matches!(self.read(volume).await, Ok(None)) {
            self.remove_entry(volume);
        }
    }

    pub(crate) async fn scan(config: &Config) -> Result<Scan, Error> {
        let (root, boot_id) = (config.volumes_root.clone(), config.boot_id.clone());
        let done = blocking(move || scan(&root, &boot_id)).await?;
        done.map_err(Error::Root)
    }

    /// One health call that ends within `limit`, whatever the fill does.
    async fn health(&self, volume: Uuid, limit: Duration) -> Result<Health, ControlError> {
        let socket = self.config.socket_of(volume);
        let call = self.control.health(&socket, limit);
        within(after(limit), call)
            .await
            .unwrap_or(Err(ControlError::TimedOut))
    }

    /// Asks the host whether the program runs. A host that does not say
    /// within the control limit is an error.
    pub(crate) async fn state(&self, volume: Uuid) -> Result<HostState, FillError> {
        let asked = within(after(self.config.control_limit), self.host.state(volume));
        asked.await.unwrap_or_else(|| Err(NO_ANSWER.into()))
    }

    /// `Ok` when the host says that the program is gone.
    pub(crate) async fn gone(&self, volume: Uuid) -> Result<(), Error> {
        match self.state(volume).await {
            Ok(HostState::Gone) => Ok(()),
            Ok(HostState::Running) => Err(Error::StillRunning { volume }),
            Err(source) => Err(Error::Host { volume, source }),
        }
    }

    /// Names the block device of a program that serves, and checks it
    /// against the program's own view when the program gives one.
    async fn confirm(&self, device_id: u32, health: &Health) -> Result<Endpoint, StartFailure> {
        let named = self.devices.number(device_id).await;
        let endpoint = named.map_err(|error| StartFailure::Devices(error.to_string()))?;
        let devices = (endpoint.major, endpoint.minor);
        match health.block.map(|block| (block.major, block.minor)) {
            Some(health) if health != devices => {
                Err(StartFailure::DeviceNumber { health, devices })
            }
            _ => Ok(endpoint),
        }
    }

    /// Whether the program of a serving record serves the record's device:
    /// one call to the host, one health call, one naming of the device and,
    /// for a volume with no open device, one open, all within one control
    /// limit.
    async fn live(&self, volume: Uuid, record: &Record) -> Result<(Endpoint, Arc<Hold>), String> {
        let checks = self.live_checks(volume, record);
        let checked = within(after(self.config.control_limit), checks).await;
        checked.unwrap_or_else(|| Err(NO_ANSWER.to_owned()))
    }

    async fn live_checks(
        &self,
        volume: Uuid,
        record: &Record,
    ) -> Result<(Endpoint, Arc<Hold>), String> {
        match self.host.state(volume).await {
            Ok(HostState::Running) => {}
            Ok(HostState::Gone) => return Err("the program is gone".to_owned()),
            Err(error) => return Err(format!("the host could not say: {error}")),
        }
        let health = self.health(volume, self.config.control_limit).await;
        let health = health.map_err(|error| error.to_string())?;
        if health.phase != MgrPhase::Serving {
            return Err(format!("the program is in phase {:?}", health.phase));
        }
        let checked = ours(record.device_id, record.owner_tag, &health);
        checked.map_err(|error| error.to_string())?;
        let confirmed = self.confirm(record.device_id, &health).await;
        let endpoint = confirmed.map_err(|error| error.to_string())?;
        let serve = (record.device_id, record.owner_tag);
        let hold = self.hold(volume, serve, &endpoint).await;
        Ok((endpoint, hold.map_err(|error| error.to_string())?))
    }

    /// What the open finds for one record. It starts and ends nothing.
    async fn look(&self, volume: Uuid, record: &Record) -> (Found, Entry) {
        let serve = (record.device_id, record.owner_tag);
        if record.phase == Phase::Serving {
            return match self.live(volume, record).await {
                Ok((endpoint, hold)) => {
                    let mut entry = Entry::new(serve, VolumeState::Serving(endpoint.clone()));
                    entry.held = Some(hold);
                    (Found::Adopted(endpoint), entry)
                }
                Err(why) => (Found::Lost(why), Entry::new(serve, VolumeState::Lost)),
            };
        }
        let running = !matches!(self.state(volume).await, Ok(HostState::Gone));
        let (found, state) = match record.phase {
            Phase::Failed(reason) => (Found::Failed { running }, VolumeState::Failed(reason)),
            Phase::Stopping => (Found::Stopping { running }, VolumeState::Stopping),
            // A serving record was answered above.
            _ => (Found::Starting { running }, VolumeState::Starting),
        };
        (found, Entry::new(serve, state))
    }

    /// Takes a free device ID, makes the volume's directory and writes the
    /// first record of the volume, in phase starting.
    async fn create(&self, spec: VolumeSpec) -> Result<Record, Error> {
        let volume = spec.id;
        let gate = self.writing().await?;
        // Before anything is taken or written: with no tag there is no serve.
        let tag = self.tags.next();
        let owner_tag = tag.map_err(|source| Error::Tag { volume, source })?;
        let device_id = {
            let mut entries = self.entries();
            let mut taken = self.foreign().clone();
            taken.extend(entries.values().map(|entry| entry.device_id));
            let first = self.config.first_device_id;
            let mut range = first..first.saturating_add(self.config.device_id_count);
            let free = range.find(|device_id| !taken.contains(device_id));
            let device_id = free.ok_or(Error::NoDeviceId { volume })?;
            let entry = Entry::new((device_id, owner_tag), VolumeState::Starting);
            entries.insert(volume, entry);
            device_id
        };
        self.changed();
        let record = Record {
            boot_id: self.config.boot_id.clone(),
            volume_id: volume.to_string(),
            holder: spec.holder,
            bind_counter: spec.bind_counter,
            list_version: spec.list_version,
            node_counter: spec.node_counter,
            layers: spec.layers,
            write: spec.write,
            device_id,
            owner_tag,
            phase: Phase::Starting,
            at_rest: false,
            recoveries: Vec::new(),
        };
        let new = record.clone();
        match self
            .change(&gate, volume, true, move |dir| dir.create(&new))
            .await
        {
            Ok(()) => Ok(record),
            Err(error) => {
                self.release(volume).await;
                Err(error)
            }
        }
    }

    /// Polls the health of a program that the host started until it
    /// serves, until `deadline`. A close ends the polls.
    async fn poll(
        &self,
        spec: &MgrSpec,
        deadline: Option<Instant>,
    ) -> Result<(Endpoint, Arc<Hold>), StartFailure> {
        let mut last = "no call was made".to_owned();
        loop {
            let rest = deadline.map(|deadline| deadline.saturating_duration_since(Instant::now()));
            if rest.is_some_and(|rest| rest.is_zero()) || self.usable().is_err() {
                return Err(StartFailure::NoAnswer { last });
            }
            let control_limit = self.config.control_limit;
            let limit = rest.map_or(control_limit, |rest| rest.min(control_limit));
            match self.health(spec.volume, limit).await {
                Ok(health) => {
                    ours(spec.device_id, spec.owner_tag, &health)?;
                    match health.phase {
                        MgrPhase::Serving => {
                            let confirm = self.confirm(spec.device_id, &health);
                            let named = within(deadline, confirm).await;
                            let endpoint = named.unwrap_or_else(|| {
                                Err(StartFailure::Devices(NO_ANSWER.to_owned()))
                            })?;
                            let serve = (spec.device_id, spec.owner_tag);
                            let held = self.hold(spec.volume, serve, &endpoint);
                            let held = within(deadline, held).await;
                            let hold = held
                                .unwrap_or_else(|| Err(StartFailure::Open(NO_ANSWER.to_owned())))?;
                            return Ok((endpoint, hold));
                        }
                        MgrPhase::Starting => last = "the program starts".to_owned(),
                        MgrPhase::Stopping => return Err(StartFailure::MgrStopping),
                        MgrPhase::Failed(reason) => return Err(StartFailure::MgrFailed(reason)),
                    }
                }
                Err(error) => last = error.to_string(),
            }
            // The pause, cut at the deadline of the start.
            within(
                deadline,
                within(after(self.config.health_pause), pending::<()>()),
            )
            .await;
        }
    }

    /// Brings the volume of a record in phase starting to serving. When
    /// that fails, it kills the program and moves the record to stopping,
    /// and then puts it at rest if it can. `held` is the volume's lock.
    async fn bring_up(
        &self,
        held: impl Sized + Send,
        volume: Uuid,
        record: Record,
    ) -> Result<Endpoint, Error> {
        let spec = MgrSpec {
            volume,
            directory: self.config.directory_of(volume),
            socket: self.config.socket_of(volume),
            device_id: record.device_id,
            owner_tag: record.owner_tag,
            boot_id: self.config.boot_id.clone(),
        };
        let serve = (record.device_id, record.owner_tag);
        let deadline = after(self.config.start_limit);
        let mut started = match self.step(within(deadline, self.host.start(&spec))).await? {
            Some(Ok(())) => {
                self.at(Step::ServeStarted).await;
                self.poll(&spec, deadline).await
            }
            Some(Err(error)) => Err(StartFailure::Host(error.to_string())),
            None => Err(StartFailure::Host(NO_ANSWER.to_owned())),
        };
        // One step that writes: the move to serving, or the kill and the
        // move to stopping.
        let gate = self.writing().await?;
        if started.is_ok() {
            let record = record.clone();
            let serving = move |dir: &RecordDir| dir.set_phase(&record.identity(), Phase::Serving);
            match self.change(&gate, volume, false, serving).await {
                Ok(()) => {}
                Err(Error::Record { source, .. }) => {
                    started = Err(StartFailure::Record(source.to_string()));
                }
                Err(error) => started = Err(StartFailure::Record(error.to_string())),
            }
        }
        match started {
            Ok((endpoint, hold)) => {
                self.keep(volume, hold);
                self.note(volume, serve, VolumeState::Serving(endpoint.clone()));
                Ok(endpoint)
            }
            Err(cause) => {
                let kill = within(after(self.config.stop_limit), self.host.stop(volume, true));
                let left_running = !matches!(kill.await, Some(Ok(())));
                let before = record.clone();
                let stopping =
                    move |dir: &RecordDir| dir.set_phase(&record.identity(), Phase::Stopping);
                let moved = self.change(&gate, volume, false, stopping).await.is_ok();
                if moved {
                    self.let_go(volume);
                    self.note(volume, serve, VolumeState::Stopping);
                }
                drop(gate);
                let at_rest =
                    moved && !left_running && self.rest_failed_start(held, volume, &before).await;
                Err(Error::StartFailed {
                    volume,
                    cause,
                    left_running,
                    at_rest,
                })
            }
        }
    }
}

impl Supervisor {
    /// Makes the supervisor and reads every record under the volumes root.
    ///
    /// The open only reads. It starts, stops and kills no program and
    /// waits for none. For a record of this boot it asks the host whether
    /// the program runs; for a serving record whose program runs it makes
    /// one health call, names the device and opens it. The volumes are looked at
    /// side by side, each within one control limit.
    /// What follows from a [`Found`] is the caller's to do with the verbs.
    ///
    /// The supervisor that it makes writes nothing by itself: it runs no
    /// work in the background until [`Supervisor::start`].
    pub async fn open(config: Config, parts: Parts) -> Result<(Self, OpenReport), Error> {
        let Parts {
            host,
            control,
            devices,
            tags,
            sync,
        } = parts;
        config.check()?;
        let scan = Inner::scan(&config).await?;
        let inner = Arc::new(Inner {
            config,
            host,
            control,
            devices,
            tags,
            sync,
            changes: watch::Sender::new(0),
            locks: Arc::default(),
            entries: Mutex::new(HashMap::new()),
            foreign: Mutex::default(),
            closed: Arc::default(),
            close_looked: AtomicBool::default(),
            #[cfg(test)]
            at_change: Mutex::default(),
            #[cfg(test)]
            fail_next_change: AtomicBool::default(),
            #[cfg(test)]
            unwritable: Mutex::default(),
            #[cfg(test)]
            reads_to_a_failure: AtomicUsize::default(),
            started: OnceCell::new(),
            #[cfg(test)]
            before_removal: Mutex::default(),
            marking: Mutex::default(),
            #[cfg(test)]
            stop_at: Mutex::default(),
            #[cfg(test)]
            go: Notify::new(),
            #[cfg(test)]
            at_root_sync: Mutex::default(),
        });
        let mut looks = JoinSet::new();
        for (volume, record) in scan.records {
            let inner = Arc::clone(&inner);
            looks.spawn(async move {
                let (found, entry) = inner.look(volume, &record).await;
                inner.insert(volume, entry);
                (volume, found)
            });
        }
        let mut volumes = Vec::new();
        while let Some(looked) = looks.join_next().await {
            volumes.push(looked.map_err(|error| Error::Task(error.to_string()))?);
        }
        volumes.sort_by_key(|(volume, _)| *volume);
        let report = OpenReport {
            volumes,
            stale: scan.stale,
            unreadable: scan.unreadable,
        };
        Ok((Self { inner }, report))
    }

    /// Runs the body of a verb in a task of its own. So the verb runs to
    /// its end, with its lock and its gate, also when its caller goes away.
    pub(crate) async fn own<T: Send + 'static>(
        verb: impl Future<Output = Result<T, Error>> + Send + 'static,
    ) -> Result<T, Error> {
        let done = tokio::spawn(verb).await;
        done.map_err(|error| Error::Task(error.to_string()))?
    }

    /// Removes the trees of another boot and then lets [`Supervisor::serve`]
    /// and [`Supervisor::local_layers`] in. Until it is done both answer
    /// [`Error::NotStarted`].
    ///
    /// A tree whose record is of another boot is removed when the host says
    /// that no program of the volume runs. The record goes after every
    /// other file, and no symlink is followed. A tree of this boot, a tree
    /// with a record that cannot be read and a directory with no record stay.
    /// A tree that cannot be removed stays too and stops no other volume.
    /// The [`StartReport`] says what was done.
    ///
    /// The removal runs once, in a task of its own: it runs to its end also
    /// when its caller goes away, as long as the runtime lives. A repeat
    /// waits for it and answers the first report. A start that ends with an
    /// error lets nothing in, and a repeat runs the removal again.
    ///
    /// This is also the one place that starts works in the background. There
    /// is none yet.
    pub async fn start(&self) -> Result<StartReport, Error> {
        Self::own(self.clone().start_now()).await
    }

    async fn start_now(self) -> Result<StartReport, Error> {
        let inner = &self.inner;
        inner.usable()?;
        let report = inner.started.get_or_try_init(|| sweep(inner)).await?;
        Ok(report.clone())
    }

    /// The sealed layers of a volume that have a file on this host, oldest
    /// first, from a record of this boot. No record is no layer. A record of
    /// another boot is [`Error::OtherBoot`], and before the start is done the
    /// call is [`Error::NotStarted`].
    ///
    /// It is the one source from which a caller may start an upload or a
    /// commit of a layer.
    pub async fn local_layers(&self, volume: Uuid) -> Result<Vec<Layer>, Error> {
        let inner = &self.inner;
        inner.usable()?;
        inner.started(volume)?;
        let record = inner.read(volume).await?;
        let mut layers = record.map(|record| record.layers).unwrap_or_default();
        layers.retain(|layer| layer.local.is_some());
        Ok(layers)
    }

    /// Closes the supervisor. Every call after it is [`Error::Closed`].
    /// With `Ok` the supervisor writes nothing more: it changes no record,
    /// makes no file, and starts and ends no program. A repeat is safe.
    ///
    /// First it writes into each volume's record, once, the failure of a
    /// flush that the record does not say yet. It waits for no volume's
    /// lock. Then it waits for the steps that write: a change of a
    /// record, one call that starts or ends a program, or the removal of one
    /// entry of a tree. It does not wait for the health calls of a start,
    /// nor for a sync that runs.
    ///
    /// Both waits together end within [`Config::close_limit`]. A call to
    /// the [`Host`] is one step: its start ends within
    /// [`Config::start_limit`], and its end and its kill within
    /// [`Config::stop_limit`] each. A change of a record has no limit of
    /// its own.
    ///
    /// The call is a [`CloseError`] when a record may not say a failed
    /// flush, or when a step did not end in time. Each volume that it names
    /// gets one ERROR line and one count. A failed flush that shows after
    /// the answer is not written; while the process runs it gets the same
    /// line and count, and a repeat of the close names it.
    ///
    /// A serve that the close cuts is [`Error::Closed`]. It leaves its
    /// record in phase starting and its program running; the next serve of
    /// the volume goes on with them. A verb runs to its end also when its
    /// caller goes away, as long as the runtime lives.
    pub async fn close(&self) -> Result<(), CloseError> {
        // A task of its own: a caller that goes away leaves no half close.
        let done = tokio::spawn(self.clone().close_now()).await;
        // A close that did not end cannot say that the writes ended.
        done.unwrap_or_else(|_| {
            Err(CloseError {
                unrecorded: Vec::new(),
                writes_ended: false,
            })
        })
    }

    async fn close_now(self) -> Result<(), CloseError> {
        let inner = &self.inner;
        let deadline = after(inner.config.close_limit);
        let writes = inner.record_failures();
        // A write that the limit leaves runs on and keeps the gate.
        within(deadline, async {
            for write in writes {
                drop(write.await);
            }
        })
        .await;
        let mut gate = Box::pin(Arc::clone(&inner.closed).write_owned());
        // The gate is polled before the deadline, so the close is in its
        // queue also when no time is left: from here on calls are refused.
        let writes_ended = match within(deadline, &mut gate).await {
            Some(mut closed) => {
                *closed = true;
                true
            }
            None => {
                let later = Arc::clone(inner);
                tokio::spawn(async move {
                    *gate.await = true;
                    later.changed();
                });
                false
            }
        };
        // Every state reads as none from here on.
        inner.changed();
        // Looked for only now: a flush can have failed since the writes.
        let unrecorded: Vec<Uuid> = {
            let entries = inner.entries();
            inner.close_looked.store(true, SeqCst);
            let found = Inner::unrecorded(&entries).into_iter();
            found.map(|(volume, _)| volume).collect()
        };
        for &volume in &unrecorded {
            metrics::unrecorded(
                volume,
                "the close ends, and the volume's record may not say that a flush failed",
            );
        }
        if !writes_ended {
            tracing::error!(
                "the close passed its limit: writes can still happen, \
                 so no other process may take the volumes over"
            );
        }
        if writes_ended && unrecorded.is_empty() {
            return Ok(());
        }
        Err(CloseError {
            unrecorded,
            writes_ended,
        })
    }

    /// Serves a volume and answers its endpoint.
    ///
    /// The supervisor takes a free device ID and a tag, makes the volume's
    /// directory, and writes the record in phase starting before it asks
    /// the host to start the program. Then it polls the program's health
    /// until the program serves the record's device, names the device,
    /// moves the record to serving and answers.
    ///
    /// When the start fails, the program is killed, the record moves to
    /// stopping if it can, and every file of the volume stays; the error
    /// is [`Error::StartFailed`]. No guest had the endpoint then, so the
    /// device is ended and the record is put at rest, when the kill and the
    /// end of the device both ended well.
    ///
    /// When the write of a new volume's first record fails, the record can
    /// be there all the same. The volume then keeps its device ID, and a
    /// repeat goes on with the record.
    ///
    /// Before [`Supervisor::start`] is done the call is
    /// [`Error::NotStarted`].
    ///
    /// A repeat is safe. With the same serve in phase starting the call
    /// goes on with the record's device ID and tag. With the same serve in
    /// phase serving and a live program it answers the same endpoint and
    /// starts nothing.
    ///
    /// Another serve of a volume takes the place of its record only when
    /// that record is at rest ([`Supervisor::rest`]), the host says that the
    /// program is gone and the old device is ended. The record keeps the
    /// device ID and gets a new tag. After the change the old write file
    /// and the layer files that the new record does not name are removed.
    /// Every other record is [`Error::Refused`]. After a wait for an old
    /// device it goes on only with the record it had read: with none it is
    /// [`Error::NoRecord`], with another [`Error::Refused`]. The serve runs
    /// to its end also when its caller goes away, as long as the runtime
    /// lives.
    pub async fn serve(&self, spec: VolumeSpec) -> Result<Endpoint, Error> {
        Self::own(self.clone().serve_now(spec)).await
    }

    async fn serve_now(self, spec: VolumeSpec) -> Result<Endpoint, Error> {
        let (inner, volume) = (&self.inner, spec.id);
        inner.usable()?;
        inner.started(volume)?;
        let gate = inner.locks.gate(&volume);
        // The serve whose old device this call has ended.
        let mut ended = None;
        // The lock is given up while an old device is ended, and the record
        // is then read again.
        let (held, record) = loop {
            let held = gate.lock().await;
            let found = inner.read(volume).await?;
            // A forget can have come in the wait: no volume is made again.
            if let Some(old) = ended {
                let record = found.as_ref().ok_or(Error::NoRecord { volume })?;
                if (record.device_id, record.owner_tag) != old {
                    let (phase, why) = (record.phase, Why::Ended);
                    return Err(Error::Refused { volume, phase, why });
                }
            }
            let Some(mut record) = found else {
                let record = inner.create(spec.clone()).await?;
                inner.at(Step::ServeRecorded).await;
                break (held, record);
            };
            // A failed flush that is not in the record yet goes there
            // first.
            inner.settle(volume, &mut record).await?;
            let serve = (record.device_id, record.owner_tag);
            let phase = record.phase;
            let refused = move |why| Error::Refused { volume, phase, why };
            let same = same_serve(&record, &spec);
            // A record that stops takes another serve, if it is at rest.
            if phase == Phase::Stopping && same.is_err() {
                if !record.at_rest {
                    let pending = inner.marks().contains(&volume);
                    let why = if pending {
                        Why::RestPending
                    } else {
                        Why::NotAtRest
                    };
                    return Err(refused(why));
                }
                // The record is replaced only after the program and the old
                // device are gone.
                if ended.is_some() && !inner.ending(volume) {
                    let record = inner.attach_again(spec, record).await?;
                    break (held, record);
                }
                inner.gone(volume).await?;
                let end = inner.end_device(held, volume, serve, phase);
                if end.await? == DeviceEnd::NotInTime {
                    let source = NO_ANSWER.into();
                    return Err(Error::Device { volume, source });
                }
                ended = Some(serve);
                inner.at(Step::ServeDeviceEnded).await;
                continue;
            }
            same.map_err(refused)?;
            match phase {
                Phase::Starting => {}
                Phase::Stopping | Phase::Failed(_) => return Err(refused(Why::Ended)),
                Phase::Serving => {
                    let Ok((endpoint, hold)) = inner.live(volume, &record).await else {
                        inner.note(volume, serve, VolumeState::Lost);
                        return Err(refused(Why::NotLive));
                    };
                    // The device is held before anyone reads the endpoint.
                    inner.keep(volume, hold);
                    inner.note(volume, serve, VolumeState::Serving(endpoint.clone()));
                    return Ok(endpoint);
                }
            }
            // Nothing is started while an end of the device has no answer,
            // and a program that is gone can have left its device.
            if ended.is_some() && !inner.ending(volume) {
                break (held, record);
            }
            match inner.state(volume).await {
                Ok(HostState::Running) => break (held, record),
                Ok(HostState::Gone) => {}
                Err(source) => return Err(Error::Host { volume, source }),
            }
            let serve = (record.device_id, record.owner_tag);
            inner.note(volume, serve, VolumeState::Starting);
            let end = inner.end_device(held, volume, serve, record.phase);
            if end.await? == DeviceEnd::NotInTime {
                let source = NO_ANSWER.into();
                return Err(Error::Device { volume, source });
            }
            ended = Some(serve);
            inner.at(Step::ServeDeviceEnded).await;
        };
        let serve = (record.device_id, record.owner_tag);
        inner.note(volume, serve, VolumeState::Starting);
        inner.bring_up(held, volume, record).await
    }

    /// The endpoint of a volume that is served. `None` before the volume's
    /// start is done, from the first step of a stop, after a close, and for a volume
    /// that is not there.
    pub fn endpoint(&self, volume: Uuid) -> Option<Endpoint> {
        self.inner.usable().ok()?;
        match self.state(volume) {
            Some(VolumeState::Serving(endpoint)) => Some(endpoint),
            _ => None,
        }
    }

    /// The state of a volume. `None` for a volume with no record of this
    /// boot, and after a close.
    pub fn state(&self, volume: Uuid) -> Option<VolumeState> {
        self.inner.usable().ok()?;
        let entries = self.inner.entries();
        entries.get(&volume).map(|entry| entry.state.clone())
    }

    /// A count that grows with each change of a volume's state. A reader
    /// that sees it grow reads the states again, so it misses none that lasts.
    pub fn changes(&self) -> watch::Receiver<u64> {
        self.inner.changes.subscribe()
    }

    /// Stops the program of a volume. A repeat is safe.
    ///
    /// The record moves to stopping first; a failed record stays failed. A
    /// failed flush that is not in the record yet is written before that, and
    /// when it cannot be, the stop is an error and does nothing.
    /// A clean stop then asks the program to end and waits for the host to
    /// say that it is gone. A failure of that request is not a failure of
    /// the stop. When the clean way fails or passes the stop's limit, and
    /// in a forced stop, the host kills the program. The stop is done when
    /// the host says that the program is gone.
    ///
    /// Then the device is ended with [`Devices::end`], with no lock of the
    /// volume held, and [`Stopped::device`] says what became of it.
    ///
    /// The record stays, in phase stopping: the layers and the write file
    /// may still be owed elsewhere. [`Supervisor::forget`] removes it. The
    /// stop runs to its end also when its caller goes away, as long as the
    /// runtime lives.
    pub async fn stop(&self, volume: Uuid, mode: StopMode) -> Result<Stopped, Error> {
        Self::own(self.clone().stop_now(volume, mode)).await
    }

    async fn stop_now(self, volume: Uuid, mode: StopMode) -> Result<Stopped, Error> {
        let inner = &self.inner;
        inner.usable()?;
        let gate = inner.locks.gate(&volume);
        let held = gate.lock().await;
        let record = inner.read(volume).await?;
        let mut record = record.ok_or(Error::NoRecord { volume })?;
        inner.settle(volume, &mut record).await?;
        let writing = inner.writing().await?;
        let serve = (record.device_id, record.owner_tag);
        let phase = record.phase;
        if let Phase::Failed(reason) = record.phase {
            inner.note(volume, serve, VolumeState::Failed(reason));
        } else {
            // The endpoint is gone from here on, before the record moves.
            inner.note(volume, serve, VolumeState::Stopping);
            let stopping =
                move |dir: &RecordDir| dir.set_phase(&record.identity(), Phase::Stopping);
            inner.change(&writing, volume, false, stopping).await?;
        }
        drop(writing);
        inner.at(Step::StopRecorded).await;
        // Before the program is asked to end: its end can leave a close
        // that waits.
        inner.let_go(volume);
        let limit = inner.config.stop_limit;
        let deadline = after(limit);
        let mut stopped = Stopped {
            clean_answered: false,
            killed: mode == StopMode::Forced,
            device: DeviceEnd::NotInTime,
        };
        if mode == StopMode::Clean {
            let socket = inner.config.socket_of(volume);
            let limit = limit.min(inner.config.control_limit);
            let asked = within(after(limit), inner.control.stop(&socket, limit));
            stopped.clean_answered = matches!(inner.step(asked).await?, Some(Ok(())));
            let ended = inner
                .step(within(deadline, inner.host.stop(volume, false)))
                .await?;
            stopped.killed = !matches!(ended, Some(Ok(())));
        }
        if stopped.killed {
            match inner
                .step(within(after(limit), inner.host.stop(volume, true)))
                .await?
            {
                Some(Ok(())) => {}
                Some(Err(source)) => return Err(Error::Host { volume, source }),
                None => return Err(Error::StillRunning { volume }),
            }
        }
        inner.gone(volume).await?;
        inner.at(Step::StopKilled).await;
        stopped.device = inner.end_device(held, volume, serve, phase).await?;
        inner.at(Step::StopDeviceEnded).await;
        Ok(stopped)
    }

    /// Ends the device of a volume whose program is gone, and then removes its
    /// record and no other file. With [`DeviceEnd::NotInTime`] the record and
    /// the device ID stay, and a later forget asks again. After
    /// [`DeviceEnd::NotOurs`] the record goes and the device ID stays held
    /// until the supervisor is opened again. No record is
    /// [`DeviceEnd::NotThere`], and the volume's device ID is free then.
    /// When the removal fails, the call is an error. The ID is free only if
    /// a read then shows no record; if not, or if the read fails, it stays
    /// held.
    ///
    /// A failed flush that is not in the record yet is written first, as in
    /// [`Supervisor::stop`]. Such a forget removes nothing: it is
    /// [`Error::Refused`] with [`Why::JustFailed`], and the next forget goes
    /// on. When the flush fails while the device is ended, the device can be
    /// ended and the record still there; the next forget removes it.
    ///
    /// A record that names a layer with no key is [`Error::Refused`] with
    /// [`Why::LayerNotStored`], and nothing is done, unless `mode` is
    /// [`ForgetMode::VolumeDeleted`]. The layer's file can be the only copy,
    /// and the next boot's start removes no tree that has no record.
    ///
    /// The record is the only pointer to a write file that may hold bytes
    /// that nobody else has. So it never goes in one step: a record that
    /// starts or serves is [`Error::Refused`], also when its program is
    /// gone. The caller stops the volume first, and then forgets it. The
    /// call runs to its end also when its caller goes away, as long as the
    /// runtime lives.
    pub async fn forget(&self, volume: Uuid, mode: ForgetMode) -> Result<DeviceEnd, Error> {
        Self::own(self.clone().forget_now(volume, mode)).await
    }

    async fn forget_now(self, volume: Uuid, mode: ForgetMode) -> Result<DeviceEnd, Error> {
        let inner = &self.inner;
        inner.usable()?;
        let gate = inner.locks.gate(&volume);
        let held = gate.lock().await;
        let Some(mut record) = inner.read(volume).await? else {
            inner.remove_entry(volume);
            return Ok(DeviceEnd::NotThere);
        };
        if inner.settle(volume, &mut record).await? {
            let (phase, why) = (record.phase, Why::JustFailed);
            return Err(Error::Refused { volume, phase, why });
        }
        if let phase @ (Phase::Starting | Phase::Serving) = record.phase {
            let why = Why::NotStopped;
            return Err(Error::Refused { volume, phase, why });
        }
        if mode == ForgetMode::VolumeKept
            && let Some(why) = kept_for(&record)
        {
            let phase = record.phase;
            return Err(Error::Refused { volume, phase, why });
        }
        inner.gone(volume).await?;
        inner.at(Step::ForgetChecked).await;
        inner.let_go(volume);
        let serve = (record.device_id, record.owner_tag);
        let state = match record.phase {
            Phase::Failed(reason) => VolumeState::Failed(reason),
            _ => VolumeState::Stopping,
        };
        inner.note(volume, serve, state);
        let device = inner.end_device(held, volume, serve, record.phase).await?;
        if device == DeviceEnd::NotInTime {
            return Ok(device);
        }
        inner.at(Step::ForgetDeviceEnded).await;
        let _held = gate.lock().await;
        // While the lock was free, another forget can have removed the record,
        // and a serve can have made a new one.
        let same = inner
            .entries()
            .get(&volume)
            .is_some_and(|entry| (entry.device_id, entry.owner_tag) == serve);
        if !same {
            return Ok(device);
        }
        // A flush can have failed while the device was ended.
        if inner.settle(volume, &mut record).await? {
            let (phase, why) = (record.phase, Why::JustFailed);
            return Err(Error::Refused { volume, phase, why });
        }
        if device == DeviceEnd::NotOurs {
            inner.foreign().insert(record.device_id);
        }
        // Read again: a seal can have added a layer with no key while the
        // device was ended.
        if mode == ForgetMode::VolumeKept
            && let Some(why) = inner.read(volume).await?.as_ref().and_then(kept_for)
        {
            let phase = record.phase;
            return Err(Error::Refused { volume, phase, why });
        }
        let writing = inner.writing().await?;
        // A seal by another owner can still come in here, so the removal
        // looks once more, under the record's lock.
        let phase = record.phase;
        let left = Arc::new(AtomicBool::default());
        let found = Arc::clone(&left);
        let remove = move |dir: &RecordDir| match mode {
            ForgetMode::VolumeKept => {
                let removed = dir.remove_stored(&record.identity())?;
                found.store(!removed, SeqCst);
                Ok(())
            }
            ForgetMode::VolumeDeleted => dir.remove(&record.identity()),
        };
        match inner.change(&writing, volume, false, remove).await {
            Ok(()) if left.load(SeqCst) => {
                let why = Why::LayerNotStored;
                Err(Error::Refused { volume, phase, why })
            }
            Ok(()) => {
                inner.at(Step::ForgetRemoved).await;
                inner.remove_entry(volume);
                Ok(device)
            }
            Err(error) => {
                inner.release(volume).await;
                Err(error)
            }
        }
    }

    /// Every volume of this boot, read from the records now. It answers
    /// also for a volume whose program is gone.
    pub async fn volumes(&self) -> Result<VolumeList, Error> {
        self.inner.usable()?;
        Ok(Inner::scan(&self.inner.config).await?.list())
    }

    /// The volumes that are served to `holder`, read from the records now.
    pub async fn volumes_of(&self, holder: &str) -> Result<Vec<Uuid>, Error> {
        let mut volumes = self.volumes().await?.volumes;
        volumes.retain(|volume| volume.holder == holder);
        Ok(volumes.into_iter().map(|volume| volume.volume).collect())
    }
}

#[cfg(test)]
mod tests;
