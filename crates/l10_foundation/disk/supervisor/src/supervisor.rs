//! The supervisor and its verbs.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::future::pending;
use std::io;
use std::os::unix::fs::DirBuilderExt as _;
#[cfg(test)]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::Duration;

use pplx_space_disk_record::{FailReason, Layer, Phase, Record, RecordDir, RecordError, WriteFile};
use pplx_space_keyed_lock::KeyedLock;
#[cfg(test)]
use tokio::sync::Notify;
use tokio::sync::{OnceCell, RwLock, RwLockReadGuard, watch};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::Instant;
use uuid::Uuid;

use crate::control::{Control, ControlError, Health, MgrPhase, NUMBER_TAKEN};
use crate::scan::{Scan, read_record, scan};
#[cfg(test)]
use crate::sweep::Hook;
use crate::sweep::{
    StartReport, files_stand, record_of_any_boot, remove_deleted, remove_empty, sweep,
};
use crate::sync::{AFTER_CLOSE, DeviceSync, Hold, Job, ServeId, runs_sync};
use crate::{
    CloseError, Config, Devices, Ended, Endpoint, Error, FillError, Host, HostState, MgrSpec,
    OwnerTags, SealUndo, StartFailure, Unreadable, VolumeList, Why, after, metrics, within,
};

/// The mode of a volume's directory that the supervisor makes.
const DIRECTORY_MODE: u32 = 0o700;
/// The text for a fill that does not answer.
pub(crate) const NO_ANSWER: &str = "no answer within the limit";
/// Why a start ends after a refused add whose number may still hold ours.
pub(crate) const NUMBER_NOT_KNOWN: &str = "not known whether our device is off the refused ID";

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
    /// The caller's number of this serve, never 0. The record keeps it. A
    /// new attach gives a higher one; a repeat of a serve gives the same.
    pub serve_counter: u64,
    /// The sealed layers, oldest first.
    pub layers: Vec<Layer>,
    /// The file that takes the volume's writes.
    pub write: WriteFile,
    /// The caller's word that the making of the file system has ended. A
    /// serve without it is refused, so every serve says it. The record keeps
    /// it: see [`Record::file_system_made`].
    pub file_system_made: bool,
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
    /// What is known of the volume's last flush.
    pub flush: LastFlush,
}

/// How a stop ended, for the caller to match on.
///
/// [`StopOutcome::NotEnded`] is not a stop that is done: the device is not
/// known to be gone, so the caller stops the volume again. The record, the
/// device ID and the write file stay held until then. It wins over the other
/// kinds, and [`Stopped::flush`] still says a failed flush.
///
/// Only [`StopOutcome::Clean`] says that no flush of the serve had failed, the
/// last one included, and that its device is gone. A failed flush stays one
/// after a later good one: the record keeps it, and a program keeps its word
/// until it ends.
#[must_use = "only StopOutcome::Clean says that the volume ended well"]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopOutcome {
    /// The device is not known to be ended: [`DeviceEnd::NotInTime`].
    NotEnded(Stopped),
    /// The record says that no flush had failed, [`LastFlush::NoneFailed`],
    /// and the device is ended or was not there.
    Clean(Stopped),
    /// A flush failed, or the program answered the request to end, did not
    /// end in time and was killed.
    NotClean(Stopped),
    /// Nothing says either: the program did not answer, a forced stop asked
    /// it nothing, it did not say that no flush had failed, a sync still
    /// ran, or the ID holds another's device ([`DeviceEnd::NotOurs`]). A
    /// volume whose ID another's device took never answers `Clean`, also
    /// when its last flush was good. A repeat of a clean
    /// stop answers from the record: it is `Clean` when an earlier stop of
    /// that serve wrote the good flush and the device is gone now.
    NotKnown(Stopped),
}

impl StopOutcome {
    fn of(stopped: Stopped) -> Self {
        match (stopped.device, stopped.flush) {
            (DeviceEnd::NotInTime, _) => Self::NotEnded(stopped),
            (DeviceEnd::Ended | DeviceEnd::NotThere, LastFlush::NoneFailed) => Self::Clean(stopped),
            (_, LastFlush::Failed) => Self::NotClean(stopped),
            (_, LastFlush::NotKnown) if stopped.clean_answered && stopped.killed => {
                Self::NotClean(stopped)
            }
            _ => Self::NotKnown(stopped),
        }
    }

    /// What the stop saw, for a test that is not about the kind.
    #[cfg(test)]
    pub(crate) fn seen(self) -> Stopped {
        match self {
            Self::NotEnded(seen)
            | Self::Clean(seen)
            | Self::NotClean(seen)
            | Self::NotKnown(seen) => seen,
        }
    }
}

/// What this stop knows of the volume's last flush. A repeat of a stop
/// answers [`LastFlush::NoneFailed`] when the record says that an earlier
/// stop of the same serve saw it, and [`LastFlush::NotKnown`] else.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LastFlush {
    /// A flush failed, and the record says so.
    Failed,
    /// Not known. A layer made of such a write file is not known to be good.
    NotKnown,
    /// The program said that no flush had failed, then answered the request
    /// to end and ended without a kill, and the record says so, from this
    /// stop or an earlier one of the same serve.
    NoneFailed,
}

/// The volume directories in which a test makes the look for the mark fail.
#[cfg(test)]
pub(crate) static UNLOOKABLE: std::sync::Mutex<Vec<std::path::PathBuf>> =
    std::sync::Mutex::new(Vec::new());

/// Looks in a volume's directory for the mark of a failed flush.
pub(crate) fn mark_found(directory: &std::path::Path) -> Result<bool, RecordError> {
    #[cfg(test)]
    {
        let failing = UNLOOKABLE.lock().unwrap_or_else(PoisonError::into_inner);
        if failing.iter().any(|one| one == directory) {
            let error = io::Error::other("a test failed this look-up");
            return Err(RecordError::Io(error));
        }
    }
    let dir = RecordDir::open(directory)?;
    Ok(dir.flush_marked()? || in_doubt(&dir)?)
}

fn in_doubt(dir: &RecordDir) -> Result<bool, RecordError> {
    let record = dir.read_of_any_boot()?;
    Ok(record.is_some_and(|record| record.writes_in_doubt))
}

/// The longest wait of a stop for the program's word on its flushes.
pub(crate) const WORD_LIMIT: Duration = Duration::from_secs(1);

/// Why the program of a serving record does not count as serving it.
enum NotLive {
    /// The program says that a flush failed.
    FlushFailed,
    /// Anything else.
    Other(String),
}

/// What the caller of [`Supervisor::forget`] says of the volume.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ForgetMode {
    /// The volume lives on. Its record stays while it names a layer with no
    /// key, and while its directory holds any file besides those of the
    /// record.
    VolumeKept,
    /// The volume was deleted, so no byte of its directory is wanted.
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
    /// The device is not known to be ended: no answer within
    /// [`Config::device_limit`], and the call to end it runs on, or an answer
    /// of [`Ended::StillHeld`] or [`Ended::NotKnown`].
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
    /// otherwise; or the open could not look up the mark of a failed flush.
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
    /// Undoes a seal whose program is gone.
    pub undo: Arc<dyn SealUndo>,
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
    SyncServeTaken,
    SyncAsked,
    SyncFailed,
    /// The record says that a rest is asked for; the program was not asked.
    RestIntended,
    RestAsked,
    RestRecorded,
    ReplaceChecked,
    ReplaceRecorded,
    FailedStartEnded,
    SealOpened,
    SealHeld,
    SealRecorded,
    SealDropped,
    SealSwitched,
    SealFinished,
    SealWentOn,
    UndoChecked,
    UndoSyncing,
    UndoCut,
    UndoRemoved,
    UndoDropped,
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
    /// otherwise, or the mark of a failed flush could not be looked up, for
    /// this reason. The volume has no endpoint.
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
    /// The program says that a flush failed, and the record does not say it
    /// yet. [`Supervisor::start`] writes it, and so does a verb that acts on
    /// the record. The volume has no endpoint.
    FlushFailed,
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
    /// The ID that a new attach picked, until its record names it.
    pub(crate) coming_id: Option<u32>,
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
    /// Set when a stop of this serve saw the last flush good, so that a
    /// later stop can write it when this one could not.
    saw_good_flush: bool,
    /// Set when the entry goes with a failed flush noted. A sync that still
    /// waits holds it, and no other note is left for it then.
    pub(crate) forgotten_failed: Arc<AtomicBool>,
    /// The owner tags of the earlier serves of the same write file. A failed
    /// flush of one of them is one of this serve, also after a seal: the
    /// layer holds what that serve wrote.
    earlier: Vec<u64>,
    /// The tag of a later serve of the same write file that the record can
    /// have: the change that writes it failed, and so did the read after it.
    next: Option<u64>,
}

impl Entry {
    fn new((device_id, owner_tag): ServeId, state: VolumeState) -> Self {
        Self {
            coming_id: None,
            device_id,
            owner_tag,
            state,
            held: None,
            job: None,
            ending: None,
            flush_failed: false,
            failure_recorded: false,
            saw_good_flush: false,
            forgotten_failed: Arc::default(),
            earlier: Vec::new(),
            next: None,
        }
    }

    /// Takes over the failed flush of `had`, noted already or told later.
    fn follow(&mut self, had: Entry) {
        self.flush_failed = had.flush_failed;
        self.forgotten_failed = had.forgotten_failed;
        self.earlier = had.earlier;
        self.earlier.push(had.owner_tag);
    }

    /// Whether a failed flush of `serve` is one of this entry's: of its own
    /// serve, or of an earlier serve of the same write file.
    pub(crate) fn takes_failure_of(&self, (device_id, owner_tag): ServeId) -> bool {
        device_id == self.device_id
            && (owner_tag == self.owner_tag || self.earlier.contains(&owner_tag))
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
    pub(crate) undo: Arc<dyn SealUndo>,
    /// A count that grows with each change of a volume's state.
    changes: watch::Sender<u64>,
    /// One lock for each volume: its verbs run one at a time.
    pub(crate) locks: Arc<KeyedLock<Uuid>>,
    /// An entry for each record of this boot, in every phase.
    entries: Mutex<HashMap<Uuid, Entry>>,
    /// The volumes whose program may hold writes for a seal, and since when
    /// this supervisor knows it.
    pub(crate) holds: Mutex<HashMap<Uuid, tokio::time::Instant>>,
    /// Coming write files of seals whose record may say that a sync runs,
    /// while this process knows that none failed: none was made since that
    /// was written, or it ended well.
    pub(crate) sync_not_lost: Mutex<HashSet<Uuid>>,
    /// Set by a test: the next sync of a cut data file fails.
    #[cfg(test)]
    pub(crate) fail_cut_sync: AtomicBool,
    /// Device IDs of forgotten volumes whose device is another's.
    foreign: Mutex<HashSet<u32>>,
    /// The volumes whose deletion a forget asked for and could not mark in
    /// the record. It is in memory only: the record on disk does not say it.
    unmarked: Mutex<HashSet<Uuid>>,
    /// Whether the supervisor is closed. A step that writes holds it
    /// shared; the close takes it alone.
    closed: Arc<RwLock<bool>>,
    /// Set at the first poll of the first close. No call is taken after it.
    closing: AtomicBool,
    /// The syncs of devices that may still run, for the last look of a close.
    pub(crate) syncing: Mutex<Vec<(Uuid, ServeId, Job)>>,
    /// The volumes whose record could not say that a sync still ran.
    doubt_unwritten: Mutex<BTreeSet<Uuid>>,
    /// Held by one close at a time, so that none of them shuts the gate
    /// before the writes of failed flushes of another are done.
    close_turn: Arc<tokio::sync::Mutex<()>>,
    /// Set, under the lock of `entries`, when a close has looked for the
    /// failed flushes that no record says.
    pub(crate) close_looked: AtomicBool,
    /// Set by a test: run by each change of a record before its work.
    #[cfg(test)]
    pub(crate) at_change: Mutex<Option<Hook>>,
    /// Set by a test: the next change of a record does its work and ends as
    /// one whose directory sync failed.
    #[cfg(test)]
    pub(crate) fail_next_change: AtomicBool,
    /// Set by a test: each change of the record of a volume in here fails
    /// before its work.
    #[cfg(test)]
    pub(crate) unwritable: Mutex<HashSet<Uuid>>,
    /// Every change of a record fails in the same way, until a test clears it.
    #[cfg(test)]
    pub(crate) fail_changes: AtomicBool,
    /// Set by a test: the read of a record that brings this count to zero
    /// fails. Zero fails no read.
    #[cfg(test)]
    pub(crate) reads_to_a_failure: AtomicUsize,
    /// The report of the start. It is set when the start is done.
    started: OnceCell<StartReport>,
    #[cfg(test)]
    pub(crate) before_removal: Mutex<Option<Hook>>,
    /// Set by a test: the sync of a deleted volume's tree fails.
    #[cfg(test)]
    pub(crate) fail_tree_sync: AtomicBool,
    /// The volumes whose failed start is about to get the mark.
    pub(crate) marking: Mutex<HashSet<Uuid>>,
    /// A test runs this when a tree was looked through and is not yet open.
    #[cfg(test)]
    pub(crate) after_look: Mutex<Option<Hook>>,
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
pub(crate) type Gate<'a> = RwLockReadGuard<'a, bool>;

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

pub(crate) fn record_error(volume: Uuid, source: RecordError) -> Error {
    match source {
        RecordError::OtherBoot => Error::OtherBoot { volume },
        source => Error::Record { volume, source },
    }
}

/// Whether another held the record's lock for too long, so that nothing was
/// changed and the same call can be made again.
fn busy<T>(result: &Result<T, Error>) -> bool {
    let source = match result {
        Err(Error::Record { source, .. }) => source,
        _ => return false,
    };
    matches!(source, RecordError::Busy)
}

/// Whether the mark or the record of whatever boot says that a flush failed.
/// What cannot be read says nothing here.
fn flush_had_failed(directory: &std::path::Path) -> bool {
    let Ok(dir) = RecordDir::open(directory) else {
        return false;
    };
    let failed = Phase::Failed(FailReason::FlushFailed);
    matches!(dir.flush_marked(), Ok(true))
        || matches!(dir.read_of_any_boot(), Ok(Some(record))
            if record.phase == failed || record.writes_in_doubt)
}

/// A file that a record names.
#[derive(Clone, Copy)]
pub(crate) enum Named<'a> {
    Layer(&'a Layer),
    WriteFile,
}

/// Why `file` of `record` may not go, and `None` when it may. It is the one
/// rule for the removal of a write file, the removal at a start and a new
/// attach. Whatever is not known keeps the file.
pub(crate) fn stays(record: &Record, file: Named<'_>) -> Option<Why> {
    match file {
        // A key alone does not say that the store holds the layer.
        Named::Layer(layer) => (!layer.stored).then_some(Why::LayerNotStored),
        // With no layer, "every layer is stored" says nothing.
        Named::WriteFile if record.layers.is_empty() => Some(Why::NoLayer),
        Named::WriteFile => {
            let layers = record.layers.iter();
            let layer = layers
                .filter_map(|layer| stays(record, Named::Layer(layer)))
                .next();
            // Only a record at rest says that nothing was written after the
            // last seal.
            layer.or((!record.at_rest).then_some(Why::NotAtRest))
        }
    }
}

/// Why a new attach with `spec` may not take the place of `old`.
fn attach_refusal(old: &Record, spec: &VolumeSpec) -> Option<Why> {
    // Nothing says that this write file has a whole file system.
    if !old.file_system_made {
        return Some(Why::FileSystemNotRecorded);
    }
    // The same write file removes nothing, and the record takes it only when
    // there is no layer. Another one drops the old file and may drop layers:
    // it may only when the old one may go, which asks every layer's mark.
    if spec.write == old.write && old.layers.is_empty() {
        return None;
    }
    stays(old, Named::WriteFile)
}

/// Why a forget that keeps the volume keeps `record` too.
fn kept_for(record: &Record) -> Option<Why> {
    if record.layers.iter().any(|layer| layer.key.is_none()) {
        return Some(Why::LayerNotStored);
    }
    if record.at_rest {
        return None;
    }
    // A good last flush says only that the writes are safe in the write
    // file. Only a record at rest says that there are none outside a layer.
    let failed = matches!(record.phase, Phase::Failed(_));
    if failed || record.flush_known() {
        Some(Why::WriteFileNotSealed)
    } else {
        Some(Why::FlushNotKnown)
    }
}

/// Whether `spec` asks for the serve that `record` is of. A later change
/// edits a record's list of layers in place; this function is the one
/// place that says what the same serve is, and nothing else compares a
/// spec with a record.
pub(crate) fn same_serve(record: &Record, spec: &VolumeSpec) -> Result<(), Why> {
    if record.bind_counter != spec.bind_counter {
        return Err(Why::OtherBind);
    }
    let same = record.holder == spec.holder
        && record.list_version == spec.list_version
        && record.node_counter == spec.node_counter
        && record.serve_counter == spec.serve_counter
        && record.layers.len() == spec.layers.len()
        // A replace takes over a key, a local file and its digest that the
        // list did not give; a repeat of that serve gives none again.
        && record.layers.iter().zip(&spec.layers).all(|(here, asked)| here.is_listed_as(asked))
        && record.write == spec.write;
    if same { Ok(()) } else { Err(Why::OtherSpec) }
}

/// What [`Inner::draw_again`] did.
enum Drawn {
    /// The record has another ID.
    Another,
    /// No other ID can be had; the record is as it was.
    NoNumber,
    /// Not shown that the old ID holds nothing of ours; nothing was changed.
    NotShown,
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

/// Whether the program of this serve says that a flush failed.
fn says_failed(serve: ServeId, health: &Health) -> bool {
    health.flush_failed == Some(true) && ours(serve.0, serve.1, health).is_ok()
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
            _ => {
                let mut entry = Entry::new(serve, state);
                let had = entries.remove(&volume);
                if let Some(had) = had.filter(|had| had.next == Some(serve.1)) {
                    entry.follow(had);
                }
                entries.insert(volume, entry);
            }
        }
        drop(entries);
        self.changed();
    }

    /// Gives the volume the entry of `new`, a serve of the write file that
    /// `old` had. A failed flush of `old`, noted already or told later, is
    /// one of `new`; nothing else of the old entry stays.
    pub(crate) fn note_again(&self, volume: Uuid, old: ServeId, new: ServeId) {
        let mut entry = Entry::new(new, VolumeState::Starting);
        let mut entries = self.entries();
        let had = entries.remove(&volume);
        let of_old = |had: &Entry| (had.device_id, had.owner_tag) == old || had.next == Some(old.1);
        if let Some(had) = had.filter(of_old) {
            entry.follow(had);
        }
        if !entry.earlier.contains(&old.1) {
            entry.earlier.push(old.1);
        }
        entries.insert(volume, entry);
        drop(entries);
        self.changed();
    }

    /// Notes that the record can have `tag` now, for a serve of the write file
    /// that `old` has. The entry of that serve takes the failed flush along.
    pub(crate) fn may_be_again(&self, volume: Uuid, old: ServeId, tag: u64) {
        let mut entries = self.entries();
        let entry = entries.get_mut(&volume);
        if let Some(entry) = entry.filter(|entry| (entry.device_id, entry.owner_tag) == old) {
            entry.next = Some(tag);
        }
    }

    /// Adds the entry that the open found.
    fn insert(&self, volume: Uuid, entry: Entry) {
        self.entries().insert(volume, entry);
        self.changed();
    }

    /// Forgets the volume's entry, and so frees its device ID.
    pub(crate) fn remove_entry(&self, volume: Uuid) {
        let mut entries = self.entries();
        let entry = entries.remove(&volume);
        // Under the lock, so that no look finds neither note.
        if let Some(entry) = entry.as_ref().filter(|entry| entry.flush_failed) {
            entry.forgotten_failed.store(true, SeqCst);
        }
        drop(entries);
        if entry.is_some() {
            self.changed();
        }
    }

    pub(crate) fn changed(&self) {
        self.changes.send_modify(|count| *count += 1);
    }

    /// Keeps `hold` as the volume's open device.
    fn keep(&self, volume: Uuid, hold: Arc<Hold>) {
        if let Some(entry) = self.entries().get_mut(&volume) {
            entry.held = Some(hold);
        }
    }

    /// Gives up the volume's open device. Nothing waits for its close.
    pub(crate) fn let_go(&self, volume: Uuid) {
        if let Some(entry) = self.entries().get_mut(&volume) {
            entry.held = None;
            entry.job = None;
        }
    }

    /// The volume's open device, without keeping it open.
    fn held(&self, volume: Uuid) -> Weak<Hold> {
        let entries = self.entries();
        let held = entries.get(&volume).and_then(|entry| entry.held.as_ref());
        held.map(Arc::downgrade).unwrap_or_default()
    }

    /// Whether a stop of this serve saw the last flush good. With `now` that
    /// is noted first. The note is in memory only.
    fn saw_good_flush(&self, volume: Uuid, serve: ServeId, now: bool) -> bool {
        let mut entries = self.entries();
        let entry = entries
            .get_mut(&volume)
            .filter(|entry| (entry.device_id, entry.owner_tag) == serve);
        entry.is_some_and(|entry| {
            entry.saw_good_flush |= now;
            entry.saw_good_flush
        })
    }

    /// Drops the note once the record says it.
    fn good_flush_written(&self, volume: Uuid) {
        if let Some(entry) = self.entries().get_mut(&volume) {
            entry.saw_good_flush = false;
        }
    }

    /// Writes that the stop saw the last flush good. `false` when that could
    /// not be written; the stop goes on, and the record does not say it. A
    /// record that is [`RecordError::Busy`] is an error, so that the caller
    /// stops again. The caller holds the volume's lock.
    async fn mark_flushed(&self, volume: Uuid) -> Result<bool, Error> {
        let Some(record) = self.read(volume).await? else {
            return Ok(false);
        };
        let writing = self.writing().await?;
        let mark = move |dir: &RecordDir| dir.set_flushed_at_stop(&record.identity());
        let written = self.change(&writing, volume, false, mark).await;
        if busy(&written) {
            return written.map(|()| false);
        }
        if let Err(error) = &written {
            tracing::error!(
                %volume,
                %error,
                "the volume's record could not take the mark of a good last flush"
            );
        }
        Ok(written.is_ok())
    }

    /// Opens the device, unless the volume holds one already. A device that
    /// is opened here is kept only if, after the open, its ID still has the
    /// endpoint's numbers and the program still says that it is ours. With
    /// `again`, a health call that gets no answer is repeated until that
    /// deadline; an answer that is wrong fails at once.
    async fn hold(
        &self,
        volume: Uuid,
        (device_id, owner_tag): ServeId,
        endpoint: &Endpoint,
        again: Option<Option<Instant>>,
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
        let deadline = again.flatten();
        let left = || deadline.map(|deadline| deadline.saturating_duration_since(Instant::now()));
        let over = || left().is_some_and(|left| left.is_zero()) || self.usable().is_err();
        let health = loop {
            let control_limit = self.config.control_limit;
            let limit = left().map_or(control_limit, |left| left.min(control_limit));
            let error = match self.health(volume, limit).await {
                Ok(health) => break health,
                Err(error) => error,
            };
            let last = error.to_string();
            if again.is_none() || over() {
                return Err(StartFailure::NoAnswer { last });
            }
            // The pause, cut at the deadline.
            let pause = after(self.config.health_pause);
            within(deadline, within(pause, pending::<()>())).await;
            if over() {
                return Err(StartFailure::NoAnswer { last });
            }
        };
        ours(device_id, owner_tag, &health)?;
        if health.flush_failed == Some(true) {
            return Err(StartFailure::FlushFailed);
        }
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

    /// Whether the volume's program left the mark of a failed flush. An error
    /// says neither: the volume is then not known to be good, and not known
    /// to have failed.
    pub(crate) async fn marked(&self, volume: Uuid) -> Result<bool, Error> {
        let directory = self.config.directory_of(volume);
        let found = blocking(move || mark_found(&directory)).await?;
        match found {
            Err(RecordError::NoDirectory) => Ok(false),
            found => found.map_err(|source| Error::Record { volume, source }),
        }
    }

    /// Writes a failed flush that is not in the record yet, before a verb
    /// acts on the record. The caller holds the volume's lock. A write that
    /// fails makes the call an error, and each time it is logged. `true`
    /// means that the record, as the caller read it, did not say failed.
    pub(crate) async fn settle(&self, volume: Uuid, record: &mut Record) -> Result<bool, Error> {
        let serve = (record.device_id, record.owner_tag);
        if self.marked(volume).await? {
            self.hear(volume, serve);
        }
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

    /// What a deletion takes from a failed flush. Nothing is written: a
    /// deleted volume needs no record of it, and a full disk must not stop
    /// the deletion.
    async fn settle_for_deletion(&self, volume: Uuid, record: &mut Record) {
        let serve = (record.device_id, record.owner_tag);
        if matches!(self.marked(volume).await, Ok(true)) {
            self.hear(volume, serve);
        }
        if self.flush_failed(volume, serve) && !matches!(record.phase, Phase::Failed(_)) {
            record.phase = Phase::Failed(FailReason::FlushFailed);
        }
    }

    /// Looks after each seal that the records say has not ended.
    async fn tend_held(self: &Arc<Self>) {
        let volumes: Vec<Uuid> = self.entries().keys().copied().collect();
        for volume in volumes {
            match self.read(volume).await {
                Ok(Some(record)) if record.held_seal.is_some() => self.tend(volume),
                Ok(_) => {}
                Err(error) => tracing::error!(%volume, %error, "a seal may not have ended"),
            }
        }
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

    /// The volumes whose record could not be told of a sync that still ran.
    fn doubt_unwritten(&self) -> MutexGuard<'_, BTreeSet<Uuid>> {
        let unwritten = self.doubt_unwritten.lock();
        unwritten.unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn syncing(&self) -> MutexGuard<'_, Vec<(Uuid, ServeId, Job)>> {
        self.syncing.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn syncs_running(&self) -> impl Iterator<Item = (Uuid, ServeId)> {
        let running = self.syncing();
        let running = running.iter().filter(|(_, _, job)| runs_sync(job));
        let running: Vec<_> = running.map(|&(volume, serve, _)| (volume, serve)).collect();
        running.into_iter()
    }

    /// The last look of a close at the syncs of devices. A sync that still
    /// runs after a short wait ([`Config::control_limit`], and at most half
    /// the close's time) can fail with nobody left to hear it, so the record
    /// of its volume says that the writes are in doubt. `said` gets each
    /// volume whose record needs no more word; the close may cut this call
    /// anywhere, so what is not in it is not known to be said.
    async fn doubt_running_syncs(&self, said: &mut BTreeSet<Uuid>) {
        let jobs: Vec<Job> = self
            .syncing()
            .iter()
            .map(|(_, _, job)| job.clone())
            .collect();
        let wait = self.config.control_limit.min(self.config.close_limit / 2);
        within(after(wait), async {
            for mut job in jobs {
                while runs_sync(&job) && job.changed().await.is_ok() {}
            }
        })
        .await;
        for (volume, serve) in self.syncs_running() {
            match self.doubt(volume, serve).await {
                Ok(()) => {
                    said.insert(volume);
                }
                Err(error) => {
                    tracing::error!(%volume, %error, "a sync still runs and the record does not say it");
                    self.doubt_unwritten().insert(volume);
                }
            }
        }
    }

    async fn doubt(&self, volume: Uuid, serve: ServeId) -> Result<(), Error> {
        let serve = self
            .entries()
            .get(&volume)
            .filter(|entry| entry.takes_failure_of(serve))
            .map_or(serve, |entry| (entry.device_id, entry.owner_tag));
        let record = self.read(volume).await?;
        // A record of another serve, or a deleted one, needs no word.
        let Some(record) = record
            .filter(|record| (record.device_id, record.owner_tag) == serve && !record.deleted)
        else {
            return Ok(());
        };
        let writing = self.writing_failure().await?;
        let doubt = move |dir: &RecordDir| dir.set_writes_in_doubt(&record.identity());
        self.change(&writing, volume, false, doubt).await
    }

    /// Begins, for each volume with a failed flush that its record may not
    /// say, one write of the failure into the record. It waits for no
    /// volume's lock: the verb that holds one writes the failure itself or
    /// meets [`Error::Closed`]. Each write is a task of its own, so that one
    /// that hangs holds up no other.
    fn record_failures(self: &Arc<Self>, until: Option<Instant>) -> Vec<JoinHandle<()>> {
        // After a close, or with one that waits, nothing more is written.
        if !matches!(self.closed.try_read(), Ok(closed) if !*closed) {
            return Vec::new();
        }
        let record = move |(volume, serve)| {
            let inner = Arc::clone(self);
            tokio::spawn(async move {
                let Ok(_held) = inner.locks.owned_gate(volume).try_lock() else {
                    return;
                };
                // A busy record is tried again while the close has time left.
                // The close names a volume whose write failed.
                while busy(&inner.fail(volume, serve).await)
                    && until.is_none_or(|until| Instant::now() < until)
                {}
            })
        };
        let found = Self::unrecorded(&self.entries());
        found.into_iter().map(record).collect()
    }

    /// The part of [`Supervisor::close`] after its first poll.
    async fn finish_close(
        self: Arc<Self>,
        deadline: Option<Instant>,
        turn: Option<tokio::sync::OwnedMutexGuard<()>>,
        writes: Vec<JoinHandle<()>>,
    ) -> Result<(), CloseError> {
        let inner = &self;
        // Without the turn another close still runs, and shuts the gate.
        let turn = match turn {
            Some(turn) => Some(turn),
            None => within(deadline, Arc::clone(&inner.close_turn).lock_owned()).await,
        };
        // A write that the limit leaves runs on and keeps the gate.
        within(deadline, async {
            for write in writes {
                drop(write.await);
            }
        })
        .await;
        // Before the gate shuts: the record still takes a write.
        let mut said = BTreeSet::new();
        if turn.is_some() {
            within(deadline, inner.doubt_running_syncs(&mut said)).await;
        }
        let writes_ended = if turn.is_some() {
            let mut gate = Box::pin(Arc::clone(&inner.closed).write_owned());
            // The gate is polled before the deadline, so the close is in its
            // queue also when no time is left: from here on calls are refused.
            match within(deadline, &mut gate).await {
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
            }
        } else {
            false
        };
        // Every state reads as none from here on.
        inner.changed();
        // Looked for only now: a flush can have failed since the writes.
        let unrecorded: Vec<Uuid> = {
            let entries = inner.entries();
            inner.close_looked.store(true, SeqCst);
            let found = Inner::unrecorded(&entries).into_iter();
            let mut found: BTreeSet<Uuid> = found.map(|(volume, _)| volume).collect();
            found.extend(inner.doubt_unwritten().iter().copied());
            // Also a volume that the limit left before its record said it.
            let running = inner.syncs_running().map(|(volume, _)| volume);
            found.extend(running.filter(|volume| !said.contains(volume)));
            found.into_iter().collect()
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

    pub(crate) fn unmarked(&self) -> MutexGuard<'_, HashSet<Uuid>> {
        self.unmarked.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn foreign(&self) -> MutexGuard<'_, HashSet<u32>> {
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
    ///
    /// The caller has seen the program gone, as [`Host`] says it, before it
    /// calls this: no add of ours can land after that. So
    /// [`DeviceEnd::NotOurs`] says that our device is gone too, since a
    /// number holds one device and a device does not move.
    pub(crate) async fn end_device(
        &self,
        held: impl Sized,
        volume: Uuid,
        serve: ServeId,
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
        let ended = answered.ok_or_else(lost)?.map_err(failed)?;
        match ended {
            Ended::Ended | Ended::NotThere => {
                self.foreign().remove(&serve.0);
                Ok(match ended {
                    Ended::Ended => DeviceEnd::Ended,
                    _ => DeviceEnd::NotThere,
                })
            }
            Ended::NotOurs => {
                self.foreign().insert(serve.0);
                Ok(DeviceEnd::NotOurs)
            }
            Ended::StillHeld | Ended::NotKnown => Ok(DeviceEnd::NotInTime),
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

    /// Whether a close was asked for.
    pub(crate) fn closing(&self) -> bool {
        self.closing.load(SeqCst)
    }

    /// `Ok` until a close was asked for.
    pub(crate) fn usable(&self) -> Result<(), Error> {
        match self.closing.load(SeqCst) {
            false => Ok(()),
            true => Err(Error::Closed),
        }
    }

    /// `Ok` when the start is done.
    pub(crate) fn started(&self, volume: Uuid) -> Result<(), Error> {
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

    #[cfg(test)]
    pub(crate) fn after_look(&self) -> Option<Hook> {
        let hook = self.after_look.lock();
        hook.unwrap_or_else(PoisonError::into_inner).clone()
    }

    /// Takes the gate for one step that writes. A close waits until the
    /// gate is dropped; after a close was asked for there is no new step.
    pub(crate) async fn writing(&self) -> Result<Gate<'_>, Error> {
        let gate = self.writing_failure().await?;
        self.usable()?;
        Ok(gate)
    }

    /// The gate for the write of a failed flush, which a close waits for and
    /// begins itself. So it is there until the close has shut the gate.
    pub(crate) async fn writing_failure(&self) -> Result<Gate<'_>, Error> {
        let gate = self.closed.read().await;
        if *gate { Err(Error::Closed) } else { Ok(gate) }
    }

    /// Runs one call that acts on a program, as one step that writes.
    pub(crate) async fn step<T>(&self, call: impl Future<Output = T>) -> Result<T, Error> {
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
        // A tree of another boot with a failed flush reads as failed.
        if matches!(read, Err(RecordError::OtherBoot)) {
            let directory = self.config.directory_of(volume);
            if blocking(move || flush_had_failed(&directory)).await? {
                let source = RecordError::VolumeFailed(FailReason::FlushFailed);
                return Err(record_error(volume, source));
            }
        }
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
        let changed = changed.and_then(|()| {
            let once = self.fail_next_change.swap(false, SeqCst);
            match once || self.fail_changes.load(SeqCst) {
                true => Err(record_error(
                    volume,
                    RecordError::Io(io::Error::other("a test failed this sync")),
                )),
                false => Ok(()),
            }
        });
        changed
    }

    /// Makes a change of the volume's record again while it is
    /// [`RecordError::Busy`], until `deadline` or until a close is asked for.
    pub(crate) async fn while_busy(
        &self,
        gate: &Gate<'_>,
        volume: Uuid,
        deadline: Option<Instant>,
        work: impl Fn(&RecordDir) -> Result<(), RecordError> + Clone + Send + 'static,
    ) -> Result<(), Error> {
        loop {
            let changed = self.change(gate, volume, false, work.clone()).await;
            let over = deadline.is_some_and(|deadline| Instant::now() >= deadline)
                || self.closing.load(SeqCst);
            if !busy(&changed) || over {
                return changed;
            }
        }
    }

    /// Why a serve that does not say that the file system is made is
    /// refused. A record that says it is made has a name of its own for that,
    /// so that no caller makes the file system a second time.
    pub(crate) async fn not_made(&self, volume: Uuid) -> Error {
        let gate = self.locks.gate(&volume);
        let _held = gate.lock().await;
        match self.read(volume).await {
            Ok(Some(record)) if record.file_system_made => {
                let (phase, why) = (record.phase, Why::FileSystemMade);
                Error::Refused { volume, phase, why }
            }
            _ => Error::FileSystemNotMade { volume },
        }
    }

    async fn set_made(&self, volume: Uuid, record: &Record) -> Result<(), Error> {
        let writing = self.writing().await?;
        let record = record.clone();
        let made = move |dir: &RecordDir| dir.set_file_system_made(&record.identity());
        self.change(&writing, volume, false, made).await
    }

    /// Marks the volume's record deleted. No file of the volume goes before
    /// the mark is on disk.
    async fn mark_deleted(&self, volume: Uuid, record: Record) -> Result<(), Error> {
        // The gate is given back at once: each removal takes it again.
        let writing = self.writing().await?;
        let mark = move |dir: &RecordDir| dir.mark_deleted(&record.identity());
        let marked = self.change(&writing, volume, false, mark).await;
        drop(writing);
        if marked.is_err() {
            self.unmarked().insert(volume);
            self.release(volume).await;
        } else {
            self.unmarked().remove(&volume);
        }
        marked
    }

    /// Ends the device of a volume whose record is marked deleted. A device
    /// with another tag under its ID is not this volume's, and stops nothing.
    pub(crate) async fn end_marked(
        &self,
        held: impl Sized,
        volume: Uuid,
        serve: ServeId,
    ) -> Result<DeviceEnd, Error> {
        self.end_device(held, volume, serve).await
    }

    /// Removes the tree of a volume whose record is marked deleted.
    async fn finish_deletion(&self, volume: Uuid) -> Result<(), Error> {
        self.let_go(volume);
        remove_deleted(self, volume).await?;
        self.at(Step::ForgetRemoved).await;
        self.remove_entry(volume);
        Ok(())
    }

    /// The record of `volume` whose write file this holder and bind can
    /// have removed now. The caller holds the volume's lock.
    async fn to_remove(
        &self,
        volume: Uuid,
        holder: &str,
        bind_counter: u64,
    ) -> Result<Record, Error> {
        let record = self.read(volume).await?;
        let mut record = record.ok_or(Error::NoRecord { volume })?;
        let refused = |record: &Record, why| {
            let phase = record.phase;
            Err(Error::Refused { volume, phase, why })
        };
        if record.deleted || self.unmarked().contains(&volume) {
            return refused(&record, Why::Deleted);
        }
        if record.bind_counter != bind_counter {
            return refused(&record, Why::OtherBind);
        }
        if record.holder != holder {
            return refused(&record, Why::OtherHolder);
        }
        self.settle(volume, &mut record).await?;
        match record.phase {
            Phase::Failed(_) => return refused(&record, Why::Ended),
            Phase::Starting | Phase::Serving => return refused(&record, Why::NotStopped),
            Phase::Stopping if !record.at_rest => return refused(&record, Why::NotAtRest),
            Phase::Stopping => {}
        }
        if let Some(why) = stays(&record, Named::WriteFile) {
            return refused(&record, why);
        }
        Ok(record)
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
    pub(crate) async fn health(
        &self,
        volume: Uuid,
        limit: Duration,
    ) -> Result<Health, ControlError> {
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
    async fn live(&self, volume: Uuid, record: &Record) -> Result<(Endpoint, Arc<Hold>), NotLive> {
        let checks = self.live_checks(volume, record);
        let checked = within(after(self.config.control_limit), checks).await;
        checked.unwrap_or_else(|| Err(NotLive::Other(NO_ANSWER.to_owned())))
    }

    async fn live_checks(
        &self,
        volume: Uuid,
        record: &Record,
    ) -> Result<(Endpoint, Arc<Hold>), NotLive> {
        let other = NotLive::Other;
        match self.host.state(volume).await {
            Ok(HostState::Running) => {}
            Ok(HostState::Gone) => return Err(other("the program is gone".to_owned())),
            Err(error) => return Err(other(format!("the host could not say: {error}"))),
        }
        let health = self.health(volume, self.config.control_limit).await;
        let health = health.map_err(|error| other(error.to_string()))?;
        let serve = (record.device_id, record.owner_tag);
        // In every phase.
        if says_failed(serve, &health) {
            return Err(NotLive::FlushFailed);
        }
        if health.phase != MgrPhase::Serving {
            let phase = format!("the program is in phase {:?}", health.phase);
            return Err(other(phase));
        }
        let checked = ours(record.device_id, record.owner_tag, &health);
        checked.map_err(|error| other(error.to_string()))?;
        let confirmed = self.confirm(record.device_id, &health).await;
        let endpoint = confirmed.map_err(|error| other(error.to_string()))?;
        match self.hold(volume, serve, &endpoint, None).await {
            Ok(hold) => Ok((endpoint, hold)),
            Err(StartFailure::FlushFailed) => Err(NotLive::FlushFailed),
            Err(error) => Err(other(error.to_string())),
        }
    }

    /// What the open finds for one record. It starts and ends nothing and
    /// writes nothing.
    async fn look(&self, volume: Uuid, record: &Record) -> (Found, Entry) {
        let serve = (record.device_id, record.owner_tag);
        // The entry of a failed flush that the record does not say yet.
        let heard = || {
            let state = VolumeState::Failed(FailReason::FlushFailed);
            let mut entry = Entry::new(serve, state);
            entry.flush_failed = true;
            (Found::FlushFailed, entry)
        };
        let failed = matches!(record.phase, Phase::Failed(_));
        // A look-up that fails says nothing: the volume is then lost, whatever
        // its record says, unless that says failed.
        let unknown = match self.marked(volume).await {
            Ok(true) if !failed => return heard(),
            Err(error) if !failed => Some(error.to_string()),
            _ => None,
        };
        let lost = |why| (Found::Lost(why), Entry::new(serve, VolumeState::Lost));
        if record.phase == Phase::Serving {
            if let Some(why) = unknown {
                return lost(why);
            }
            return match self.live(volume, record).await {
                Ok((endpoint, hold)) => {
                    let mut entry = Entry::new(serve, VolumeState::Serving(endpoint.clone()));
                    entry.held = Some(hold);
                    (Found::Adopted(endpoint), entry)
                }
                Err(NotLive::FlushFailed) => heard(),
                Err(NotLive::Other(why)) => lost(why),
            };
        }
        let deadline = after(self.config.control_limit);
        let state = self.state(volume).await;
        let running = !matches!(state, Ok(HostState::Gone));
        if matches!(state, Ok(HostState::Running)) && !matches!(record.phase, Phase::Failed(_)) {
            let asked = self.health(volume, self.config.control_limit);
            let answer = within(deadline, asked).await;
            if matches!(answer, Some(Ok(health)) if says_failed(serve, &health)) {
                return heard();
            }
        }
        if let Some(why) = unknown {
            return lost(why);
        }
        let (found, state) = match record.phase {
            Phase::Failed(reason) => (Found::Failed { running }, VolumeState::Failed(reason)),
            Phase::Stopping => (Found::Stopping { running }, VolumeState::Stopping),
            // A serving record was answered above.
            _ => (Found::Starting { running }, VolumeState::Starting),
        };
        (found, Entry::new(serve, state))
    }

    /// Notes a failed flush that the program told.
    pub(crate) fn hear(&self, volume: Uuid, serve: ServeId) {
        if self.note_flush_failed(volume, serve) {
            metrics::unrecorded(volume, AFTER_CLOSE);
        }
    }

    /// Writes each failed flush that no record is known to say. One that
    /// cannot be written stays noted, and the next verb of its volume tries
    /// it.
    async fn write_failures(&self) {
        let found = Self::unrecorded(&self.entries());
        for (volume, serve) in found {
            let gate = self.locks.gate(&volume);
            let _held = gate.lock().await;
            if let Err(error) = self.fail(volume, serve).await {
                tracing::error!(
                    %volume,
                    %error,
                    "a failed flush could not be written to the volume's record"
                );
            }
        }
    }

    /// Asks the program once for its word on its flushes. A failure that
    /// it tells is noted. `true` means that it said that none had failed.
    pub(crate) async fn flush_word(
        &self,
        volume: Uuid,
        serve: ServeId,
        limit: Duration,
    ) -> Result<bool, ControlError> {
        let health = self.health(volume, limit).await?;
        if says_failed(serve, &health) {
            self.hear(volume, serve);
        }
        let ours = ours(serve.0, serve.1, &health).is_ok();
        Ok(ours && health.flush_failed == Some(false))
    }

    /// Asks for the program's word before a stop moves the record. A failure
    /// that it tells is written first. `true` means that it said that none
    /// had failed. The caller holds the volume's lock.
    async fn ask_flush(&self, volume: Uuid, record: &mut Record) -> Result<bool, Error> {
        if matches!(record.phase, Phase::Failed(_)) {
            return Ok(false);
        }
        let serve = (record.device_id, record.owner_tag);
        let limit = WORD_LIMIT.min(self.config.control_limit);
        let word = self.flush_word(volume, serve, limit).await;
        if self.flush_failed(volume, serve) {
            record.phase = Phase::Failed(self.fail(volume, serve).await?);
        }
        Ok(word.unwrap_or(false))
    }

    /// Writes a new owner tag into the starting `record`. The caller holds
    /// the volume's lock and has seen the old device ended.
    async fn retag(&self, volume: Uuid, record: &mut Record) -> Result<(), Error> {
        let writing = self.writing().await?;
        let next = self.tags.next();
        let owner_tag = next.map_err(|source| Error::Tag { volume, source })?;
        let old = (record.device_id, record.owner_tag);
        // A write that fails can have left the new tag in the record.
        self.may_be_again(volume, old, owner_tag);
        let identity = record.clone();
        let write = move |dir: &RecordDir| dir.set_owner_tag(&identity.identity(), owner_tag);
        self.change(&writing, volume, false, write).await?;
        record.owner_tag = owner_tag;
        self.note_again(volume, old, (record.device_id, owner_tag));
        Ok(())
    }

    /// Picks the lowest free device ID for `volume`, whose own it may be,
    /// and lets `take` hold it while the entries are locked. With none free,
    /// each ID that held another's device is asked again first.
    async fn take_device_id(
        &self,
        volume: Uuid,
        take: impl Fn(&mut HashMap<Uuid, Entry>, u32),
    ) -> Result<u32, Error> {
        let pick = || {
            let mut entries = self.entries();
            let mut taken = self.foreign().clone();
            for (other, entry) in entries.iter() {
                if *other != volume {
                    taken.extend([entry.device_id].into_iter().chain(entry.coming_id));
                }
            }
            let first = self.config.first_device_id;
            let mut range = first..first.saturating_add(self.config.device_id_count);
            let device_id = range.find(|device_id| !taken.contains(device_id))?;
            take(&mut entries, device_id);
            Some(device_id)
        };
        if let Some(device_id) = pick() {
            return Ok(device_id);
        }
        self.ask_foreign(volume).await?;
        pick().ok_or(Error::NoDeviceId { volume })
    }

    /// Frees each ID of another's device that has no device now. The end is
    /// asked with a tag that no device has, so it ends none.
    async fn ask_foreign(&self, volume: Uuid) -> Result<(), Error> {
        let held: Vec<u32> = self.foreign().iter().copied().collect();
        let deadline = after(self.config.device_limit);
        for device_id in held {
            let tag = self.tags.next();
            let tag = tag.map_err(|source| Error::Tag { volume, source })?;
            let asked = within(deadline, self.devices.end(device_id, tag)).await;
            if matches!(asked, Some(Ok(Ended::NotThere))) {
                self.foreign().remove(&device_id);
            }
        }
        Ok(())
    }

    /// Takes a free device ID, makes the volume's directory and writes the
    /// first record of the volume, in phase starting.
    async fn create(&self, spec: VolumeSpec) -> Result<Record, Error> {
        let volume = spec.id;
        let gate = self.writing().await?;
        // Before anything is taken or written: with no tag there is no serve.
        let tag = self.tags.next();
        let owner_tag = tag.map_err(|source| Error::Tag { volume, source })?;
        let take = |entries: &mut HashMap<Uuid, Entry>, device_id| {
            let entry = Entry::new((device_id, owner_tag), VolumeState::Starting);
            entries.insert(volume, entry);
        };
        let device_id = self.take_device_id(volume, take).await?;
        self.changed();
        let record = Record {
            boot_id: self.config.boot_id.clone(),
            volume_id: volume.to_string(),
            holder: spec.holder,
            bind_counter: spec.bind_counter,
            list_version: spec.list_version,
            node_counter: spec.node_counter,
            serve_counter: spec.serve_counter,
            layers: spec.layers,
            write: spec.write,
            device_id,
            owner_tag,
            phase: Phase::Starting,
            at_rest: false,
            flushed_at_stop: false,
            file_system_made: spec.file_system_made,
            writes_in_doubt: false,
            rest_asked: false,
            recoveries: Vec::new(),
            deleted: false,
            coming_write: None,
            held_seal: None,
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
                    if health.flush_failed == Some(true) {
                        return Err(StartFailure::FlushFailed);
                    }
                    match health.phase {
                        MgrPhase::Serving => {
                            let confirm = self.confirm(spec.device_id, &health);
                            let named = within(deadline, confirm).await;
                            let endpoint = named.unwrap_or_else(|| {
                                Err(StartFailure::Devices(NO_ANSWER.to_owned()))
                            })?;
                            let serve = (spec.device_id, spec.owner_tag);
                            let held = self.hold(spec.volume, serve, &endpoint, Some(deadline));
                            let held = within(deadline, held).await;
                            let hold = held
                                .unwrap_or_else(|| Err(StartFailure::Open(NO_ANSWER.to_owned())))?;
                            return Ok((endpoint, hold));
                        }
                        MgrPhase::Starting => last = "the program starts".to_owned(),
                        MgrPhase::Stopping => return Err(StartFailure::MgrStopping),
                        MgrPhase::Failed(reason) if reason == NUMBER_TAKEN => {
                            return Err(StartFailure::NumberTaken);
                        }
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

    /// After a refused add. Another number is drawn only when both are
    /// shown: our program has ended, and the device at the old number is
    /// another's or is not there, with no add of ours open. Then the old
    /// number is listed as another's and the new one goes into the record.
    async fn draw_again(
        &self,
        volume: Uuid,
        record: &mut Record,
        deadline: Option<Instant>,
    ) -> Result<Drawn, Error> {
        let kill = within(after(self.config.stop_limit), self.host.stop(volume, true));
        if !matches!(kill.await, Some(Ok(()))) || self.gone(volume).await.is_err() {
            return Ok(Drawn::NotShown);
        }
        // The fill ends the device only if it has our tag. One of our tag is
        // an end too, and yet no proof that the refused add was the only one.
        let serve = (record.device_id, record.owner_tag);
        let end = within(deadline, self.end_device((), volume, serve)).await;
        if !matches!(end, Some(Ok(DeviceEnd::NotOurs | DeviceEnd::NotThere))) {
            return Ok(Drawn::NotShown);
        }
        self.foreign().insert(record.device_id);
        let coming = |entries: &mut HashMap<Uuid, Entry>, device_id| {
            if let Some(entry) = entries.get_mut(&volume) {
                entry.coming_id = Some(device_id);
            }
        };
        let Ok(device_id) = self.take_device_id(volume, coming).await else {
            return Ok(Drawn::NoNumber);
        };
        let of = record.clone();
        let gate = self.writing().await?;
        let draw = move |dir: &RecordDir| dir.set_device_id(&of.identity(), device_id);
        self.while_busy(&gate, volume, deadline, draw).await?;
        record.device_id = device_id;
        if let Some(entry) = self.entries().get_mut(&volume) {
            entry.device_id = device_id;
            entry.coming_id = None;
        }
        Ok(Drawn::Another)
    }

    /// Brings the volume of a record in phase starting to serving. When
    /// that fails, it kills the program and moves the record to stopping,
    /// and then puts it at rest if it can; after a failed flush the record
    /// moves to failed, not to stopping, and gets no mark. `held` is the
    /// volume's lock.
    pub(crate) async fn bring_up(
        &self,
        held: impl Sized + Send,
        volume: Uuid,
        record: Record,
    ) -> Result<Endpoint, Error> {
        let mut record = record;
        let deadline = after(self.config.start_limit);
        // A record that is not known to be off a device is not put at rest.
        let mut not_shown = false;
        let mut started = loop {
            let spec = MgrSpec {
                volume,
                directory: self.config.directory_of(volume),
                socket: self.config.socket_of(volume),
                device_id: record.device_id,
                owner_tag: record.owner_tag,
                boot_id: self.config.boot_id.clone(),
            };
            let started = match self.step(within(deadline, self.host.start(&spec))).await? {
                Some(Ok(())) => {
                    self.at(Step::ServeStarted).await;
                    self.poll(&spec, deadline).await
                }
                Some(Err(error)) => Err(StartFailure::Host(error.to_string())),
                None => Err(StartFailure::Host(NO_ANSWER.to_owned())),
            };
            if !matches!(started, Err(StartFailure::NumberTaken)) {
                break started;
            }
            match self.draw_again(volume, &mut record, deadline).await? {
                Drawn::Another => {}
                Drawn::NoNumber => break started,
                Drawn::NotShown => {
                    not_shown = true;
                    break Err(StartFailure::Devices(NUMBER_NOT_KNOWN.to_owned()));
                }
            }
        };
        let serve = (record.device_id, record.owner_tag);
        // A program that could not say it may still have left the mark.
        let mut unknown = false;
        match self.marked(volume).await {
            Ok(false) => {}
            Ok(true) => started = Err(StartFailure::FlushFailed),
            Err(error) => {
                unknown = true;
                if started.is_ok() {
                    started = Err(StartFailure::Record(error.to_string()));
                }
            }
        }
        // The record says a failed flush before anything else is done.
        let flush_failed = matches!(started, Err(StartFailure::FlushFailed));
        if flush_failed {
            self.hear(volume, serve);
            if let Err(error) = self.fail(volume, serve).await {
                tracing::error!(
                    %volume,
                    %error,
                    "a failed flush could not be written to the volume's record"
                );
            }
        }
        // One step that writes: the move to serving, or the kill and the
        // move to stopping.
        let gate = self.writing().await?;
        if started.is_ok() {
            let record = record.clone();
            let serving = move |dir: &RecordDir| dir.set_phase(&record.identity(), Phase::Serving);
            let moved = self.while_busy(&gate, volume, deadline, serving).await;
            match moved {
                Ok(()) => {}
                // Nothing was changed. The program is left running and the
                // record starting, so the same serve goes on with them.
                Err(
                    error @ Error::Record {
                        source: RecordError::Busy,
                        ..
                    },
                ) => return Err(error),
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
                // A record in the stopping phase would let the write file
                // become a layer.
                let until = after(self.config.stop_limit);
                let moved = !flush_failed
                    && self
                        .while_busy(&gate, volume, until, stopping)
                        .await
                        .is_ok();
                if flush_failed {
                    self.let_go(volume);
                }
                if moved {
                    self.let_go(volume);
                    self.note(volume, serve, VolumeState::Stopping);
                }
                drop(gate);
                // A volume not known to be unmarked is not put at rest.
                let at_rest = moved
                    && !left_running
                    && !unknown
                    && !not_shown
                    && self.rest_failed_start(held, volume, &before).await;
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
    /// the program runs. It asks a running program of a volume that has not
    /// failed for its health, and reports one that says that a flush failed
    /// as [`Found::FlushFailed`]; [`Supervisor::start`] writes that into the
    /// record. For a serving record it also names the device and opens it.
    /// The volumes are looked at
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
            undo,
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
            undo,
            changes: watch::Sender::new(0),
            locks: Arc::default(),
            entries: Mutex::new(HashMap::new()),
            holds: Mutex::default(),
            sync_not_lost: Mutex::default(),
            #[cfg(test)]
            fail_cut_sync: AtomicBool::default(),
            foreign: Mutex::default(),
            unmarked: Mutex::default(),
            closed: Arc::default(),
            closing: AtomicBool::default(),
            syncing: Mutex::default(),
            doubt_unwritten: Mutex::default(),
            close_turn: Arc::default(),
            close_looked: AtomicBool::default(),
            #[cfg(test)]
            at_change: Mutex::default(),
            #[cfg(test)]
            fail_next_change: AtomicBool::default(),
            #[cfg(test)]
            unwritable: Mutex::default(),
            #[cfg(test)]
            fail_changes: AtomicBool::default(),
            #[cfg(test)]
            reads_to_a_failure: AtomicUsize::default(),
            started: OnceCell::new(),
            #[cfg(test)]
            before_removal: Mutex::default(),
            #[cfg(test)]
            fail_tree_sync: AtomicBool::new(false),
            marking: Mutex::default(),
            #[cfg(test)]
            after_look: Mutex::default(),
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

    /// Removes the trees of deleted volumes and of another boot, and then lets [`Supervisor::serve`]
    /// and [`Supervisor::local_layers`] in. Until it is done both answer
    /// [`Error::NotStarted`].
    ///
    /// A tree whose record is marked deleted is removed, and so is one of
    /// another boot when no part of it can be the only copy of anything; a
    /// [`crate::KeptReason`] says why one stays. Both wait for the host to
    /// say that no program of the volume runs. The record goes after every
    /// other file, and no symlink is followed. A tree of this boot that is
    /// not marked, a tree with a record that cannot be read and a directory
    /// with no record stay.
    /// A tree that cannot be removed stays too and stops no other volume.
    /// The [`StartReport`] says what was done.
    ///
    /// The removal runs once, in a task of its own: it runs to its end also
    /// when its caller goes away, as long as the runtime lives. A repeat
    /// waits for it and answers the first report. A start that ends with an
    /// error lets nothing in, and a repeat runs the removal again.
    ///
    /// Works in the background start here for each volume whose record says
    /// a seal that has not ended, see [`Supervisor::switch_write_file`].
    pub async fn start(&self) -> Result<StartReport, Error> {
        Self::own(self.clone().start_now()).await
    }

    async fn start_now(self) -> Result<StartReport, Error> {
        let inner = &self.inner;
        inner.usable()?;
        let first = || async {
            // Before a tree is removed and before anything is let in.
            inner.write_failures().await;
            self.finish_rests().await;
            let report = sweep(inner).await?;
            inner.tend_held().await;
            Ok(report)
        };
        let report = inner.started.get_or_try_init(first).await?;
        Ok(report.clone())
    }

    /// The sealed layers of a volume that have a file on this host, oldest
    /// first, from a record of this boot. No record is no layer. A record of
    /// another boot is [`Error::OtherBoot`]; a record that is marked deleted
    /// gives no layer. Before the start is done the
    /// call is [`Error::NotStarted`]. The list names what lies on the host,
    /// never what may be mounted.
    ///
    /// It is the one source from which a caller may start an upload or a
    /// commit of a layer.
    pub async fn local_layers(&self, volume: Uuid) -> Result<Vec<Layer>, Error> {
        let inner = &self.inner;
        inner.usable()?;
        inner.started(volume)?;
        let record = inner.read(volume).await?;
        // A deleted volume has nothing left to upload or to commit.
        let record = record.filter(|record| !record.deleted);
        let mut layers = record.map(|record| record.layers).unwrap_or_default();
        layers.retain(|layer| layer.local.is_some());
        Ok(layers)
    }

    /// Writes into the volume's record the key under which the sealed layer
    /// `layer` is stored away from the host.
    ///
    /// Call it only after the store confirmed that it holds the whole layer
    /// under that key: a later call may rest on the key and give up the
    /// layer's file. The record is not asked again whether that is so.
    ///
    /// `holder` and `bind_counter` are those of the volume's spec, so that a
    /// key of an earlier holder or bind is refused. A layer keeps its first
    /// key: the same key again is `Ok` and another one is an error. An
    /// error can leave the key in the record with its write not synced, so
    /// the caller calls again until the answer is `Ok`. Nothing but the key
    /// changes: a stopped volume that is not at rest stays so.
    ///
    /// `Ok` says nothing about the volume's health: a failed flush known
    /// only in memory is neither written nor told by this call.
    pub async fn set_layer_key(
        &self,
        volume: Uuid,
        holder: &str,
        bind_counter: u64,
        layer: Uuid,
        key: &str,
    ) -> Result<(), Error> {
        let call =
            self.clone()
                .set_layer_key_now(volume, holder.into(), bind_counter, layer, key.into());
        Self::own(call).await
    }

    async fn set_layer_key_now(
        self,
        volume: Uuid,
        holder: String,
        bind_counter: u64,
        layer: Uuid,
        key: String,
    ) -> Result<(), Error> {
        let inner = &self.inner;
        inner.usable()?;
        inner.started(volume)?;
        let gate = inner.locks.gate(&volume);
        let _held = gate.lock().await;
        let record = inner.read(volume).await?;
        let record = record.ok_or(Error::NoRecord { volume })?;
        let phase = record.phase;
        let refused = move |why| Error::Refused { volume, phase, why };
        if record.bind_counter != bind_counter {
            return Err(refused(Why::OtherBind));
        }
        if record.holder != holder {
            return Err(refused(Why::OtherHolder));
        }
        let writing = inner.writing().await?;
        let change = move |dir: &RecordDir| dir.set_layer_key(&record.identity(), layer, &key);
        inner.change(&writing, volume, false, change).await
    }

    /// Closes the supervisor. From the first poll of this call on, every
    /// other call is [`Error::Closed`], and the close runs to its end also
    /// when its caller goes away, as long as the runtime lives.
    /// With `Ok` the supervisor writes nothing more: it changes no record,
    /// makes no file, and starts and ends no program. A repeat is safe.
    ///
    /// First it writes into each volume's record, once, the failure of a
    /// flush that the record does not say yet. It waits for no volume's
    /// lock. Then it waits for the steps that write: a change of a
    /// record, one call that starts or ends a program, or the removal of one
    /// entry of a tree. It does not wait for the health calls of a start.
    ///
    /// It waits for a sync that runs no longer than
    /// [`Config::control_limit`], and at most half of its own limit. The
    /// record of a volume whose sync still runs then says that its writes
    /// are in doubt, and the next supervisor reads that as a failed flush.
    ///
    /// A close that is asked for while another runs waits for that one
    /// first, so no close returns before the failures are written or named.
    ///
    /// All waits together end within [`Config::close_limit`]. A call to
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
        let inner = Arc::clone(&self.inner);
        // All of this is done at the first poll, before any wait.
        let deadline = after(inner.config.close_limit);
        let turn = Arc::clone(&inner.close_turn).try_lock_owned().ok();
        let writes = turn.as_ref().map(|_| inner.record_failures(deadline));
        inner.closing.store(true, SeqCst);
        let writes = writes.unwrap_or_default();
        let close = tokio::spawn(inner.finish_close(deadline, turn, writes));
        // The task ends with no answer only when the runtime ends.
        close.await.unwrap_or_else(|_| {
            let entries = self.inner.entries();
            self.inner.close_looked.store(true, SeqCst);
            let left = Inner::unrecorded(&entries).into_iter();
            let mut left: BTreeSet<Uuid> = left.map(|(volume, _)| volume).collect();
            drop(entries);
            // No record can be written now: a sync that runs is in doubt.
            left.extend(self.inner.syncs_running().map(|(volume, _)| volume));
            left.extend(self.inner.doubt_unwritten().iter().copied());
            let unrecorded: Vec<Uuid> = left.into_iter().collect();
            for &volume in &unrecorded {
                metrics::unrecorded(volume, "the runtime ended before the close did");
            }
            Err(CloseError {
                unrecorded,
                writes_ended: false,
            })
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
    /// A record that another holds locked for the whole start is
    /// [`Error::Record`] with [`RecordError::Busy`]: the program is left
    /// running, the record says starting, and the same serve goes on.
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
    /// A serve whose [`VolumeSpec::file_system_made`] is `false` changes
    /// nothing and asks no program or device anything. It is
    /// [`Why::FileSystemMade`] when the record says that the file system is
    /// made, and [`Error::FileSystemNotMade`] otherwise. A serve counter of 0
    /// is [`Error::NoServeCounter`], and nothing is read for it. A new attach
    /// that may not take the old record's place is refused before anything is
    /// ended or written.
    pub async fn serve(&self, spec: VolumeSpec) -> Result<Endpoint, Error> {
        Self::own(self.clone().serve_now(spec)).await
    }

    async fn serve_now(self, spec: VolumeSpec) -> Result<Endpoint, Error> {
        let (inner, volume) = (&self.inner, spec.id);
        inner.usable()?;
        inner.started(volume)?;
        if spec.serve_counter == 0 {
            return Err(Error::NoServeCounter { volume });
        }
        // A program opens the write file to serve and to write.
        if !spec.file_system_made {
            return Err(inner.not_made(volume).await);
        }
        let gate = inner.locks.gate(&volume);
        // The serve whose old device this call has ended.
        let mut ended = None;
        // The owner tag of a new attach, taken once.
        let mut tag = None;
        // The lock is given up while an old device is ended, and the record
        // is then read again.
        let (held, mut record, written, remade) = loop {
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
                break (held, record, true, false);
            };
            // A failed flush that is not in the record yet goes there
            // first.
            inner.settle(volume, &mut record).await?;
            let serve = (record.device_id, record.owner_tag);
            let phase = record.phase;
            let refused = move |why| Error::Refused { volume, phase, why };
            // A volume that was to be deleted is not served, also when the
            // record could not say so.
            if record.deleted || inner.unmarked().contains(&volume) {
                return Err(refused(Why::Deleted));
            }
            let made = record.file_system_made;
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
                // Asked before anything is ended or written.
                if let Some(why) = attach_refusal(&record, &spec) {
                    return Err(refused(why));
                }
                // Before any write: with no tag, nothing is written.
                let owner_tag = match tag {
                    Some(tag) => tag,
                    None => {
                        let next = inner.tags.next();
                        let next = next.map_err(|source| Error::Tag { volume, source })?;
                        *tag.insert(next)
                    }
                };
                let new = inner.attach_record(&spec, &record, owner_tag);
                // The record's own checks, before anything is ended.
                inner.check_attach(volume, &record, new.clone()).await?;
                // The record is replaced only after the program and the old
                // device are gone.
                if ended.is_some() && !inner.ending(volume) {
                    // Held until the record names it.
                    let coming = |entries: &mut HashMap<Uuid, Entry>, device_id| {
                        let own = entries.entry(volume);
                        let own = own.or_insert_with(|| Entry::new(serve, VolumeState::Stopping));
                        own.coming_id = Some(device_id);
                    };
                    let mut new = new;
                    new.device_id = inner.take_device_id(volume, coming).await?;
                    let record = inner.attach_again(volume, new, record).await?;
                    break (held, record, true, false);
                }
                inner.gone(volume).await?;
                let end = inner.end_device(held, volume, serve);
                if end.await? == DeviceEnd::NotInTime {
                    let source = NO_ANSWER.into();
                    return Err(Error::Device { volume, source });
                }
                ended = Some(serve);
                inner.at(Step::ServeDeviceEnded).await;
                continue;
            }
            same.map_err(refused)?;
            // A record that does not have the word yet gets it before a
            // program that was told it starts or is answered.
            if !made && matches!(phase, Phase::Starting | Phase::Serving) {
                inner.set_made(volume, &record).await?;
                record.file_system_made = true;
            }
            match phase {
                Phase::Starting => {}
                Phase::Stopping | Phase::Failed(_) => return Err(refused(Why::Ended)),
                Phase::Serving => {
                    let (endpoint, hold) = match inner.live(volume, &record).await {
                        Ok(live) => live,
                        Err(NotLive::FlushFailed) => {
                            inner.hear(volume, serve);
                            let phase = Phase::Failed(inner.fail(volume, serve).await?);
                            let why = Why::Ended;
                            return Err(Error::Refused { volume, phase, why });
                        }
                        Err(NotLive::Other(_)) => {
                            inner.note(volume, serve, VolumeState::Lost);
                            return Err(refused(Why::NotLive));
                        }
                    };
                    // A volume whose seal has not ended is not served again.
                    if record.held_seal.is_some() {
                        return Err(refused(Why::SealUnfinished));
                    }
                    // The device is held before anyone reads the endpoint.
                    inner.keep(volume, hold);
                    inner.note(volume, serve, VolumeState::Serving(endpoint.clone()));
                    return Ok(endpoint);
                }
            }
            // Nothing is started while an end of the device has no answer,
            // and a program that is gone can have left its device.
            if ended.is_some() && !inner.ending(volume) {
                break (held, record, false, true);
            }
            match inner.state(volume).await {
                Ok(HostState::Running) => break (held, record, false, false),
                Ok(HostState::Gone) => {}
                Err(source) => return Err(Error::Host { volume, source }),
            }
            let serve = (record.device_id, record.owner_tag);
            inner.note(volume, serve, VolumeState::Starting);
            let end = inner.end_device(held, volume, serve);
            if end.await? == DeviceEnd::NotInTime {
                let source = NO_ANSWER.into();
                return Err(Error::Device { volume, source });
            }
            ended = Some(serve);
            inner.at(Step::ServeDeviceEnded).await;
        };
        // A device that is made again has a new tag: an end of the old one
        // that had no answer can still come.
        if remade {
            inner.retag(volume, &mut record).await?;
        }
        let serve = (record.device_id, record.owner_tag);
        inner.note(volume, serve, VolumeState::Starting);
        // An earlier call wrote this record and can have failed to sync its
        // directory. A move to the phase that it has writes nothing and syncs
        // it: no program starts on a record that a crash could take away.
        // A retag has written and synced the record.
        if !written && !remade {
            let writing = inner.writing().await?;
            let there = record.clone();
            let sync = move |dir: &RecordDir| dir.set_phase(&there.identity(), there.phase);
            let deadline = after(inner.config.start_limit);
            inner.while_busy(&writing, volume, deadline, sync).await?;
        }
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
        entries.get(&volume).map(|entry| match entry.state {
            // A noted failure ends the endpoint, also while the record
            // cannot be read or written.
            VolumeState::Serving(_) if entry.flush_failed => {
                VolumeState::Failed(FailReason::FlushFailed)
            }
            _ => entry.state.clone(),
        })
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
    /// Before the record moves, the program of a volume that has not failed
    /// is asked once, for at most one second, whether a flush failed.
    /// A clean stop then asks the program to end and waits for the host to
    /// say that it is gone. A failure of that request is not a failure of
    /// the stop. When the clean way fails or passes the stop's limit, and
    /// in a forced stop, the host kills the program. The stop is done when
    /// the host says that the program is gone.
    ///
    /// Then the device is ended with [`Devices::end`], with no lock of the
    /// volume held, and [`Stopped::device`] says what became of it. A stop
    /// that is `Ok` says only that the program is gone: the caller matches on
    /// the [`StopOutcome`] to learn how it ended.
    ///
    /// Only a clean stop whose program said that no flush had failed,
    /// answered the request and ended by itself, with no sync still running,
    /// marks the record as flushed at the stop. Without the mark the write
    /// file of a stopped record is not sealed. When another holds the
    /// record locked, the stop is [`Error::StopNotDone`]: it did not end
    /// the device, and it must be called again. The word of a good flush is
    /// kept in memory, and the repeated stop writes the mark. A supervisor
    /// that ends first loses the word, and the write file is then not
    /// sealed.
    ///
    /// The record stays, in phase stopping: the layers and the write file
    /// may still be owed elsewhere. [`Supervisor::forget`] removes it. The
    /// stop runs to its end also when its caller goes away, as long as the
    /// runtime lives.
    pub async fn stop(&self, volume: Uuid, mode: StopMode) -> Result<StopOutcome, Error> {
        let stopped = Self::own(self.clone().stop_now(volume, mode)).await;
        // Each write of the record comes before the device is ended.
        stopped.map(StopOutcome::of).map_err(|error| match error {
            Error::Record {
                source: RecordError::Busy,
                ..
            } => Error::StopNotDone { volume },
            error => error,
        })
    }

    async fn stop_now(self, volume: Uuid, mode: StopMode) -> Result<Stopped, Error> {
        let inner = &self.inner;
        inner.usable()?;
        let gate = inner.locks.gate(&volume);
        let held = gate.lock().await;
        let record = inner.read(volume).await?;
        let mut record = record.ok_or(Error::NoRecord { volume })?;
        inner.settle(volume, &mut record).await?;
        let flushed = record.flushed_at_stop;
        let said_none = inner.ask_flush(volume, &mut record).await?;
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
        // A sync that runs keeps the device. Its answer is not known yet.
        let synced = inner.held(volume);
        inner.let_go(volume);
        let limit = inner.config.stop_limit;
        let deadline = after(limit);
        let mut stopped = Stopped {
            clean_answered: false,
            killed: mode == StopMode::Forced,
            device: DeviceEnd::NotInTime,
            flush: LastFlush::NotKnown,
        };
        let failed = phase == Phase::Failed(FailReason::FlushFailed);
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
        // The program can have marked a failed flush while it ended.
        let mark = inner.marked(volume).await;
        if matches!(mark, Ok(true)) {
            inner.fail(volume, serve).await?;
        }
        let saw =
            said_none && stopped.clean_answered && !stopped.killed && synced.strong_count() == 0;
        // A stop that could not write it left the word here.
        let good = inner.saw_good_flush(volume, serve, saw)
            && matches!(mark, Ok(false))
            && !inner.flush_failed(volume, serve);
        if good && inner.mark_flushed(volume).await? {
            inner.good_flush_written(volume);
            stopped.flush = LastFlush::NoneFailed;
        }
        // An earlier stop of this serve saw the good flush. Each new serve
        // writes a record without the word.
        if flushed && matches!(mark, Ok(false)) {
            stopped.flush = LastFlush::NoneFailed;
        }
        stopped.device = inner.end_device(held, volume, serve).await?;
        inner.at(Step::StopDeviceEnded).await;
        // A flush can have failed while the volume was stopped.
        if failed || inner.flush_failed(volume, serve) {
            stopped.flush = LastFlush::Failed;
        }
        Ok(stopped)
    }

    /// Ends the device of a volume whose program is gone, and then removes
    /// what `mode` says. With [`ForgetMode::VolumeKept`] that is the record
    /// and no other file, and only when the directory holds nothing else:
    /// with a file or a directory besides those of the record the call is
    /// [`Error::Refused`] with [`Why::FilesStand`] and the record stays. It is
    /// asked before the device is ended and again before the record goes, so
    /// the second refusal can find the device ended already. With [`ForgetMode::VolumeDeleted`] it is the whole
    /// directory of the volume, and no mount is entered. First the record is
    /// marked deleted and synced, before the device is ended; then every other
    /// file goes, and the record goes last. A marked record is never served,
    /// and a later forget or start ends its device and finishes its removal; a
    /// forget of either mode does. A deleted volume with a record of another boot
    /// has no device left and is removed the same way. A marked record is not
    /// listed. With no record, a directory that holds nothing but the lock
    /// file goes; with anything else in it the call is [`Error::NoRecord`].
    ///
    /// With [`DeviceEnd::NotInTime`] the record and the device ID stay, and a
    /// later forget asks again. After [`DeviceEnd::NotOurs`] the record goes
    /// and the device ID stays held until the supervisor is opened again. No
    /// record is [`DeviceEnd::NotThere`], and the volume's device ID is free
    /// then. When the removal fails, the call is an error. The ID is free only
    /// if a read then shows no record; if not, or if the read fails, it stays
    /// held.
    ///
    /// A close waits for the removal of one entry of the volume's directory,
    /// which can be a directory with all below it.
    ///
    /// With [`ForgetMode::VolumeKept`] a failed flush that is not in the
    /// record yet is written first, as in
    /// [`Supervisor::stop`]. Such a forget removes nothing: it is
    /// [`Error::Refused`] with [`Why::JustFailed`], and the next forget goes
    /// on. When the flush fails while the device is ended, the device can be
    /// ended and the record still there; the next forget removes it. A
    /// deletion writes nothing about a failed flush and goes on at once.
    ///
    /// When the record of a deleted volume cannot be marked, the call is an
    /// error and removes no file. Until the process ends, a serve of the
    /// volume is refused with [`Why::Deleted`]. The record on disk does not
    /// say it, so the caller calls again until the answer is `Ok`.
    ///
    /// With [`ForgetMode::VolumeKept`], only a record at rest goes. Every
    /// other one, a failed one too, may have a write file with writes that
    /// are in no layer. It is [`Error::Refused`] and nothing is done: with
    /// [`Why::FlushNotKnown`] when it has not failed and its flush is not
    /// known to be good ([`Record::flush_known`]), which
    /// [`Supervisor::serve_again`] can mend, and else with
    /// [`Why::WriteFileNotSealed`].
    ///
    /// A record that names a layer with no key is [`Error::Refused`] with
    /// [`Why::LayerNotStored`], and nothing is done, unless `mode` is
    /// [`ForgetMode::VolumeDeleted`]. The record is asked again after the
    /// device is ended; a layer found only then is refused the same way,
    /// with the device ended and the record still there. When another serve
    /// took the volume's place while the device was ended, the call is
    /// [`Why::Ended`] and removes and marks nothing. The layer's file can be the only copy,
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
        let found = record_of_any_boot(inner, volume).await;
        if let Ok(Some(record)) = &found
            && record.deleted
        {
            // The device of a record of another boot is gone with its boot.
            if record.boot_id != inner.config.boot_id {
                inner.finish_deletion(volume).await?;
                return Ok(DeviceEnd::NotThere);
            }
            // The call that marked it may not have ended the device.
            let serve = (record.device_id, record.owner_tag);
            inner.gone(volume).await?;
            inner.let_go(volume);
            let device = inner.end_marked(held, volume, serve).await?;
            if device == DeviceEnd::NotInTime {
                return Ok(device);
            }
            let _held = gate.lock().await;
            // Another forget can have removed the tree while the lock was free.
            let now = record_of_any_boot(inner, volume).await?;
            if now.is_some_and(|now| now.deleted && (now.device_id, now.owner_tag) == serve) {
                if device == DeviceEnd::NotOurs {
                    inner.foreign().insert(serve.0);
                }
                inner.finish_deletion(volume).await?;
            }
            return Ok(device);
        }
        // A delete asks nothing about a failed flush of an earlier boot: a
        // read of such a record says failed, and nothing else removes it.
        let other_boot = matches!(&found,
            Ok(Some(record)) if record.boot_id != inner.config.boot_id);
        if other_boot && mode == ForgetMode::VolumeDeleted {
            // The device of that record is gone with its boot.
            inner.gone(volume).await?;
            let record = record_of_any_boot(inner, volume).await?;
            let record = record.ok_or(Error::NoRecord { volume })?;
            inner.mark_deleted(volume, record).await?;
            inner.finish_deletion(volume).await?;
            return Ok(DeviceEnd::NotThere);
        }
        let Some(mut record) = inner.read(volume).await? else {
            inner.remove_entry(volume);
            if mode == ForgetMode::VolumeDeleted {
                remove_empty(inner, volume).await?;
            }
            return Ok(DeviceEnd::NotThere);
        };
        if mode == ForgetMode::VolumeDeleted {
            inner.settle_for_deletion(volume, &mut record).await;
        } else if inner.settle(volume, &mut record).await? {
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
        // A file with no record can hold writes that nothing would name.
        if mode == ForgetMode::VolumeKept && files_stand(inner, volume).await? {
            let (phase, why) = (record.phase, Why::FilesStand);
            return Err(Error::Refused { volume, phase, why });
        }
        inner.gone(volume).await?;
        inner.at(Step::ForgetChecked).await;
        // The mark is on disk before anything of a deleted volume goes, its
        // device too: after a crash or a boot it still says delete.
        if mode == ForgetMode::VolumeDeleted {
            inner.mark_deleted(volume, record.clone()).await?;
        }
        inner.let_go(volume);
        let serve = (record.device_id, record.owner_tag);
        let state = match record.phase {
            Phase::Failed(reason) => VolumeState::Failed(reason),
            _ => VolumeState::Stopping,
        };
        inner.note(volume, serve, state);
        let device = inner.end_device(held, volume, serve).await?;
        if device == DeviceEnd::NotInTime {
            return Ok(device);
        }
        inner.at(Step::ForgetDeviceEnded).await;
        let _held = gate.lock().await;
        // While the lock was free, another forget can have removed the record,
        // and a serve can have made a new one.
        let now = inner
            .entries()
            .get(&volume)
            .map(|entry| (entry.device_id, entry.owner_tag));
        match now {
            // Another forget has removed the record.
            None => return Ok(device),
            // Another serve: nothing was removed, so the call is not done.
            Some(now) if now != serve => {
                let found = record_of_any_boot(inner, volume).await?;
                let phase = found.map_or(record.phase, |found| found.phase);
                let why = Why::Ended;
                return Err(Error::Refused { volume, phase, why });
            }
            Some(_) => {}
        }
        if device == DeviceEnd::NotOurs {
            inner.foreign().insert(record.device_id);
        }
        // Marked by this call or by another forget.
        let found = record_of_any_boot(inner, volume).await?;
        if found.is_some_and(|record| record.deleted) {
            inner.finish_deletion(volume).await?;
            return Ok(device);
        }
        // A flush can have failed while the device was ended.
        if mode == ForgetMode::VolumeDeleted {
            inner.settle_for_deletion(volume, &mut record).await;
        } else if inner.settle(volume, &mut record).await? {
            let (phase, why) = (record.phase, Why::JustFailed);
            return Err(Error::Refused { volume, phase, why });
        }
        // Read again, under the lock that the removal holds: a seal can have
        // added a layer with no key while the device was ended.
        if mode == ForgetMode::VolumeKept
            && let Some(why) = inner.read(volume).await?.as_ref().and_then(kept_for)
        {
            let phase = record.phase;
            return Err(Error::Refused { volume, phase, why });
        }
        if mode == ForgetMode::VolumeDeleted {
            inner.mark_deleted(volume, record).await?;
            inner.finish_deletion(volume).await?;
            return Ok(device);
        }
        // Asked again under the lock: a file can have come while it was free.
        if files_stand(inner, volume).await? {
            let (phase, why) = (record.phase, Why::FilesStand);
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

    /// Removes the write file of a kept volume: one that stopped at rest
    /// and whose layers, at least one, are all marked as stored. A key alone
    /// is not enough. The record stays, and so do the
    /// layer files. The write file of a record at rest holds no write, so
    /// nothing is lost, and a repeat is `Ok`.
    ///
    /// The holder and the bind counter must be the record's. A volume that
    /// failed is refused as [`Why::Ended`], one that starts or serves as
    /// [`Why::NotStopped`], one with a layer that is not marked as stored as
    /// [`Why::LayerNotStored`], and one whose program still runs is
    /// [`Error::StillRunning`]. A volume whose program ended without coming
    /// to rest is [`Why::NotAtRest`], also when it ended while it made the
    /// write file. The call runs to its end also when its caller goes away,
    /// as long as the runtime lives.
    ///
    /// A record with no layer is [`Why::NoLayer`]. A volume that holds
    /// nothing is cleaned by a delete, never by this call.
    pub async fn remove_write_file(
        &self,
        volume: Uuid,
        holder: &str,
        bind_counter: u64,
    ) -> Result<(), Error> {
        let holder = holder.to_owned();
        Self::own(
            self.clone()
                .remove_write_file_now(volume, holder, bind_counter),
        )
        .await
    }

    async fn remove_write_file_now(
        self,
        volume: Uuid,
        holder: String,
        bind_counter: u64,
    ) -> Result<(), Error> {
        let inner = &self.inner;
        inner.usable()?;
        inner.started(volume)?;
        let gate = inner.locks.gate(&volume);
        let held = gate.lock().await;
        let record = inner.to_remove(volume, &holder, bind_counter).await?;
        // A program that runs can have the file open.
        inner.gone(volume).await?;
        // And so can a device that is not ended.
        let serve = (record.device_id, record.owner_tag);
        let end = inner.end_device(held, volume, serve);
        if end.await? == DeviceEnd::NotInTime {
            let source = NO_ANSWER.into();
            return Err(Error::Device { volume, source });
        }
        let _held = gate.lock().await;
        // The lock was free: the record and the program are asked again.
        let record = inner.to_remove(volume, &holder, bind_counter).await?;
        if (record.device_id, record.owner_tag) != serve {
            let (phase, why) = (record.phase, Why::Ended);
            return Err(Error::Refused { volume, phase, why });
        }
        inner.gone(volume).await?;
        let writing = inner.writing().await?;
        let remove = move |dir: &RecordDir| dir.remove_write_file(&record.identity());
        inner.change(&writing, volume, false, remove).await
    }

    /// Every volume of this boot, read from the records now. It answers
    /// also for a volume whose program is gone. The list names what lies on
    /// the host, never what may be mounted.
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
