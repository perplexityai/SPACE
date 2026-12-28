//! The sync of a served volume's block device, and the descriptor that the
//! supervisor holds for it.
//!
//! A flush, and the last close of a descriptor, of a block device whose
//! program stopped can wait without limit. So each sync runs on a thread of
//! its own, and each descriptor is closed on one. Nothing waits for that
//! thread.

use std::fs::File;
use std::io;
use std::mem::ManuallyDrop;
use std::os::unix::fs::{FileTypeExt as _, MetadataExt as _};
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, PoisonError};
use std::thread;
use std::time::Duration;

use async_trait::async_trait;
use nix::sys::stat::{major, minor};
use pplx_space_disk_record::{
    FailReason, NewWrite, Phase, Record, RecordDir, RecordError, SealedLayer,
};
use tokio::sync::{Mutex, MutexGuard, oneshot, watch};
use tokio::time::Instant;
use uuid::Uuid;

use crate::control::ControlError;
use crate::supervisor::{Inner, Step, Supervisor, VolumeState, WORD_LIMIT, blocking};
use crate::{Endpoint, Error, FillError, HostState, Why, after, metrics, within};

/// Opens the block device of a served volume, to sync it later.
#[async_trait]
pub trait DeviceSync: Send + Sync {
    /// Opens the device at `endpoint`. The device stays open until the
    /// answer is dropped.
    async fn open(&self, endpoint: &Endpoint) -> Result<Arc<dyn HeldDevice>, FillError>;
}

/// A device that is held open.
#[async_trait]
pub trait HeldDevice: Send + Sync {
    /// Writes to the disk what the device has taken. An error means that
    /// some of it may be lost.
    async fn sync(&self) -> io::Result<()>;
}

/// The [`DeviceSync`] that opens the device's node read-only and syncs it.
/// It takes only a block device with the endpoint's numbers. It opens, syncs
/// and closes on threads of its own, never on the threads of the runtime, so
/// a call that never returns does not hold a shutdown.
#[derive(Debug, Default, Clone, Copy)]
pub struct ThreadSync {
    /// Set only by this crate's tests, which sync a plain file.
    #[cfg(test)]
    any_file: bool,
}

#[cfg(test)]
impl ThreadSync {
    /// The fill without the look at what it opened.
    pub(crate) fn of_any_file() -> Self {
        Self { any_file: true }
    }
}

#[async_trait]
impl DeviceSync for ThreadSync {
    async fn open(&self, endpoint: &Endpoint) -> Result<Arc<dyn HeldDevice>, FillError> {
        let (path, numbers) = (endpoint.path.clone(), (endpoint.major, endpoint.minor));
        #[cfg(test)]
        let look = !self.any_file;
        #[cfg(not(test))]
        let look = true;
        let open = move || {
            // The standard library opens with close-on-exec.
            let device = ThreadDevice::new(File::open(path)?);
            if look {
                // A device that is refused here is closed on its own thread.
                device.look(numbers)?;
            }
            Ok(device)
        };
        let device: Arc<dyn HeldDevice> = Arc::new(on_own_thread(open).await?);
        Ok(device)
    }
}

/// The open file of one device.
struct ThreadDevice(Option<Arc<File>>);

impl ThreadDevice {
    fn new(file: File) -> Self {
        Self(Some(Arc::new(file)))
    }

    /// Asks the open file itself what it is.
    fn look(&self, numbers: (u32, u32)) -> io::Result<()> {
        let Some(file) = &self.0 else { return Ok(()) };
        let seen = file.metadata()?;
        let found = (major(seen.rdev()), minor(seen.rdev()));
        is_the_device(seen.file_type().is_block_device(), found, numbers)
    }
}

#[async_trait]
impl HeldDevice for ThreadDevice {
    async fn sync(&self) -> io::Result<()> {
        let file = self.0.clone();
        on_own_thread(move || file.map_or(Ok(()), |file| file.sync_all())).await
    }
}

impl Drop for ThreadDevice {
    fn drop(&mut self) {
        drop_on_own_thread(self.0.take());
    }
}

/// `Ok` for a block device with the numbers that were asked for.
fn is_the_device(block: bool, found: (u64, u64), asked: (u32, u32)) -> io::Result<()> {
    if block && found == (u64::from(asked.0), u64::from(asked.1)) {
        return Ok(());
    }
    let (major, minor) = asked;
    let what = format!("what was opened is not the block device {major}:{minor}");
    Err(io::Error::other(what))
}

/// Runs `work` on a new thread and waits for its answer. A caller that stops
/// waiting leaves the thread to end by itself.
///
/// The answer is an error only when `work` gave one. A thread that the
/// system does not give ends the calling task by a panic, so that it is
/// never taken for a failed sync.
async fn on_own_thread<T: Send + 'static>(
    work: impl FnOnce() -> io::Result<T> + Send + 'static,
) -> io::Result<T> {
    let (answer, answered) = oneshot::channel();
    thread::spawn(move || answer.send(work()));
    answered
        .await
        .unwrap_or_else(|_| Err(io::Error::other("the thread ended with no answer")))
}

/// Drops `value` on a new thread. When the system gives no thread, the value
/// is never dropped: a descriptor that stays open holds up nobody.
fn drop_on_own_thread<T: Send + 'static>(value: T) {
    let value = ManuallyDrop::new(value);
    let thread = thread::Builder::new().name("device-close".to_owned());
    // A failed spawn drops the closure, which does not drop the value.
    drop(thread.spawn(move || drop(ManuallyDrop::into_inner(value))));
}

/// A job that has answered, or ended with no answer, is over.
pub(crate) fn runs_sync(job: &Job) -> bool {
    job.borrow().is_none() && job.has_changed().is_ok()
}

/// A rest's claim that the volume takes no new sync. It is counted in the
/// entry until the value is dropped, however the rest ends.
pub(crate) struct Shut<'a> {
    inner: &'a Inner,
    volume: Uuid,
}

impl<'a> Shut<'a> {
    /// A sync is taken before this or not at all: both take the lock of the
    /// entries.
    pub(crate) fn new(inner: &'a Inner, volume: Uuid) -> Self {
        if let Some(entry) = inner.entries().get_mut(&volume) {
            entry.resting += 1;
        }
        Self { inner, volume }
    }
}

impl Drop for Shut<'_> {
    fn drop(&mut self) {
        if let Some(entry) = self.inner.entries().get_mut(&self.volume) {
            entry.resting = entry.resting.saturating_sub(1);
        }
    }
}

/// The supervisor's hold of one device. Whoever drops the last handle to it
/// waits for no close.
pub(crate) struct Hold {
    device: Option<Arc<dyn HeldDevice>>,
    /// Taken by the sync that runs, so that no two run at once.
    turn: Mutex<()>,
}

impl Hold {
    pub(crate) fn new(device: Arc<dyn HeldDevice>) -> Self {
        let (device, turn) = (Some(device), Mutex::new(()));
        Self { device, turn }
    }

    async fn sync(&self) -> Option<io::Result<()>> {
        Some(self.device.as_ref()?.sync().await)
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        drop_on_own_thread(self.device.take());
    }
}

/// How a sync of a volume's device went.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Synced {
    /// The device wrote what it had taken.
    Done,
    /// No answer within the limit, or no program to answer. Nothing was
    /// written; the volume serves on and a later call may be `Done`. A call
    /// whose sync still waits to begin when its serve ends, by a stop or a
    /// forget, is not this but `Error::Task`, "the sync ended with no
    /// answer". It is [`Synced::Failed`] when a flush of that serve failed,
    /// also after the forget.
    NotInTime,
    /// The volume failed for this reason, and its record says so.
    Failed(FailReason),
    /// The device synced, and the program did not say that no flush had
    /// failed: it gave no health, a health of another serve, or one without
    /// that word. The writes are not known to be good, and a later call may
    /// be `Done`.
    NotKnown,
}

/// What [`Supervisor::sync_for_seal`] gives for a good sync and
/// [`Supervisor::seal`] takes: the serve and the write file that were synced.
/// Only this module makes one, and a seal uses it up.
#[derive(Debug)]
pub struct GoodSync {
    volume: Uuid,
    serve: ServeId,
    write: Uuid,
}

/// How [`Supervisor::sync_for_seal`] went.
#[derive(Debug)]
pub enum SealSync {
    /// The sync ended well, and then the program said that no flush had
    /// failed.
    Good(GoodSync),
    /// No value: the limit passed, no program answered, or the serve or its
    /// write file changed meanwhile. A later call may give one.
    NotInTime,
    /// No value: the program answered, and did not say for this serve that no
    /// flush had failed.
    NotKnown,
    /// The volume failed for this reason, and its record says so.
    Failed(FailReason),
}

/// How one sync of a device ended.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Ran {
    Done,
    /// The volume failed. `None` when that could not be written.
    Failed(Option<FailReason>),
}

/// A sync of a volume's device, and its answer.
pub(crate) type Job = watch::Receiver<Option<Ran>>;

/// Which serve of a volume a sync is of: the device ID and the owner tag of
/// its record.
pub(crate) type ServeId = (u32, u64);

/// What a sync call finds before it asks the device.
enum Ask {
    Answer(Synced),
    /// The device to ask, and the entry's `forgotten_failed`.
    Device(Arc<Hold>, ServeId, Arc<AtomicBool>),
}

impl Supervisor {
    /// Syncs the block device of a served volume, and waits for it at most
    /// `limit`.
    ///
    /// A call is [`Synced::Done`] only for a sync that began after it, and only
    /// when the program then said that no flush had failed; with no such word
    /// it is [`Synced::NotKnown`]. A call
    /// that comes while a sync of the volume runs waits for that one to end,
    /// and then for one more, which all calls that wait share. So at most one
    /// sync runs on a device and one more waits, and `limit` covers the whole
    /// wait. When the running one fails, the calls that wait are failed and
    /// the device is not asked again. A sync that waits also runs when no
    /// caller is left. None begins after a [`Supervisor::close`], and a call
    /// that waits for one then is [`Error::Closed`].
    ///
    /// A sync that fails moves the record to failed, with the reason of a
    /// failed flush, before any caller has its answer. Every later call then
    /// answers [`Synced::Failed`] and asks no device, also after a new
    /// [`Supervisor::open`]. When the record cannot be written, the call is
    /// an error and a later call writes it.
    ///
    /// A call that still waits when a volume that was told of a failed flush
    /// is forgotten answers [`Synced::Failed`], though no record is left.
    ///
    /// The sync runs on when the limit passes or the caller goes away, and
    /// an error that it gives later still fails the volume. After a
    /// [`Supervisor::close`] that error is not written: one ERROR line and
    /// one count say it.
    pub async fn sync_device(&self, volume: Uuid, limit: Duration) -> Result<Synced, Error> {
        // The reads and writes of the record have no limit of their own, so
        // the caller's wait does. The sync runs on with its lock and gate.
        let sync = Self::own(self.clone().sync_and_ask(volume, limit));
        let answered = within(after(limit), sync).await;
        answered.unwrap_or(Ok(Synced::NotInTime))
    }

    /// A sync, and after a good one the program's word: a program that could
    /// not mark a failed flush says it only there, so with no word the sync
    /// is not known to be good.
    async fn sync_and_ask(self, volume: Uuid, limit: Duration) -> Result<Synced, Error> {
        let inner = &self.inner;
        let deadline = after(limit);
        // Taken before the sync: a forget can take the entry while this waits.
        let entry = inner.entries().get(&volume).map(|entry| {
            let serve = (entry.device_id, entry.owner_tag);
            (serve, Arc::clone(&entry.forgotten_failed))
        });
        inner.at(Step::SyncServeTaken).await;
        // Held until the word of this call is noted.
        let mut asking = None;
        let synced = self.clone().sync_asking(volume, limit, &mut asking);
        let synced = synced.await?;
        // The answer is about the serve that the call came for, never about
        // one that took its place while the call waited.
        if let Some((serve, forgotten_failed)) = &entry {
            let entries = inner.entries();
            let now = entries
                .get(&volume)
                .map(|entry| (entry.device_id, entry.owner_tag));
            drop(entries);
            if now.is_some_and(|now| now != *serve) {
                return Ok(match forgotten_failed.load(SeqCst) {
                    true => Synced::Failed(FailReason::FlushFailed),
                    false => Synced::NotKnown,
                });
            }
        }
        if synced != Synced::Done {
            return Ok(synced);
        }
        // With no serve to ask there is no word.
        let Some((serve, forgotten_failed)) = entry else {
            return Ok(Synced::NotKnown);
        };
        let left = deadline.map_or(limit, |deadline| {
            deadline.saturating_duration_since(Instant::now())
        });
        let left = left.min(WORD_LIMIT).min(inner.config.control_limit);
        if left.is_zero() {
            return Ok(Synced::NotInTime);
        }
        // Only the word that none had failed makes the sync done.
        let word = inner.flush_word(volume, serve, left).await;
        let mut none_failed = word.unwrap_or(false);
        // The program can have marked one and gone while the device synced.
        match inner.marked(volume).await {
            Ok(true) => drop(inner.note_flush_failed(volume, serve)),
            Ok(false) => {}
            Err(error) => {
                tracing::error!(%volume, %error, "the sync is not known to be good");
                none_failed = false;
            }
        }
        // Noted: a rest that waited for it looks from here on.
        drop(asking);
        inner.at(Step::SyncLooked).await;
        // In this order: a forget sets the second before the first goes.
        let noted = inner.flush_failed(volume, serve);
        if forgotten_failed.load(SeqCst) {
            return Ok(Synced::Failed(FailReason::FlushFailed));
        }
        if !noted {
            // A serve can have taken the place of this one during the look.
            let entries = inner.entries();
            let replaced = entries
                .get(&volume)
                .is_some_and(|entry| (entry.device_id, entry.owner_tag) != serve);
            drop(entries);
            if replaced {
                return Ok(Synced::NotKnown);
            }
            let done = if none_failed {
                synced
            } else {
                Synced::NotKnown
            };
            return Ok(done);
        }
        let gate = inner.locks.gate(&volume);
        let Some(_held) = within(deadline, gate.lock()).await else {
            return Ok(Synced::NotInTime);
        };
        inner.fail(volume, serve).await.map(Synced::Failed)
    }

    pub(crate) async fn sync_now(self, volume: Uuid, limit: Duration) -> Result<Synced, Error> {
        self.sync_asking(volume, limit, &mut None).await
    }

    /// [`Supervisor::sync_now`] for a call that asks the program afterwards:
    /// a rest waits until it drops what `asking` then holds.
    async fn sync_asking(
        self,
        volume: Uuid,
        limit: Duration,
        asking: &mut Option<watch::Sender<()>>,
    ) -> Result<Synced, Error> {
        let inner = &self.inner;
        inner.usable()?;
        let deadline = after(limit);
        let gate = inner.locks.gate(&volume);
        let Some(held) = within(deadline, gate.lock()).await else {
            return Ok(Synced::NotInTime);
        };
        let asked = inner.ask(volume).await?;
        drop(held);
        let (hold, serve, forgotten_failed) = match asked {
            Ask::Answer(synced) => return Ok(synced),
            Ask::Device(hold, serve, forgotten_failed) => (hold, serve, forgotten_failed),
        };
        let synced = self.sync_held(volume, deadline, hold, serve, asking).await;
        // Whatever the wait found: the volume failed before it was forgotten.
        if forgotten_failed.load(SeqCst) {
            return Ok(Synced::Failed(FailReason::FlushFailed));
        }
        synced
    }

    /// The wait of a sync call for the device that it holds.
    async fn sync_held(
        &self,
        volume: Uuid,
        deadline: Option<Instant>,
        hold: Arc<Hold>,
        serve: ServeId,
        asking: &mut Option<watch::Sender<()>>,
    ) -> Result<Synced, Error> {
        let inner = &self.inner;
        let gate = inner.locks.gate(&volume);
        // A program that is gone answers no flush.
        let state = within(deadline, inner.state(volume)).await;
        if !matches!(state, Some(Ok(HostState::Running))) {
            return Ok(Synced::NotInTime);
        }
        inner.at(Step::SyncJoins).await;
        let Some((mut job, sender)) = Inner::join(inner, volume, hold, serve) else {
            // A close lets no sync in, and the call says so.
            inner.usable()?;
            return Ok(Synced::NotInTime);
        };
        *asking = Some(sender);
        let ran = match within(deadline, job.wait_for(Option::is_some)).await {
            None => return Ok(Synced::NotInTime),
            Some(Ok(ran)) => *ran,
            Some(Err(_)) => {
                // A close lets no flush begin.
                inner.usable()?;
                return Err(Error::Task("the sync ended with no answer".to_owned()));
            }
        };
        match ran {
            None => Ok(Synced::NotInTime),
            // A failure can have been told after the sync looked for one.
            Some(Ran::Done) if !inner.flush_failed(volume, serve) => Ok(Synced::Done),
            Some(Ran::Failed(Some(reason))) => Ok(Synced::Failed(reason)),
            // The record may not say it yet: write it, or say why not.
            Some(Ran::Done | Ran::Failed(None)) => {
                let Some(_held) = within(deadline, gate.lock()).await else {
                    return Ok(Synced::NotInTime);
                };
                inner.fail(volume, serve).await.map(Synced::Failed)
            }
        }
    }

    /// Syncs the device of a serving volume, as [`Supervisor::sync_device`]
    /// does, and then asks its program whether a flush failed. Only both
    /// ending well give the value that [`Supervisor::seal`] takes. A record
    /// that starts or stops is refused; a stopped one is sealed by the mark
    /// that its stop wrote.
    ///
    /// The value says nothing of a write after the sync: the caller must
    /// have stopped the writes to the device before this call, which nothing
    /// here checks.
    pub async fn sync_for_seal(&self, volume: Uuid, limit: Duration) -> Result<SealSync, Error> {
        // As in `sync_device`: the record's reads and writes have no limit.
        let sync = Self::own(self.clone().sync_for_seal_now(volume, limit));
        let answered = within(after(limit), sync).await;
        answered.unwrap_or(Ok(SealSync::NotInTime))
    }

    async fn sync_for_seal_now(self, volume: Uuid, limit: Duration) -> Result<SealSync, Error> {
        let inner = &self.inner;
        inner.usable()?;
        let deadline = after(limit);
        let remaining = || {
            deadline.map_or(limit, |deadline| {
                deadline.saturating_duration_since(Instant::now())
            })
        };
        let gate = inner.locks.gate(&volume);
        let Some(held) = within(deadline, gate.lock()).await else {
            return Ok(SealSync::NotInTime);
        };
        // The write file is named before the sync: a seal meanwhile makes
        // the value of another file.
        let (serve, write) = match inner.to_seal(volume).await? {
            Ok(found) => found,
            Err(reason) => return Ok(SealSync::Failed(reason)),
        };
        drop(held);
        // With no lock held: a sync that hangs must not hold up a stop.
        match self.clone().sync_now(volume, remaining()).await? {
            Synced::Done => {}
            Synced::NotInTime => return Ok(SealSync::NotInTime),
            // `sync_now` never answers this. The arm is here because the
            // type has it.
            Synced::NotKnown => return Ok(SealSync::NotKnown),
            Synced::Failed(reason) => return Ok(SealSync::Failed(reason)),
        }
        let Some(_held) = within(deadline, gate.lock()).await else {
            return Ok(SealSync::NotInTime);
        };
        match inner.to_seal(volume).await? {
            Ok(found) if found != (serve, write) => return Ok(SealSync::NotInTime),
            Ok(_) => {}
            Err(reason) => return Ok(SealSync::Failed(reason)),
        }
        let left = remaining().min(inner.config.control_limit);
        if left.is_zero() {
            return Ok(SealSync::NotInTime);
        }
        let word = inner.flush_word(volume, serve, left).await;
        // The mark may have come while the program was asked.
        if inner.marked(volume).await? {
            inner.hear(volume, serve);
        }
        if inner.flush_failed(volume, serve) {
            return inner.fail(volume, serve).await.map(SealSync::Failed);
        }
        match word {
            Ok(true) => Ok(SealSync::Good(GoodSync {
                volume,
                serve,
                write,
            })),
            Ok(false) => Ok(SealSync::NotKnown),
            Err(ControlError::TimedOut) => Ok(SealSync::NotInTime),
            Err(source) => Err(Error::Control { volume, source }),
        }
    }

    /// Seals the write file that `synced` is of: it becomes the last layer
    /// and `next` the write file, as [`RecordDir::seal`] does it. The record
    /// must still serve with the same device ID and owner tag and name that
    /// write file, and no failed flush may be noted. The value is used up
    /// also when the call fails.
    ///
    /// The program is not asked again: a failure that it would tell only
    /// after [`Supervisor::sync_for_seal`] is not seen here. And
    /// [`RecordDir::seal`] is open to any caller that holds the directory:
    /// only this verb asks for the value.
    ///
    /// A stop that was turned away at its first write of the record, with
    /// [`Error::StopNotDone`] and the record still serving, left the record
    /// and the program unchanged: a value from before it stays good. The
    /// supervisor's memory says stopping, so [`Supervisor::endpoint`]
    /// answers `None` until a serve gives the endpoint again. A stop again
    /// ends the volume. Once a stop has moved the record, every seal is
    /// refused.
    pub async fn seal(
        &self,
        synced: GoodSync,
        sealed: SealedLayer,
        next: NewWrite,
    ) -> Result<(), Error> {
        Self::own(self.clone().seal_now(synced, sealed, next)).await
    }

    async fn seal_now(
        self,
        synced: GoodSync,
        sealed: SealedLayer,
        next: NewWrite,
    ) -> Result<(), Error> {
        let inner = &self.inner;
        inner.usable()?;
        let GoodSync {
            volume,
            serve,
            write,
        } = synced;
        let gate = inner.locks.gate(&volume);
        let _held = gate.lock().await;
        let record = inner.read(volume).await?;
        let mut record = record.ok_or(Error::NoRecord { volume })?;
        // A failed flush that is not in the record yet goes there first.
        inner.settle(volume, &mut record).await?;
        let phase = record.phase;
        if phase != Phase::Serving || serve_of(&record) != serve {
            let why = Why::Ended;
            return Err(Error::Refused { volume, phase, why });
        }
        let writing = inner.writing().await?;
        // The record refuses a write file that is not its own.
        let change = move |dir: &RecordDir| dir.seal(&record.identity(), write, sealed, next);
        inner.change(&writing, volume, false, change).await
    }

    /// Fails a volume whose program says that a flush failed. When the call
    /// returns `Ok`, the record says failed; a record that had failed before
    /// keeps its reason. The failure is noted in memory before anything that
    /// can fail or wait, so an error of this call does not forget it. It is
    /// of the serve at the time of the call: one that replaced it gets
    /// nothing, and with none then, a later one is [`Error::NoRecord`].
    ///
    /// Crate-private: a caller outside could report after the last look of a
    /// rest, and the first one brings the rule for that.
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "no caller yet; it could report after a rest looked"
        )
    )]
    pub(crate) async fn fail_flush(&self, volume: Uuid) -> Result<(), Error> {
        Self::own(self.clone().fail_flush_now(volume)).await
    }

    async fn fail_flush_now(self, volume: Uuid) -> Result<(), Error> {
        let inner = &self.inner;
        // Noted first: no sync is done from here on, also while this call
        // waits for the volume or when the record cannot be read.
        let serve = inner
            .entries()
            .get(&volume)
            .map(|entry| (entry.device_id, entry.owner_tag));
        if serve.is_some_and(|serve| inner.note_flush_failed(volume, serve)) {
            metrics::unrecorded(volume, AFTER_CLOSE);
        }
        // On disk before the wait for the volume: a rest that holds it can
        // then not confirm its mark, and a supervisor that starts after this
        // one ended reads the failure.
        if let Some(serve) = serve
            && !inner.new_write().contains(&volume)
            && let Err(error) = Inner::mark_failure(inner, volume, serve).await
        {
            tracing::error!(%volume, %error, "no mark of a failed flush was left");
        }
        inner.usable()?;
        let gate = inner.locks.gate(&volume);
        let _held = gate.lock().await;
        let record = inner.read(volume).await?;
        let record = record.ok_or(Error::NoRecord { volume })?;
        // A new attach can have come while this call waited: it takes the
        // failure only with the same write file, which `fail` knows.
        let serve = match serve {
            Some(serve) => serve,
            // A serve that came after this call is not the reported one.
            None if inner.entries().contains_key(&volume) => {
                return Err(Error::NoRecord { volume });
            }
            None => serve_of(&record),
        };
        inner.fail(volume, serve).await.map(drop)
    }
}

/// The line for a failed flush that shows when a close has looked already.
pub(crate) const AFTER_CLOSE: &str = "a flush failed after the close had looked for failures \
                           to write; the volume's record may not say it";

fn serve_of(record: &Record) -> ServeId {
    (record.device_id, record.owner_tag)
}

impl Inner {
    /// The serve and the write file of a serving record, or the reason of a
    /// failed one. The caller holds the volume's lock.
    async fn to_seal(&self, volume: Uuid) -> Result<Result<(ServeId, Uuid), FailReason>, Error> {
        let record = self.read(volume).await?;
        let mut record = record.ok_or(Error::NoRecord { volume })?;
        self.settle(volume, &mut record).await?;
        let why = match record.phase {
            Phase::Failed(reason) => return Ok(Err(reason)),
            Phase::Serving => return Ok(Ok((serve_of(&record), record.write.id))),
            Phase::Starting => Why::NotLive,
            Phase::Stopping => Why::Ended,
        };
        let phase = record.phase;
        Err(Error::Refused { volume, phase, why })
    }

    /// What a sync call has to do, from the record and the entry. The caller
    /// holds the volume's lock.
    async fn ask(&self, volume: Uuid) -> Result<Ask, Error> {
        let record = self.read(volume).await?;
        let record = record.ok_or(Error::NoRecord { volume })?;
        if let Phase::Failed(reason) = record.phase {
            return Ok(Ask::Answer(Synced::Failed(reason)));
        }
        let serve = serve_of(&record);
        if self.marked(volume).await? {
            self.note_flush_failed(volume, serve);
        }
        if self.flush_failed(volume, serve) {
            let reason = self.fail(volume, serve).await?;
            return Ok(Ask::Answer(Synced::Failed(reason)));
        }
        let held = self.entries().get(&volume).and_then(|entry| {
            let forgotten_failed = Arc::clone(&entry.forgotten_failed);
            Some((entry.held.clone()?, forgotten_failed))
        });
        Ok(match held {
            Some((hold, forgotten_failed)) => Ask::Device(hold, serve, forgotten_failed),
            None => Ask::Answer(Synced::NotInTime),
        })
    }

    /// The sync of the volume that has not begun yet, or a new one, which
    /// begins when the one that runs has ended. `None` when the supervisor no
    /// longer holds `hold` for the volume, and when a rest takes no new sync.
    fn join(
        inner: &Arc<Self>,
        volume: Uuid,
        hold: Arc<Hold>,
        serve: ServeId,
    ) -> Option<(Job, watch::Sender<()>)> {
        let mut entries = inner.entries();
        let entry = entries.get_mut(&volume)?;
        // Under the lock: a close sees every sync that began before it.
        if inner.closing() {
            return None;
        }
        if !entry
            .held
            .as_ref()
            .is_some_and(|held| Arc::ptr_eq(held, &hold))
        {
            return None;
        }
        if let Some(job) = entry.job.as_ref().filter(|job| runs_sync(job)) {
            return Some((job.clone(), inner.asks(volume, serve)));
        }
        if entry.resting > 0 {
            return None;
        }
        let (answer, job) = watch::channel(None);
        entry.job = Some(job.clone());
        let mut syncing = inner.syncing();
        syncing.retain(|(_, _, job)| runs_sync(job));
        syncing.push((volume, serve, job.clone()));
        drop(syncing);
        let asking = inner.asks(volume, serve);
        let inner = Arc::clone(inner);
        tokio::spawn(async move {
            let turn = hold.turn.lock().await;
            let begins = inner.begin_sync(volume, &hold);
            let ran = match begins || inner.flush_failed(volume, serve) {
                true => inner.run_sync(volume, &hold, serve).await,
                false => None,
            };
            drop(turn);
            drop(hold);
            answer.send_replace(ran);
        });
        Some((job, asking))
    }

    /// Lists a sync call that joins. Under the lock of the entries, so that
    /// a rest that has seen its sync end has it in the list.
    fn asks(&self, volume: Uuid, serve: ServeId) -> watch::Sender<()> {
        let (sender, receiver) = watch::channel(());
        let mut asking = self.asking();
        asking.retain(|(_, _, call)| call.has_changed().is_ok());
        asking.push((volume, serve, receiver));
        sender
    }

    pub(crate) fn asking(
        &self,
    ) -> std::sync::MutexGuard<'_, Vec<(Uuid, ServeId, watch::Receiver<()>)>> {
        self.asking.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Waits until no sync can still lose a flush of `serve` unseen: each
    /// that runs has ended, or has noted its failure, and no call of one
    /// still waits for the program's word. A sync that fails
    /// waits for the volume's lock to write it, so a caller that holds the
    /// lock is woken by the note. The guard of `hold`, the volume's open
    /// device, keeps the next sync from beginning; with a failure noted there
    /// is none. `changes` is [`Supervisor::changes`]. The caller holds a
    /// [`Shut`], so no sync is taken that the list below misses.
    pub(crate) async fn quiet_syncs<'a>(
        &self,
        volume: Uuid,
        serve: ServeId,
        hold: Option<&'a Hold>,
        mut changes: watch::Receiver<u64>,
    ) -> Option<MutexGuard<'a, ()>> {
        // Every sync of the write file, of this serve and of earlier ones. A
        // stop can let go of `hold` while a sync of this serve still runs.
        let running: Vec<Job> = {
            let entries = self.entries();
            let entry = entries.get(&volume);
            let counts = |of: ServeId| entry.is_some_and(|entry| entry.takes_failure_of(of));
            let syncing = self.syncing();
            let found = syncing
                .iter()
                .filter(|(v, of, _)| *v == volume && counts(*of));
            found.map(|(_, _, job)| job.clone()).collect()
        };
        let quiet = async {
            for mut job in running {
                while runs_sync(&job) && job.changed().await.is_ok() {}
            }
            // Read only now: with each sync ended, no more call joins one.
            let asking: Vec<_> = {
                let entries = self.entries();
                let entry = entries.get(&volume);
                let counts = |of: ServeId| entry.is_some_and(|entry| entry.takes_failure_of(of));
                let asking = self.asking();
                let found = asking
                    .iter()
                    .filter(|(v, of, _)| *v == volume && counts(*of));
                found.map(|(_, _, call)| call.clone()).collect()
            };
            for mut call in asking {
                while call.changed().await.is_ok() {}
            }
            match hold {
                Some(hold) => Some(hold.turn.lock().await),
                None => None,
            }
        };
        let failed = async {
            while !self.flush_failed(volume, serve) {
                if changes.changed().await.is_err() {
                    break;
                }
            }
        };
        tokio::select! {
            biased;
            () = failed => None,
            turn = quiet => turn,
        }
    }

    /// Whether the volume still holds `hold`. Its sync begins then, and a
    /// later call gets a new one.
    fn begin_sync(&self, volume: Uuid, hold: &Arc<Hold>) -> bool {
        let mut entries = self.entries();
        // A closed supervisor starts no flush. A close shuts its gate before
        // it takes this lock for its last look, so none starts after that.
        if self.usable().is_err() {
            return false;
        }
        let entry = entries.get_mut(&volume).filter(|entry| {
            let held = entry.held.as_ref();
            held.is_some_and(|held| Arc::ptr_eq(held, hold))
        });
        let Some(entry) = entry else { return false };
        entry.job = None;
        true
    }

    /// One sync of a device, and the record of its failure. After a failed
    /// flush the device is not asked.
    async fn run_sync(&self, volume: Uuid, hold: &Hold, serve: ServeId) -> Option<Ran> {
        self.at(Step::SyncAsked).await;
        if !self.flush_failed(volume, serve) {
            let synced = hold.sync().await?;
            // A failure that was told while the sync ran counts too.
            if synced.is_ok() && !self.flush_failed(volume, serve) {
                return Some(Ran::Done);
            }
            if self.note_flush_failed(volume, serve) {
                metrics::unrecorded(volume, AFTER_CLOSE);
            }
            self.at(Step::SyncFailed).await;
        }
        let gate = self.locks.gate(&volume);
        let _held = gate.lock().await;
        Some(Ran::Failed(self.fail(volume, serve).await.ok()))
    }

    /// Leaves the mark of a failed flush of `serve` in the volume's
    /// directory, when the record there is of the same write file. It takes
    /// no volume's lock.
    async fn mark_failure(inner: &Arc<Self>, volume: Uuid, serve: ServeId) -> Result<(), Error> {
        let _writing = inner.writing_failure().await?;
        let until = after(inner.config.control_limit);
        loop {
            let (of, directory) = (Arc::clone(inner), inner.config.directory_of(volume));
            let marked = blocking(move || {
                RecordDir::open(&directory)?.mark_flush_failed(|record| {
                    of.same_write_file(volume, serve, serve_of(record)) == Some(true)
                })
            });
            match marked.await? {
                Ok(()) => return Ok(()),
                Err(RecordError::Busy) if until.is_none_or(|until| Instant::now() < until) => {}
                Err(source) => return Err(Error::Record { volume, source }),
            }
        }
    }

    /// Whether `of`, the serve that a record names, has the write file of
    /// `serve`. `Some(false)` when that is not known, `None` when no serve
    /// has that write file after `serve`. Ask only after the record was read:
    /// a new serve of the write file is in the record before its entry moves.
    pub(crate) fn same_write_file(
        &self,
        volume: Uuid,
        serve: ServeId,
        of: ServeId,
    ) -> Option<bool> {
        let entries = self.entries();
        let entry = entries.get(&volume);
        match entry.filter(|entry| entry.takes_failure_of(serve)) {
            Some(entry) => Some(
                entry.takes_failure_of(of) || (of.0 == entry.device_id && entry.next == Some(of.1)),
            ),
            None => (of == serve).then_some(true),
        }
    }

    /// Notes a failed flush in memory. `true` when a close has looked for
    /// such failures already, so that it did not see this one.
    pub(crate) fn note_flush_failed(&self, volume: Uuid, serve: ServeId) -> bool {
        let mut news = false;
        if let Some(entry) = self.entries().get_mut(&volume)
            && entry.takes_failure_of(serve)
        {
            news = !std::mem::replace(&mut entry.flush_failed, true);
        }
        // Its state reads as failed from here on.
        if news {
            self.changed();
        }
        self.close_looked.load(SeqCst)
    }

    /// Notes that the record of this serve says that it failed.
    pub(crate) fn note_recorded(&self, volume: Uuid, serve: ServeId) {
        if let Some(entry) = self.entries().get_mut(&volume) {
            entry.failure_recorded |= (entry.device_id, entry.owner_tag) == serve;
        }
    }

    /// Whether a flush of this serve of the volume failed.
    pub(crate) fn flush_failed(&self, volume: Uuid, serve: ServeId) -> bool {
        self.entries()
            .get(&volume)
            .is_some_and(|entry| entry.flush_failed && entry.takes_failure_of(serve))
    }

    /// Writes a failed flush into the record of this serve of the volume, and
    /// answers the reason that the record has then. A volume with no record
    /// of this serve gets nothing written. The caller holds the volume's lock.
    pub(crate) async fn fail(&self, volume: Uuid, serve: ServeId) -> Result<FailReason, Error> {
        // A failure of an earlier serve of the write file is written as one
        // of the serve that has it now.
        let serve = self
            .entries()
            .get(&volume)
            .filter(|entry| entry.takes_failure_of(serve))
            .map_or(serve, |entry| (entry.device_id, entry.owner_tag));
        self.note_flush_failed(volume, serve);
        let failed = FailReason::FlushFailed;
        let record = self.read(volume).await?;
        let Some(record) = record.filter(|record| serve_of(record) == serve) else {
            metrics::unrecorded(
                volume,
                "a flush failed, and no record of that serve of the volume is left to say it",
            );
            return Ok(failed);
        };
        // The record of a deleted volume takes no change, and needs none.
        if record.deleted {
            self.note_recorded(volume, serve);
            return Ok(failed);
        }
        if let Phase::Failed(reason) = record.phase {
            self.note_recorded(volume, serve);
            self.note(volume, serve, VolumeState::Failed(reason));
            return Ok(reason);
        }
        let writing = self.writing_failure().await?;
        let fail = move |dir: &RecordDir| dir.set_phase(&record.identity(), Phase::Failed(failed));
        let written = self.change(&writing, volume, false, fail).await;
        // The volume has failed, whether or not that could be written.
        self.note(volume, serve, VolumeState::Failed(failed));
        // Before the gate is given up, so that a close that takes it sees it.
        if written.is_ok() {
            self.note_recorded(volume, serve);
        }
        written.map(|()| failed)
    }
}

#[cfg(test)]
pub(crate) mod tests;
