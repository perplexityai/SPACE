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
use std::sync::Arc;
use std::sync::atomic::Ordering::SeqCst;
use std::thread;
use std::time::Duration;

use async_trait::async_trait;
use nix::sys::stat::{major, minor};
use pplx_space_disk_record::{FailReason, Phase, Record, RecordDir};
use tokio::sync::{Mutex, oneshot, watch};
use uuid::Uuid;

use crate::supervisor::{Inner, Step, Supervisor, VolumeState};
use crate::{Endpoint, Error, FillError, HostState, after, metrics, within};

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
    /// written; the volume serves on and a later call may be `Done`. A sync
    /// that waits for its flush to begin when its serve ends is not this but
    /// `Error::Task`.
    NotInTime,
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
    Device(Arc<Hold>, ServeId),
}

impl Supervisor {
    /// Syncs the block device of a served volume, and waits for it at most
    /// `limit`.
    ///
    /// A call is [`Synced::Done`] only for a sync that began after it. A call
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
    /// The sync runs on when the limit passes or the caller goes away, and
    /// an error that it gives later still fails the volume. After a
    /// [`Supervisor::close`] that error is not written: one ERROR line and
    /// one count say it.
    pub async fn sync_device(&self, volume: Uuid, limit: Duration) -> Result<Synced, Error> {
        // The reads and writes of the record have no limit of their own, so
        // the caller's wait does. The sync runs on with its lock and gate.
        let sync = Self::own(self.clone().sync_now(volume, limit));
        let answered = within(after(limit), sync).await;
        answered.unwrap_or(Ok(Synced::NotInTime))
    }

    async fn sync_now(self, volume: Uuid, limit: Duration) -> Result<Synced, Error> {
        let inner = &self.inner;
        inner.usable()?;
        let deadline = after(limit);
        let gate = inner.locks.gate(&volume);
        let Some(held) = within(deadline, gate.lock()).await else {
            return Ok(Synced::NotInTime);
        };
        let asked = inner.ask(volume).await?;
        drop(held);
        let (hold, serve) = match asked {
            Ask::Answer(synced) => return Ok(synced),
            Ask::Device(hold, serve) => (hold, serve),
        };
        // A program that is gone answers no flush.
        let state = within(deadline, inner.state(volume)).await;
        if !matches!(state, Some(Ok(HostState::Running))) {
            return Ok(Synced::NotInTime);
        }
        let Some(mut job) = Inner::join(inner, volume, hold, serve) else {
            return Ok(Synced::NotInTime);
        };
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

    /// Fails a volume whose program says that a flush failed. When the call
    /// returns `Ok`, the record says failed; a record that had failed before
    /// keeps its reason. The failure is noted in memory before anything that
    /// can fail or wait, so an error of this call does not forget it. It is
    /// of the serve at the time of the call: one that replaced it gets
    /// nothing, and with none then, a later one is [`Error::NoRecord`].
    pub async fn fail_flush(&self, volume: Uuid) -> Result<(), Error> {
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
        inner.usable()?;
        let gate = inner.locks.gate(&volume);
        let _held = gate.lock().await;
        let record = inner.read(volume).await?;
        let record = record.ok_or(Error::NoRecord { volume })?;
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
const AFTER_CLOSE: &str = "a flush failed after the close had looked for failures \
                           to write; the volume's record may not say it";

fn serve_of(record: &Record) -> ServeId {
    (record.device_id, record.owner_tag)
}

impl Inner {
    /// What a sync call has to do, from the record and the entry. The caller
    /// holds the volume's lock.
    async fn ask(&self, volume: Uuid) -> Result<Ask, Error> {
        let record = self.read(volume).await?;
        let record = record.ok_or(Error::NoRecord { volume })?;
        if let Phase::Failed(reason) = record.phase {
            return Ok(Ask::Answer(Synced::Failed(reason)));
        }
        let serve = serve_of(&record);
        if self.flush_failed(volume, serve) {
            let reason = self.fail(volume, serve).await?;
            return Ok(Ask::Answer(Synced::Failed(reason)));
        }
        let hold = self
            .entries()
            .get(&volume)
            .and_then(|entry| entry.held.clone());
        Ok(match hold {
            Some(hold) => Ask::Device(hold, serve),
            None => Ask::Answer(Synced::NotInTime),
        })
    }

    /// The sync of the volume that has not begun yet, or a new one, which
    /// begins when the one that runs has ended. `None` when the supervisor no
    /// longer holds `hold` for the volume.
    fn join(inner: &Arc<Self>, volume: Uuid, hold: Arc<Hold>, serve: ServeId) -> Option<Job> {
        let mut entries = inner.entries();
        let entry = entries.get_mut(&volume)?;
        if !entry
            .held
            .as_ref()
            .is_some_and(|held| Arc::ptr_eq(held, &hold))
        {
            return None;
        }
        // A job that has answered, or ended with no answer, is over.
        let runs = |job: &&Job| job.borrow().is_none() && job.has_changed().is_ok();
        if let Some(job) = entry.job.as_ref().filter(runs) {
            return Some(job.clone());
        }
        let (answer, job) = watch::channel(None);
        entry.job = Some(job.clone());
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
        Some(job)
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

    /// Notes a failed flush in memory. `true` when a close has looked for
    /// such failures already, so that it did not see this one.
    fn note_flush_failed(&self, volume: Uuid, serve: ServeId) -> bool {
        let mut news = false;
        if let Some(entry) = self.entries().get_mut(&volume)
            && (entry.device_id, entry.owner_tag) == serve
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
    fn note_recorded(&self, volume: Uuid, serve: ServeId) {
        if let Some(entry) = self.entries().get_mut(&volume) {
            entry.failure_recorded |= (entry.device_id, entry.owner_tag) == serve;
        }
    }

    /// Whether a flush of this serve of the volume failed.
    pub(crate) fn flush_failed(&self, volume: Uuid, serve: ServeId) -> bool {
        self.entries()
            .get(&volume)
            .is_some_and(|entry| entry.flush_failed && (entry.device_id, entry.owner_tag) == serve)
    }

    /// Writes a failed flush into the record of this serve of the volume, and
    /// answers the reason that the record has then. A volume with no record
    /// of this serve gets nothing written. The caller holds the volume's lock.
    pub(crate) async fn fail(&self, volume: Uuid, serve: ServeId) -> Result<FailReason, Error> {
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
        if let Phase::Failed(reason) = record.phase {
            self.note_recorded(volume, serve);
            self.note(volume, serve, VolumeState::Failed(reason));
            return Ok(reason);
        }
        let writing = self.writing().await?;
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
mod tests;
