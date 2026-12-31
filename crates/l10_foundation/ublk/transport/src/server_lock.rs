//! The lock that a server holds for as long as its process lives, so that the
//! old server is gone before a recovery.
//!
//! There is one lock for each write file. It is `flock` on a lock file next to
//! it, whose name is derived from the canonical path of the write file, so two
//! spellings of one write file give one lock. The lock belongs to the open
//! file, so the kernel releases it when the last copy of the descriptor is
//! closed, which at the latest is when the process has ended. Read, not run
//! for a server of this crate: no server exists yet.

use std::fs::{File, OpenOptions};
use std::io;
use std::mem::ManuallyDrop;
use std::os::fd::AsRawFd;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::thread;
use std::time::Duration;

use tokio::sync::watch;
use tokio::time::{Instant, timeout_at};

use crate::ServeFailure;
use crate::claim::{ClaimFile, SERVES, let_go, lock_byte, unlock_byte};
use crate::claim_place::ClaimPlace;

/// The pause between two tries, as between two tries to start a recovery.
const PAUSE: Duration = Duration::from_millis(20);

/// The lock file of the write file at the canonical path `write_file`.
pub(crate) fn lock_path(write_file: &Path) -> PathBuf {
    let mut name = write_file.as_os_str().to_owned();
    name.push(".server-lock");
    name.into()
}

/// Why the lock was not taken.
#[derive(Debug, thiserror::Error)]
pub enum ServerLockError {
    #[error("failed to resolve the write file {}", path.display())]
    WriteFile {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("failed to open the lock file {}", path.display())]
    Open {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("the lock file {} is still held after {waited:?}", path.display())]
    Held { path: PathBuf, waited: Duration },
    #[error("failed to lock the lock file {}", path.display())]
    Flock {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("failed to read the status of the lock file {}", path.display())]
    Stat {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    /// The byte of the lock file that says that no queue failure was told was
    /// not locked. No lock is given: another process could not tell this
    /// server from one that told a failure.
    #[error("failed to mark the lock file {} as serving", path.display())]
    Mark {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    /// `claim_dir` is missing, not a folder (`ENOTDIR`), or not one of the
    /// effective user that no other can write (`EPERM`). Nothing was made.
    #[error("the claim folder {} is refused", path.display())]
    ClaimDir {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    /// The claim file, where the deletes of the volume are noted, was not
    /// opened, or has no room.
    #[error("failed to open the claim file {}", path.display())]
    ClaimFile {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    /// An earlier server of this boot had its claim file at `path`, which is not
    /// the one of this call: another `claim_dir`, or another path of the write
    /// file. A call that ends the device still holds that file, or a delete is
    /// noted in it, or it is not there. No lock is given: two calls could each
    /// get a claim. Take the lock with the earlier folder and path.
    #[error("the claim file of the volume is {}, and it is not known to be unused", path.display())]
    ClaimElsewhere { path: PathBuf },
    /// The lock file says that the claim file of the volume was made at `path` in
    /// this boot, and it is not there. A call that has a command out can still
    /// hold the file that was removed. No lock is given and no file is made,
    /// until the machine has restarted.
    #[error("the claim file {} was removed since the machine started", path.display())]
    ClaimMissing { path: PathBuf },
    /// The place of the claim file was not read from the lock file or not
    /// written to it. A full disk is one reason.
    #[error("failed to record the claim file in the lock file {}", path.display())]
    Record {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("the lock file {} was replaced or removed after it was opened", path.display())]
    Replaced { path: PathBuf },
}

/// What [`UVMUblkDev::failures`](crate::UVMUblkDev::failures) gives.
pub(crate) type Failures = watch::Receiver<Option<ServeFailure>>;

/// The held lock of one write file. There is no `Drop`, no unlock and no close:
/// [`ServerLock::take`] leaks it, and it stays held until the process ends. A
/// server that let go of the lock while one of its threads still wrote the
/// write file would let a second server in.
#[derive(Debug)]
pub struct ServerLock {
    /// The held lock file. None only for a test that stands for more
    /// processes than it may hold open files.
    file: Option<File>,
    /// The deletes that other processes sent. There with `file`.
    claim: Option<ClaimFile>,
    write_file: PathBuf,
    /// [`MARKED`], and below it the commands that were counted before they
    /// were sent and whose end is not known yet. One value, so that a check
    /// and a count are one step.
    ends: AtomicUsize,
    /// The failures of the queues of each handle on this lock.
    failures: Mutex<Vec<Failures>>,
    /// A call answered with a queue failure that no channel holds.
    failure_answered: AtomicBool,
    /// A flush or a write was answered with an error. Nothing clears it.
    flush_failed: AtomicBool,
    /// The hook of the first failed flush and its limit, until it starts.
    hook: Mutex<Option<(Duration, FlushHook)>>,
    hook_run: watch::Sender<HookRun>,
}

/// The thread of a hook, which waits to be told of the failed flush.
#[derive(Debug)]
struct FlushHook(mpsc::SyncSender<watch::Sender<HookRun>>);

impl FlushHook {
    /// The thread is made here and not at the failure, when the node may have
    /// none left: a failed flush would then have no mark.
    fn on(
        thread: thread::Builder,
        hook: Box<dyn Fn() -> io::Result<()> + Send + Sync + 'static>,
    ) -> io::Result<Self> {
        let (tell, told) = mpsc::sync_channel::<watch::Sender<HookRun>>(1);
        thread.spawn(move || {
            // A hook that was replaced is never told.
            let Ok(run) = told.recv() else { return };
            let end = catch_unwind(AssertUnwindSafe(hook));
            // The end before its log: a subscriber can block.
            run.send_replace(match end {
                Ok(Ok(())) => HookRun::Done,
                _ => HookRun::Failed,
            });
            match end {
                Ok(Ok(())) => {}
                Ok(Err(error)) => tracing::error!(%error, "the flush hook failed"),
                Err(_) => tracing::error!("the flush hook panicked"),
            }
        })?;
        Ok(Self(tell))
    }
}

/// What [`ServerLock::wait_flush_hook`] saw of the flush hook.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FlushHookEnd {
    /// No hook was started: none was set before the failure, or no flush has
    /// failed. With [`ServerLock::is_flush_failed`] true it means that no mark
    /// is known.
    NotStarted,
    /// The hook returned `Ok`.
    Done,
    /// The hook returned an error or panicked.
    Failed,
    /// The hook had not ended when the limit of the caller passed.
    StillRunning,
}

/// Where the flush hook is.
#[derive(Debug, Clone, Copy)]
enum HookRun {
    NotStarted,
    Done,
    Failed,
    /// The hook runs. It is late at this instant; `None` is one too far off
    /// for the clock.
    Until(Option<Instant>),
}

/// The hook of a lock, armed and not started yet.
pub(crate) struct ArmedHook {
    hook: FlushHook,
    run: watch::Sender<HookRun>,
}

impl ArmedHook {
    /// Tells the thread of the hook to run it. A panic ends it like a return.
    pub(crate) fn start(self) {
        let Self { hook, run } = self;
        // The thread waits until it is told, so it is there.
        if hook.0.send(run.clone()).is_err() {
            run.send_replace(HookRun::Failed);
            tracing::error!("the thread of the flush hook is gone");
        }
    }
}

/// Set when an end is not known for a device that used the lock. Nothing
/// clears it: the lock lives until the process ends, and so does this.
const MARKED: usize = 1 << (usize::BITS - 1);
/// Why a lock takes no first command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Refusal {
    /// An end on it is not known, for good.
    Marked,
    /// A command of a call that still runs is counted on it.
    Busy,
    /// A queue failure was told on it, for good.
    FailureTold,
}

impl Refusal {
    fn of(ends: usize) -> Self {
        if ends & MARKED == 0 {
            Self::Busy
        } else {
            Self::Marked
        }
    }
}

/// The end of one command, counted on its lock. [`Self::known`] takes it off.
/// One that is dropped, by a call that is dropped or panics, marks the lock.
#[derive(Debug)]
#[must_use]
pub(crate) struct PendingEnd(&'static ServerLock);

impl PendingEnd {
    /// The command has ended, well or refused, or was not sent.
    pub(crate) fn known(self) {
        // No drop: that would mark the lock.
        let end = ManuallyDrop::new(self);
        end.0.ends.fetch_sub(1, Ordering::SeqCst);
    }
}

impl Drop for PendingEnd {
    fn drop(&mut self) {
        // The mark first: the count never reads 0 in between.
        self.0.mark_end_not_known();
        self.0.ends.fetch_sub(1, Ordering::SeqCst);
    }
}

impl ServerLock {
    /// Takes the lock of the write file at `write_file`, which must be there.
    ///
    /// The lock file is the canonical path of the write file with
    /// `.server-lock` after it, and is made if it is not there.
    ///
    /// It never waits in the kernel. While another holds the lock it tries
    /// again until `limit`, then fails with [`ServerLockError::Held`]. There is
    /// no default limit. The pauses need the timer of a tokio runtime.
    ///
    /// A measure for choosing it: the slowest lock take was 21.57 ms after
    /// `SIGKILL`, over 500 kills in each of three cases, in one guest VM, not a
    /// real node. A hung disk and a loaded node were not measured. Passing the
    /// limit is no proof that the old process is gone, and nothing may be
    /// started or deleted then.
    ///
    /// `claim_dir` is a folder in memory, on a node one under `/run`, where the
    /// claim file of the volume is made: a stop and a delete note there what
    /// they do, and must not need free space on a disk that can be full. It must
    /// be there, belong to the effective user and be writable by no other. It is
    /// never made here, and that it is in memory is not checked. Every call for
    /// the volume names the same folder. The room for the notes is made here.
    ///
    /// The place of the claim file is recorded in the lock file. That is one
    /// line, written only when the last one names another place or was written
    /// in another boot, and nothing writes the lock file after this call. So the
    /// first take after a restart of the machine needs a little free space, and
    /// one that follows with the same folder needs none. In one boot another
    /// folder is taken only when the claim file in the earlier one is there,
    /// free and with no note of a delete, else it is
    /// [`ServerLockError::ClaimElsewhere`].
    ///
    /// The lock file is never removed or renamed. A symbolic link at its place
    /// is refused, and so is a path that names another file after the lock than
    /// the one that was opened.
    ///
    /// It also locks one byte of the lock file, which is let go at the first
    /// queue failure that is told, so that [`end_device`](crate::end_device) in
    /// another process sends nothing then.
    ///
    /// A child made by `exec` does not get the descriptor. A child made by
    /// `fork` without `exec` keeps the lock until it ends.
    pub async fn take(
        write_file: impl AsRef<Path>,
        claim_dir: &Path,
        limit: Duration,
    ) -> Result<&'static Self, ServerLockError> {
        let given = write_file.as_ref();
        let write_file =
            std::fs::canonicalize(given).map_err(|source| ServerLockError::WriteFile {
                path: given.to_path_buf(),
                source,
            })?;
        let place = ClaimPlace::of(&write_file, claim_dir).map_err(|source| {
            let path = claim_dir.to_path_buf();
            ServerLockError::ClaimDir { path, source }
        })?;
        let path = lock_path(&write_file);
        let file = open_lock_file(&path).map_err(|source| ServerLockError::Open {
            path: path.clone(),
            source,
        })?;
        lock_opened(file, &path, write_file, &place, limit).await
    }

    pub(crate) fn mark_end_not_known(&self) {
        self.ends.fetch_or(MARKED, Ordering::SeqCst);
    }

    /// Sets what the hook is to do at the first flush of a device on this
    /// lock that fails, as to write a mark that a later server reads. It is
    /// called once, on a plain thread of its own. The error of the flush, and
    /// of each write and flush after it, is committed when the hook has
    /// returned or panicked, or when `limit` has passed since it started, and
    /// it is committed whatever the hook did: an error that it returns is
    /// logged and shows as [`FlushHookEnd::Failed`] to
    /// [`Self::wait_flush_hook`]. A hook that is late runs on.
    ///
    /// Past `limit` the error is answered while the mark may still be missing.
    /// When the process is killed in that moment, the failure is not known
    /// afterwards.
    ///
    /// Set it before the device is started: one set after a flush failed is
    /// never called. A second call before that replaces the first hook.
    ///
    /// # Errors
    ///
    /// The thread of the hook cannot be made. Nothing was set, and the caller
    /// starts no device.
    pub fn set_flush_failed_hook(
        &self,
        limit: Duration,
        hook: Box<dyn Fn() -> io::Result<()> + Send + Sync + 'static>,
    ) -> io::Result<()> {
        let thread = thread::Builder::new().name("ublk-flush-hook".to_owned());
        self.set_flush_failed_hook_on(thread, limit, hook)
    }

    fn set_flush_failed_hook_on(
        &self,
        thread: thread::Builder,
        limit: Duration,
        hook: Box<dyn Fn() -> io::Result<()> + Send + Sync + 'static>,
    ) -> io::Result<()> {
        let hook = FlushHook::on(thread, hook)?;
        *self.hook.lock().unwrap_or_else(PoisonError::into_inner) = Some((limit, hook));
        Ok(())
    }

    /// Waits up to `limit` for a flush hook that has started to end, also
    /// past the hook's own limit. It changes nothing, so it can be asked
    /// again. A hook that could not write its mark returns the error, and is
    /// [`FlushHookEnd::Failed`].
    ///
    /// Once [`Self::is_flush_failed`] is true, the hook of the failure is
    /// seen here: `NotStarted` then means that no mark is known. The runtime
    /// must have a timer.
    pub async fn wait_flush_hook(&self, limit: Duration) -> FlushHookEnd {
        let mut run = self.hook_run.subscribe();
        let ended = run.wait_for(|run| !matches!(run, HookRun::Until(_)));
        match tokio::time::timeout(limit, ended).await {
            Ok(Ok(run)) => match *run {
                HookRun::NotStarted => FlushHookEnd::NotStarted,
                HookRun::Done => FlushHookEnd::Done,
                HookRun::Failed => FlushHookEnd::Failed,
                HookRun::Until(_) => FlushHookEnd::StillRunning,
            },
            // The sender is a field of `self`, so only the limit is an error.
            _ => FlushHookEnd::StillRunning,
        }
    }

    /// Records a failed flush or a lost write. The first one on this lock gives the
    /// hook, whose limit starts now: from here [`Self::flush_hook_over`] waits, so
    /// the caller starts it.
    pub(crate) fn arm_flush_hook(&self) -> Option<ArmedHook> {
        let mut hook = self.hook.lock().unwrap_or_else(PoisonError::into_inner);
        // Only read and written under the guard of `hook`.
        if self.flush_failed.load(Ordering::SeqCst) {
            return None;
        }
        let armed = hook.take();
        if let Some((limit, _)) = &armed {
            self.hook_run
                .send_replace(HookRun::Until(Instant::now().checked_add(*limit)));
        }
        // Last: who sees the flag finds the hook started, or there is none.
        self.flush_failed.store(true, Ordering::SeqCst);
        let (_, hook) = armed?;
        Some(ArmedHook {
            hook,
            run: self.hook_run.clone(),
        })
    }

    /// Returns when no hook runs, or the one that runs is late.
    pub(crate) async fn flush_hook_over(&self) {
        let mut run = self.hook_run.subscribe();
        loop {
            let now = *run.borrow_and_update();
            // The sender is a field of `self`, so `changed` has no error.
            match now {
                HookRun::NotStarted | HookRun::Done | HookRun::Failed => return,
                HookRun::Until(None) => drop(run.changed().await),
                HookRun::Until(Some(late)) => {
                    if timeout_at(late, run.changed()).await.is_err() {
                        tracing::error!("the flush hook did not end in time");
                        return;
                    }
                }
            }
        }
    }

    /// Counts a command that is about to be sent, whatever the lock holds:
    /// for a command that ends a device.
    pub(crate) fn pending_end(&'static self) -> PendingEnd {
        self.ends.fetch_add(1, Ordering::SeqCst);
        PendingEnd(self)
    }

    /// [`Self::pending_end`] only on a lock that holds no mark and no count
    /// and was told no queue failure. The check of the first two and the count
    /// are one step; a failure that is told after it is seen before the send.
    pub(crate) fn first_end(&'static self) -> Result<PendingEnd, Refusal> {
        if let Some(refusal) = self.serve_refusal() {
            return Err(refusal);
        }
        self.ends
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |ends| {
                (ends == 0).then_some(ends + 1)
            })
            .map(|_| PendingEnd(self))
            .map_err(Refusal::of)
    }

    /// The queues of a handle on this lock tell their first failure here.
    pub(crate) fn watch_failures(&self, failures: Failures) {
        self.queue_failures().push(failures);
    }

    pub(crate) fn note_answered_failure(&self) {
        let untold = self.tell_other_processes();
        self.failure_answered.store(true, Ordering::SeqCst);
        Self::log_untold(untold);
    }

    /// Before a queue failure is told in this process: lets go of the byte that
    /// says that none was. When that fails, the failure is still told here and
    /// the lock is marked, but another process can take the server for one
    /// that serves. The error is for [`Self::log_untold`], once the failure is
    /// recorded here.
    #[must_use]
    pub(crate) fn tell_other_processes(&self) -> Option<io::Error> {
        let error = unlock_byte(self.file.as_ref()?, SERVES).err()?;
        self.mark_end_not_known();
        Some(error)
    }

    pub(crate) fn log_untold(error: Option<io::Error>) {
        if let Some(error) = error {
            tracing::error!(%error, "a queue failure is not told to other processes");
        }
    }

    /// True from the first queue failure that was told on this lock.
    pub(crate) fn failure_told(&self) -> bool {
        self.failure_answered.load(Ordering::SeqCst)
            || self
                .queue_failures()
                .iter()
                .any(|failures| failures.borrow().is_some())
    }

    fn queue_failures(&self) -> MutexGuard<'_, Vec<Failures>> {
        self.failures.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The file whose `flock` is the claim of the volume.
    pub(crate) fn claim_file(&self) -> Option<&File> {
        self.claim.as_ref().map(ClaimFile::file)
    }

    /// The number `dev_id` was added: the device there is another one than the
    /// one that a delete was noted for.
    pub(crate) fn forget_delete(&self, dev_id: u32) {
        if let Some(claim) = &self.claim
            && let Err(error) = claim.forget(dev_id)
        {
            // A note that stays holds the volume: no delete is sent on it.
            tracing::error!(dev_id, %error, "the note of an older delete stays");
        }
    }

    pub(crate) fn refusal(&self) -> Option<Refusal> {
        let ends = self.ends.load(Ordering::SeqCst);
        (ends != 0).then(|| Refusal::of(ends))
    }

    /// Why no device is added, recovered or served on this lock now. After a
    /// told failure the failed device can still hold writes to the write
    /// file, so only another process serves it again.
    pub(crate) fn serve_refusal(&self) -> Option<Refusal> {
        match self.refusal() {
            Some(Refusal::Marked) => Some(Refusal::Marked),
            _ if self.failure_told() => Some(Refusal::FailureTold),
            refusal => refusal,
        }
    }

    /// Whether an end is not known: a mark, or a command still counted.
    #[cfg(test)]
    pub(crate) fn end_not_known(&self) -> bool {
        self.refusal().is_some()
    }

    /// Whether an end on this lock is not known, for good: a queue worker
    /// that did not end or was not set up in time, a command whose end is lost
    /// or did not come, or a call that was dropped or panicked with a command
    /// counted. A command that is only in flight is not such an end: a target
    /// can read this at each flush that it answers, also while `STOP_DEV`
    /// makes the kernel flush.
    pub fn is_end_not_known(&self) -> bool {
        self.ends.load(Ordering::SeqCst) & MARKED != 0
    }

    /// Whether a flush of a device that is served on this lock was answered
    /// with an error: the target failed it, the target panicked in it or
    /// before it, or it gave a result below zero that it does not support; or
    /// a call of the target for a flush was dropped before it ended. It is set
    /// before the error is committed to the kernel, also for a flush that
    /// arrives while the device stops. Nothing clears it. The device of the
    /// failed flush then refuses each write and flush. It does not wait, so it
    /// can be read at any time.
    ///
    /// `false` is no proof that every flush succeeded. It does not cover:
    ///
    /// - a flush that got no answer because the process died while the target
    ///   still ran it, or before the request was fetched;
    /// - a flush whose answer of success could not be committed;
    /// - an error that the driver gives by itself, with no answer of a server;
    /// - a flush of an earlier server process: the flag lives in this one;
    /// - a read-only target, which holds no lock.
    ///
    /// [`Self::is_end_not_known`] and
    /// [`UVMUblkDev::failures`](crate::UVMUblkDev::failures) tell of the lost
    /// ends and of the failed queues.
    pub fn is_flush_failed(&self) -> bool {
        self.flush_failed.load(Ordering::SeqCst)
    }

    /// The canonical path of the write file of this lock: the path to open.
    pub fn write_file(&self) -> &Path {
        &self.write_file
    }
}

fn open_lock_file(path: &Path) -> io::Result<File> {
    OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(path)
}

/// An exclusive `flock` that does not wait.
pub(crate) fn try_lock(file: &File) -> io::Result<()> {
    // SAFETY: `flock` takes a descriptor, which `file` keeps open, and flags.
    // It reads and writes no memory of this process.
    let res = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    if res == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

/// The part of [`ServerLock::take`] after the open.
async fn lock_opened(
    file: File,
    path: &Path,
    write_file: PathBuf,
    place: &ClaimPlace,
    timeout: Duration,
) -> Result<&'static ServerLock, ServerLockError> {
    let start = Instant::now();
    let deadline = start.checked_add(timeout);
    let expired = || deadline.is_some_and(|end| Instant::now() >= end);
    // The first try is made whatever the limit, a further one only within it.
    while let Err(source) = try_lock(&file) {
        if !matches!(source.raw_os_error(), Some(libc::EINTR | libc::EWOULDBLOCK)) {
            return Err(ServerLockError::Flock {
                path: path.to_path_buf(),
                source,
            });
        }
        if source.raw_os_error() == Some(libc::EWOULDBLOCK) && !expired() {
            let pause = deadline.map_or(PAUSE, |end| {
                PAUSE.min(end.saturating_duration_since(Instant::now()))
            });
            tokio::time::sleep(pause).await;
        }
        if expired() {
            return Err(ServerLockError::Held {
                path: path.to_path_buf(),
                waited: start.elapsed(),
            });
        }
    }
    match locked(&file, path, place) {
        Ok(claim) => Ok(leaked(Some((file, claim)), write_file)),
        Err(error) => {
            let_go(&file, &[SERVES]);
            Err(error)
        }
    }
}

/// The part of [`ServerLock::take`] with the lock held.
fn locked(file: &File, path: &Path, place: &ClaimPlace) -> Result<ClaimFile, ServerLockError> {
    check_same_file(file, path)?;
    lock_byte(file, SERVES).map_err(|source| ServerLockError::Mark {
        path: path.to_path_buf(),
        source,
    })?;
    let failed = |source| ServerLockError::Record {
        path: path.to_path_buf(),
        source,
    };
    let claim_failed = |source| ServerLockError::ClaimFile {
        path: place.path().to_path_buf(),
        source,
    };
    // An earlier claim is held until the new place is written: an end call that
    // takes it later reads the new place.
    let _earlier_claim = match ClaimPlace::recorded_in(file).map_err(failed)? {
        Some(earlier) if earlier.is_same(place) => {
            let claim = ClaimFile::open_there(place.path()).map_err(|source| {
                let path = place.path().to_path_buf();
                match source.kind() {
                    io::ErrorKind::NotFound => ServerLockError::ClaimMissing { path },
                    _ => ServerLockError::ClaimFile { path, source },
                }
            })?;
            claim.reserve().map_err(claim_failed)?;
            return Ok(claim);
        }
        None => None,
        Some(earlier) => {
            let path = earlier.path().to_path_buf();
            match earlier.take_unused() {
                Ok(Some(claim)) => Some(claim),
                Ok(None) => return Err(ServerLockError::ClaimElsewhere { path }),
                Err(source) => return Err(ServerLockError::ClaimFile { path, source }),
            }
        }
    };
    let claim = ClaimFile::open(place.path()).map_err(claim_failed)?;
    claim.reserve().map_err(claim_failed)?;
    // The record comes last. After a crash in between, the next take finds no
    // record of a file that is not there.
    place.record_in(file).map_err(failed)?;
    Ok(claim)
}

fn leaked(files: Option<(File, ClaimFile)>, write_file: PathBuf) -> &'static ServerLock {
    let (file, claim) = files.unzip();
    Box::leak(Box::new(ServerLock {
        file,
        claim,
        write_file,
        ends: AtomicUsize::new(0),
        failures: Mutex::new(Vec::new()),
        failure_answered: AtomicBool::new(false),
        flush_failed: AtomicBool::new(false),
        hook: Mutex::new(None),
        hook_run: watch::Sender::new(HookRun::NotStarted),
    }))
}

/// Refuses a lock on a file that the path no longer names: the next server
/// would lock another file and get in.
pub(crate) fn check_same_file(file: &File, path: &Path) -> Result<(), ServerLockError> {
    let stat = |source| ServerLockError::Stat {
        path: path.to_path_buf(),
        source,
    };
    let replaced = || ServerLockError::Replaced {
        path: path.to_path_buf(),
    };
    let held = file.metadata().map_err(stat)?;
    let named = match std::fs::symlink_metadata(path) {
        Ok(named) => named,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Err(replaced()),
        Err(error) => return Err(stat(error)),
    };
    if (held.dev(), held.ino()) == (named.dev(), named.ino()) {
        Ok(())
    } else {
        Err(replaced())
    }
}

/// The lock of a write file that no one holds, for a test with no runtime.
#[cfg(test)]
pub(crate) fn taken(write_file: &Path) -> &'static ServerLock {
    let take = std::pin::pin!(ServerLock::take(
        write_file,
        write_file.parent().unwrap(),
        Duration::ZERO
    ));
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    match std::future::Future::poll(take, &mut context) {
        std::task::Poll::Ready(lock) => lock.unwrap(),
        std::task::Poll::Pending => panic!("a free lock is taken at once"),
    }
}

#[cfg(test)]
mod added_tests;
