//! The lock of a drive, and the place on this host that outlives the drive.
//!
//! [`FileDrive::lock`] makes, where it is absent, a directory for the drive
//! in the directory [`KEPT_DIRECTORY_NAME`] under the root, and the file
//! [`LOCK_FILE_NAME`] in it. The lock is a lock on that file. The place is
//! not in the drive's directory: it is there before the drive is made and
//! after it is retired or discarded, and nothing here removes it. The
//! caller can keep files of its own in it, under other names.
//!
//! [`FileDrive::lock`] waits for the lock with no limit.
//! [`FileDrive::lock_until`] is the same call with a time at which it gives
//! up, for a caller whose own work has a limit.

use std::fs::{self, File, TryLockError};
use std::io;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::{Duration, Instant};

use super::{FileDrive, io_error, sync_directory};
use crate::DriveError;

/// The name, in the root, of the directory that holds the kept directory
/// of each drive. No drive can have this name.
pub const KEPT_DIRECTORY_NAME: &str = ".kept";

/// The name of a drive's lock file in the drive's kept directory.
pub const LOCK_FILE_NAME: &str = "lock";

/// How many times [`FileDrive::lock`] takes the lock before it gives up.
pub(super) const LOCK_ATTEMPTS: usize = 3;

/// The longest that [`FileDrive::lock_until`] sleeps between two requests
/// for a lock that another holds.
const LOCK_RETRY_INTERVAL: Duration = Duration::from_millis(10);

/// The lock of one drive, held until it is dropped.
///
/// While it is held, every other [`FileDrive::lock`] of the same drive
/// waits, in this process and in every other on the host, and every
/// [`FileDrive::lock_until`] waits until its deadline.
///
/// It is a lock in the directory it was taken in. When the root or the
/// kept directory is put aside or replaced after that, it is no lock of
/// what is at the kept path then, and [`FileDrive::create`],
/// [`FileDrive::raise_save_counter`], [`FileDrive::retire`],
/// [`FileDrive::discard`], [`FileDrive::take_point`],
/// [`FileDrive::put_point_back`], [`FileDrive::drop_point`],
/// [`FileDrive::points`] and [`FileDrive::pending_put_back`] fail before
/// their first step on the host:
/// with [`DriveError::Missing`] when the root is absent, with
/// [`DriveError::Unsafe`] when a symbolic link is on the way to the kept
/// path or what is on the way is not a directory, and else as they do
/// for the lock of another drive.
#[derive(Debug)]
pub struct DriveLock {
    kept: File,
    kept_path: PathBuf,
    _locked: File,
}

impl DriveLock {
    /// The drive's kept directory, open. It is `<root>/.kept/<directory>`.
    /// The names [`LOCK_FILE_NAME`] and
    /// [`DISCARDED_DIRECTORY_NAME`](super::DISCARDED_DIRECTORY_NAME) in it
    /// are the backend's; every other name is the caller's.
    pub fn kept(&self) -> &File {
        &self.kept
    }

    /// The path of the drive's kept directory.
    pub fn kept_path(&self) -> &Path {
        &self.kept_path
    }
}

impl FileDrive {
    /// Takes the drive's lock, and waits for it while another holds it.
    ///
    /// It makes the drive's kept directory and the lock file (0700, 0600)
    /// where they are absent, durably, and never the root or the drive's
    /// directory. So it passes for a drive that was never made and for a
    /// retired one. A lock of a drive that has its place changes nothing on
    /// the host.
    ///
    /// [`FileDrive::create`], [`FileDrive::raise_save_counter`],
    /// [`FileDrive::retire`], [`FileDrive::discard`] and the calls on
    /// points, [`FileDrive::take_point`], [`FileDrive::put_point_back`],
    /// [`FileDrive::drop_point`], [`FileDrive::points`] and
    /// [`FileDrive::pending_put_back`], take the held lock and take none of
    /// their own. They take it as `&mut`: while one of
    /// them runs, nothing else has the lock, so two threads cannot run two
    /// of them under one lock at the same time.
    /// A caller that holds it over a look and a call (is the drive retired,
    /// what is its counter) gets one step.
    ///
    /// A thread that holds the lock of a drive and takes it again waits for
    /// itself, for ever.
    ///
    /// The lock that it gives is on the file that was at the path of the
    /// lock when the wait was over. Nothing here renames the kept
    /// directory or removes the lock file, but the host can: the call
    /// then holds a file that the next call does not find, and the next
    /// call would make a new one and hold that. So with the lock held it
    /// looks at the two paths again, and when one leads elsewhere it lets
    /// the lock go and starts again, `LOCK_ATTEMPTS` times in all. A
    /// name that changes after the call is back is not seen.
    ///
    /// Fails with [`DriveError::Missing`] when the root is absent, and with
    /// [`DriveError::Unsafe`] when a symbolic link is on the way to the
    /// lock file, a directory on the way is not one, or the lock file is
    /// not a regular file with one name. Fails with
    /// [`DriveError::LockMoved`] when the lock was not at its path after
    /// each of the attempts.
    pub fn lock(&self) -> Result<DriveLock, DriveError> {
        in_attempts(|| self.lock_once(None))
    }

    /// Takes the drive's lock as [`FileDrive::lock`] does, and gives up
    /// when another still holds it at `deadline`.
    ///
    /// It asks for the lock without a wait and, while another holds it,
    /// again after a short sleep, the last time at the deadline or after
    /// it. So it asks once also when the deadline is past at the call, and
    /// it does not give up before the deadline. It has no place in a
    /// queue: between two of its requests another caller can take a lock
    /// that was let go.
    ///
    /// The deadline bounds the wait for the lock and nothing else. The
    /// steps before the wait, which make the place of the lock and sync
    /// it, and the look after it take the time that the host takes. When
    /// the lock was not at its path, each new attempt has the same
    /// deadline.
    ///
    /// What it makes, what the lock is, and each failure of
    /// [`FileDrive::lock`] are the same here. It fails also with
    /// [`DriveError::Io`] of the kind `TimedOut` when another held the lock
    /// at the deadline. It holds no lock then, and the place of the lock
    /// stays as [`FileDrive::lock`] leaves it. A thread that holds the
    /// lock of a drive and asks for it again gets this answer.
    pub fn lock_until(&self, deadline: Instant) -> Result<DriveLock, DriveError> {
        in_attempts(|| self.lock_once(Some(deadline)))
    }

    /// One attempt of `lock`, or of `lock_until` with its deadline.
    /// `None`: the lock was taken and let go, because it was not at its
    /// path.
    fn lock_once(&self, deadline: Option<Instant>) -> Result<Option<DriveLock>, DriveError> {
        let all = self.open_or_make_directory(&self.root.join(KEPT_DIRECTORY_NAME))?;
        let kept_path = self.kept_path()?;
        let kept = self.open_or_make_directory(&kept_path)?;
        let lock_path = kept_path.join(LOCK_FILE_NAME);
        let locked = self
            .open_empty_file(&kept, &lock_path, true)?
            .ok_or(DriveError::Missing)?;
        // Each time, not only when a name was made: a call that made one
        // and failed before its sync has no later call that knows of it.
        sync_directory(&kept).map_err(DriveError::Io)?;
        sync_directory(&all).map_err(DriveError::Io)?;
        self.sync_root()?;
        #[cfg(test)]
        {
            if let Some(step) = BEFORE_LOCK_WAITS.take() {
                step();
            }
        }
        match deadline {
            None => locked.lock().map_err(DriveError::Io)?,
            Some(deadline) => lock_before(&locked, deadline)?,
        }
        // The wait can have been long. The drop lets the lock go.
        if !is_at(&kept, &kept_path)? || !is_at(&locked, &lock_path)? {
            return Ok(None);
        }
        Ok(Some(DriveLock {
            kept,
            kept_path,
            _locked: locked,
        }))
    }

    /// Refuses a lock that is not this drive's: one of a drive with another
    /// root or another directory name, and one whose kept directory is not
    /// the directory at the drive's kept path now. The path of a lock only
    /// says where it was taken: after the root or the kept directory was
    /// put aside or replaced, the lock holds nothing at that path.
    pub(super) fn require_lock(&self, lock: &DriveLock) -> Result<(), DriveError> {
        if lock.kept_path != self.kept_path()? {
            return Err(DriveError::Io(io::Error::new(
                io::ErrorKind::InvalidInput,
                "the lock is the lock of another drive",
            )));
        }
        let is_in_its_place = match self.is_at(&lock.kept, &lock.kept_path) {
            // The root has no kept directory for the drive. With no root
            // the answer is `Missing`, as that of every call is.
            Err(DriveError::Missing) => {
                std::fs::symlink_metadata(&self.root).map_err(super::io_error)?;
                false
            }
            found => found?,
        };
        if !is_in_its_place {
            return Err(DriveError::Io(io::Error::new(
                io::ErrorKind::InvalidInput,
                "the lock was taken in a directory that is not at its path now",
            )));
        }
        Ok(())
    }

    fn kept_path(&self) -> Result<PathBuf, DriveError> {
        Ok(self
            .root
            .join(KEPT_DIRECTORY_NAME)
            .join(self.directory_name()?))
    }
}

/// Runs `attempt` until it gives a value, [`LOCK_ATTEMPTS`] times at most.
pub(super) fn in_attempts<T>(
    mut attempt: impl FnMut() -> Result<Option<T>, DriveError>,
) -> Result<T, DriveError> {
    for _ in 0..LOCK_ATTEMPTS {
        if let Some(taken) = attempt()? {
            return Ok(taken);
        }
    }
    Err(DriveError::LockMoved)
}

/// Takes the lock on `file`, or fails with an error of the kind `TimedOut`
/// when another holds it at `deadline`. The last request comes at the
/// deadline or after it: the clock is read before each request, so time
/// that passes after a request does not count as that request's time.
pub(super) fn lock_before(file: &File, deadline: Instant) -> Result<(), DriveError> {
    loop {
        let last = clock() >= deadline;
        match file.try_lock() {
            Ok(()) => return Ok(()),
            Err(TryLockError::WouldBlock) => {
                #[cfg(test)]
                {
                    if let Some(step) = AFTER_A_REFUSED_REQUEST.take() {
                        step();
                    }
                }
            }
            Err(TryLockError::Error(error)) => return Err(DriveError::Io(error)),
        }
        if last {
            return Err(DriveError::Io(io::Error::new(
                io::ErrorKind::TimedOut,
                "another held the drive's lock at the deadline",
            )));
        }
        let left = deadline.saturating_duration_since(clock());
        thread::sleep(left.min(LOCK_RETRY_INTERVAL));
    }
}

/// The time that `lock_before` reads its deadline against: the time of
/// this host, or in a test build the time that the test set on this thread.
fn clock() -> Instant {
    #[cfg(test)]
    {
        if let Some(time) = TIME_OF_TEST.get() {
            return time;
        }
    }
    Instant::now()
}

#[cfg(test)]
thread_local! {
    /// Set by a test: what the next attempt of `lock` on this thread runs,
    /// once, after it has opened the kept directory and the lock file and
    /// before it asks for the lock. A test says there that the two are
    /// open. What the host changes after that, the attempt finds by its
    /// look after the wait and in no other way.
    pub(super) static BEFORE_LOCK_WAITS: std::cell::Cell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::Cell::new(None) };

    /// Set by a test: what the next request of `lock_before` on this thread
    /// that finds the lock held runs, once, when it has that answer. A test
    /// holds the call up there.
    pub(super) static AFTER_A_REFUSED_REQUEST: std::cell::Cell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::Cell::new(None) };

    /// Set by a test: the time that `lock_before` on this thread reads, in
    /// the place of the time of the host.
    pub(super) static TIME_OF_TEST: std::cell::Cell<Option<Instant>> =
        const { std::cell::Cell::new(None) };
}

/// Whether `path` leads to `held` now: to the same device and inode.
fn is_at(held: &File, path: &Path) -> Result<bool, DriveError> {
    let held = held.metadata().map_err(DriveError::Io)?;
    match fs::symlink_metadata(path) {
        Ok(at_path) => Ok((at_path.dev(), at_path.ino()) == (held.dev(), held.ino())),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(io_error(error)),
    }
}

/// What a caller cannot do with one held lock, as doc tests: they compile
/// as a caller of the crate does. In each `compile_fail` example two
/// threads share the lock for one of the four calls that change a drive.
/// The example after it gives the lock to one call at a time, and it
/// compiles and runs.
#[cfg(doctest)]
mod one_call_at_a_time_under_a_lock {
    /// ```compile_fail,E0308
    /// use pplx_space_byte_size::DiskSize;
    /// use pplx_space_drive_backend::file::FileDrive;
    ///
    /// let root = tempfile::tempdir().unwrap();
    /// let drive = FileDrive::new(root.path(), "drive-a", false).unwrap();
    /// let size = DiskSize::b(4096).unwrap();
    /// let lock = drive.lock().unwrap();
    /// std::thread::scope(|scope| {
    ///     scope.spawn(|| drive.create(&lock, size));
    ///     scope.spawn(|| drive.create(&lock, size));
    /// });
    /// ```
    ///
    /// ```
    /// use pplx_space_byte_size::DiskSize;
    /// use pplx_space_drive_backend::file::FileDrive;
    ///
    /// let root = tempfile::tempdir().unwrap();
    /// let drive = FileDrive::new(root.path(), "drive-a", false).unwrap();
    /// let size = DiskSize::b(4096).unwrap();
    /// let mut lock = drive.lock().unwrap();
    /// drive.create(&mut lock, size).unwrap();
    /// drive.create(&mut lock, size).unwrap();
    /// ```
    fn two_threads_cannot_create_under_one_lock() {}

    /// ```compile_fail,E0308
    /// use pplx_space_byte_size::DiskSize;
    /// use pplx_space_drive_backend::file::FileDrive;
    ///
    /// let root = tempfile::tempdir().unwrap();
    /// let drive = FileDrive::new(root.path(), "drive-a", false).unwrap();
    /// let mut lock = drive.lock().unwrap();
    /// drive.create(&mut lock, DiskSize::b(4096).unwrap()).unwrap();
    /// std::thread::scope(|scope| {
    ///     scope.spawn(|| drive.raise_save_counter(&lock));
    ///     scope.spawn(|| drive.raise_save_counter(&lock));
    /// });
    /// ```
    ///
    /// ```
    /// use pplx_space_byte_size::DiskSize;
    /// use pplx_space_drive_backend::file::FileDrive;
    ///
    /// let root = tempfile::tempdir().unwrap();
    /// let drive = FileDrive::new(root.path(), "drive-a", false).unwrap();
    /// let mut lock = drive.lock().unwrap();
    /// drive.create(&mut lock, DiskSize::b(4096).unwrap()).unwrap();
    /// assert_eq!(drive.raise_save_counter(&mut lock).unwrap(), 1);
    /// assert_eq!(drive.raise_save_counter(&mut lock).unwrap(), 2);
    /// ```
    fn two_threads_cannot_raise_the_save_counter_under_one_lock() {}

    /// ```compile_fail,E0308
    /// use pplx_space_drive_backend::file::FileDrive;
    ///
    /// let root = tempfile::tempdir().unwrap();
    /// let first = FileDrive::new(root.path(), "drive-a", false).unwrap();
    /// let second = FileDrive::new(root.path(), "drive-a", false).unwrap();
    /// let lock = first.lock().unwrap();
    /// std::thread::scope(|scope| {
    ///     scope.spawn(|| first.retire(&lock, &[]));
    ///     scope.spawn(|| second.retire(&lock, &[]));
    /// });
    /// ```
    ///
    /// ```
    /// use pplx_space_drive_backend::file::FileDrive;
    ///
    /// let root = tempfile::tempdir().unwrap();
    /// let first = FileDrive::new(root.path(), "drive-a", false).unwrap();
    /// let second = FileDrive::new(root.path(), "drive-a", false).unwrap();
    /// let mut lock = first.lock().unwrap();
    /// first.retire(&mut lock, &[]).unwrap();
    /// second.retire(&mut lock, &[]).unwrap();
    /// ```
    fn two_threads_cannot_retire_under_one_lock() {}

    /// ```compile_fail,E0308
    /// use pplx_space_drive_backend::file::FileDrive;
    ///
    /// let root = tempfile::tempdir().unwrap();
    /// let first = FileDrive::new(root.path(), "drive-a", false).unwrap();
    /// let second = FileDrive::new(root.path(), "drive-a", false).unwrap();
    /// let lock = first.lock().unwrap();
    /// std::thread::scope(|scope| {
    ///     scope.spawn(|| first.discard(&lock, &[]));
    ///     scope.spawn(|| second.discard(&lock, &[]));
    /// });
    /// ```
    ///
    /// ```
    /// use pplx_space_drive_backend::file::FileDrive;
    ///
    /// let root = tempfile::tempdir().unwrap();
    /// let first = FileDrive::new(root.path(), "drive-a", false).unwrap();
    /// let second = FileDrive::new(root.path(), "drive-a", false).unwrap();
    /// let mut lock = first.lock().unwrap();
    /// first.discard(&mut lock, &[]).unwrap();
    /// second.discard(&mut lock, &[]).unwrap();
    /// ```
    fn two_threads_cannot_discard_under_one_lock() {}
}
