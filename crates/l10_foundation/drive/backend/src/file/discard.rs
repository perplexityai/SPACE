//! Taking away a drive that was never attached, with its name left free.
//!
//! [`FileDrive::retire`] uses the drive's name up, because a snapshot can
//! hold what a guest saw of the drive. [`FileDrive::discard`] is for a
//! drive that no guest ever ran on: nothing holds a part of it, so its name
//! can be used again. The caller tells the backend that a guest ran on the
//! drive with a name of its own in the drive's directory,
//! [`ATTACHED_ONCE_FILE_NAME`], which it makes, with the drive's lock held,
//! before the first guest runs.
//!
//! The drive goes in one step: its directory is moved into the drive's kept
//! directory, under [`DISCARDED_DIRECTORY_NAME`]. What is there is no
//! drive, and is removed after the move, or by the next `discard` or
//! `retire`. Until then `create` refuses the name.
//!
//! A `create` that found its directory moved by the host uses the same
//! stop: it leaves an empty directory at that name, see
//! [`FileDrive::create`]. A `discard` or a `retire` removes it in the same
//! way.

use std::fs::{self, File};
use std::io;

use nix::errno::Errno;
use nix::fcntl::{OFlag, openat, renameat};
use nix::sys::stat::{Mode, mkdirat};
use nix::unistd::{UnlinkatFlags, unlinkat};

use super::counter::{SAVE_COUNTER_FILE_NAME, SAVE_COUNTER_TEMPORARY_NAME};
use super::point::POINT_TEMPORARY_NAME;
use super::{
    DISK_FILE_NAME, DriveLock, FileDrive, is_one_name, open_error, remove_name, sync_directory,
};
use crate::DriveError;

/// The name that the caller makes in a drive's directory before the first
/// guest runs on the drive. While it is there, [`FileDrive::discard`]
/// refuses the drive.
pub const ATTACHED_ONCE_FILE_NAME: &str = "attached-once";

/// The name, in a drive's kept directory, of the drive's directory after
/// [`FileDrive::discard`] moved it there and before it is removed, and of
/// the empty directory that a [`FileDrive::create`] leaves when it found
/// its directory moved by the host.
pub const DISCARDED_DIRECTORY_NAME: &str = "discarded";

impl FileDrive {
    /// Takes away a drive that was never attached: its file, its save
    /// counter, the `others` and its directory. It writes no record, so
    /// the name is free and a later `create` makes a new drive under it,
    /// with a save counter of zero. The drive's kept directory stays, see
    /// [`FileDrive::lock`].
    ///
    /// The drive goes in one step, the move of its directory to
    /// [`DISCARDED_DIRECTORY_NAME`] in the kept directory. Before that
    /// step every call finds the drive as it was. After it every call
    /// finds no drive, also when this call fails later or a crash cuts it
    /// short. The next `discard` or `retire` then removes what the move
    /// left, and `create` is refused until one did. The empty directory
    /// that a `create` left at that name, see [`FileDrive::create`], goes
    /// as what a `discard` left does: before the checks of the drive, so
    /// also in a `discard` that one of them then refuses. Each syncs the
    /// root before it removes anything of it, so that the move is durable
    /// first. It returns once the move and the removal are durable. A
    /// `discard` of a drive that is not there passes and changes nothing,
    /// and so does a second one while no `create` ran between the two:
    /// after a `create` the name holds a new drive, and a `discard` takes
    /// that one.
    ///
    /// `lock` is the drive's lock, held by the caller: see
    /// [`FileDrive::lock`]. `others` are the names that the caller keeps
    /// in the drive's directory, as for [`FileDrive::retire`]. A `discard`
    /// that finishes another gets the names the other got.
    ///
    /// It takes the drive, so no call on this handle comes after it. A
    /// handle that `prepare` pinned keeps the file open until `discard`
    /// returns.
    ///
    /// Fails, with the drive as it was:
    ///
    /// - with [`DriveError::Io`] of the kind `ResourceBusy` when
    ///   [`ATTACHED_ONCE_FILE_NAME`] is in the drive's directory, whatever
    ///   is at that name and also when it is one of the `others`;
    /// - with [`DriveError::Missing`] when the root is absent or the drive
    ///   is retired: `retire` finishes a retired drive;
    /// - with [`DriveError::Unsafe`] when a symbolic link is on the way to
    ///   the directory, when the directory is not one, when a directory is
    ///   at a name in it, or when one of the `others` is not one name;
    /// - with [`DriveError::Io`] when `lock` is not this drive's or the
    ///   directory holds a name that is not the drive's and not one of the
    ///   `others`. A point is such a name.
    pub fn discard(self, lock: &mut DriveLock, others: &[&str]) -> Result<(), DriveError> {
        if !others.iter().copied().all(is_one_name) {
            return Err(DriveError::Unsafe);
        }
        self.require_lock(lock)?;
        // A `discard` before this one can have moved the directory and
        // stopped before its sync of the root. Until the root is synced a
        // crash can bring the drive's name back, so nothing of what was
        // moved is removed before it.
        self.sync_root()?;
        // What a `discard` before this one moved and did not remove.
        remove_discarded(lock, others)?;
        self.refuse_retired()?;
        match self.open_directory() {
            // Never made, or a `discard` before this one took it. That one
            // can have stopped before its sync of the root, and no later
            // call knows of it.
            Err(DriveError::Missing) => return self.sync_root(),
            directory => drop(directory?),
        }
        self.refuse_attached_once()?;
        self.refuse_unknown_names(others)?;
        self.refuse_a_directory_in_it()?;
        let root = File::open(&self.root).map_err(open_error)?;
        renameat(
            &root,
            self.directory_name()?,
            lock.kept(),
            DISCARDED_DIRECTORY_NAME,
        )
        .map_err(|errno| DriveError::Io(errno.into()))?;
        sync_directory(&root).map_err(DriveError::Io)?;
        sync_directory(lock.kept()).map_err(DriveError::Io)?;
        remove_discarded(lock, others)
    }

    /// Refuses a drive that has the caller's mark that a guest ran on it.
    fn refuse_attached_once(&self) -> Result<(), DriveError> {
        match fs::symlink_metadata(self.directory.join(ATTACHED_ONCE_FILE_NAME)) {
            Ok(_) => Err(DriveError::Io(io::Error::new(
                io::ErrorKind::ResourceBusy,
                "the drive was attached once",
            ))),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(DriveError::Io(error)),
        }
    }

    /// Refuses a directory at a name in the drive's directory. It would
    /// stop the removal after the move, for this `discard` and each later
    /// one.
    fn refuse_a_directory_in_it(&self) -> Result<(), DriveError> {
        for entry in fs::read_dir(&self.directory).map_err(DriveError::Io)? {
            let kind = entry
                .and_then(|entry| entry.file_type())
                .map_err(DriveError::Io)?;
            if kind.is_dir() {
                return Err(DriveError::Unsafe);
            }
        }
        Ok(())
    }
}

/// Opens what a `discard` moved into the kept directory, or what
/// [`hold_the_name`] made there. `None` when nothing is there.
fn open_discarded(lock: &DriveLock) -> Result<Option<File>, DriveError> {
    let flags = OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC;
    match openat(lock.kept(), DISCARDED_DIRECTORY_NAME, flags, Mode::empty()) {
        Ok(discarded) => Ok(Some(File::from(discarded))),
        Err(Errno::ENOENT) => Ok(None),
        // The name is not a directory. A symbolic link answers so too.
        Err(Errno::ENOTDIR) => Err(DriveError::Unsafe),
        Err(errno) => Err(DriveError::Io(errno.into())),
    }
}

/// Refuses, for `create`, a drive that a `discard` moved away and did not
/// remove. Its bytes are on the host until a `discard` or a `retire`
/// removes them. `create` does not: it is not given the names that the
/// caller keeps in a drive. What [`hold_the_name`] left is refused in the
/// same way.
pub(super) fn refuse_discarded(lock: &DriveLock) -> Result<(), DriveError> {
    if open_discarded(lock)?.is_some() {
        return Err(DriveError::Io(io::Error::new(
            io::ErrorKind::ResourceBusy,
            "a discard or a retire of the drive must run first",
        )));
    }
    Ok(())
}

/// Stops the next `create` of the drive, for a `create` that found its
/// directory moved by the host: makes an empty directory (0700) where
/// `discard` puts a drive, durably. It holds nothing of the drive.
/// [`refuse_discarded`] finds it, and [`remove_discarded`] removes it.
///
/// It fails when a name is there. The `create` that calls it found none
/// when it started, and holds the drive's lock.
pub(super) fn hold_the_name(lock: &DriveLock) -> Result<(), DriveError> {
    mkdirat(lock.kept(), DISCARDED_DIRECTORY_NAME, Mode::S_IRWXU)
        .map_err(|errno| DriveError::Io(errno.into()))?;
    sync_directory(lock.kept()).map_err(DriveError::Io)
}

/// Removes what a `discard` moved into the kept directory: the names of
/// the drive and `others` in it, then the directory, durably. What
/// [`hold_the_name`] made there has no name in it and goes in the same
/// way. Passes when nothing is there, and syncs the kept directory then
/// too.
pub(super) fn remove_discarded(lock: &DriveLock, others: &[&str]) -> Result<(), DriveError> {
    let Some(discarded) = open_discarded(lock)? else {
        // A call before this one can have removed it and stopped before
        // its sync, and no later call knows of it.
        return sync_directory(lock.kept()).map_err(DriveError::Io);
    };
    let own = [
        SAVE_COUNTER_FILE_NAME,
        SAVE_COUNTER_TEMPORARY_NAME,
        DISK_FILE_NAME,
        POINT_TEMPORARY_NAME,
    ];
    for name in own.iter().chain(others) {
        remove_name(&discarded, name)?;
    }
    unlinkat(
        lock.kept(),
        DISCARDED_DIRECTORY_NAME,
        UnlinkatFlags::RemoveDir,
    )
    .map_err(|errno| DriveError::Io(errno.into()))?;
    sync_directory(lock.kept()).map_err(DriveError::Io)
}
