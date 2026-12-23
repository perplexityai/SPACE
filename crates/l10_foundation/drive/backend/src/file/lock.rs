//! The lock of a drive, and the place on this host that outlives the drive.
//!
//! [`FileDrive::lock`] makes, where it is absent, a directory for the drive
//! in the directory [`KEPT_DIRECTORY_NAME`] under the root, and the file
//! [`LOCK_FILE_NAME`] in it. The lock is a lock on that file. The place is
//! not in the drive's directory: it is there before the drive is made and
//! after it is retired or discarded, and nothing here removes it. The
//! caller can keep files of its own in it, under other names.

use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};

use super::{FileDrive, sync_directory};
use crate::DriveError;

/// The name, in the root, of the directory that holds the kept directory
/// of each drive. No drive can have this name.
pub const KEPT_DIRECTORY_NAME: &str = ".kept";

/// The name of a drive's lock file in the drive's kept directory.
pub const LOCK_FILE_NAME: &str = "lock";

/// The lock of one drive, held until it is dropped.
///
/// While it is held, every other [`FileDrive::lock`] of the same drive
/// waits, in this process and in every other on the host.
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
    /// [`FileDrive::retire`] and [`FileDrive::discard`] take the held lock
    /// and take none of their own.
    /// A caller that holds it over a look and a call (is the drive retired,
    /// what is its counter) gets one step.
    ///
    /// A thread that holds the lock of a drive and takes it again waits for
    /// itself, for ever.
    ///
    /// Fails with [`DriveError::Missing`] when the root is absent, and with
    /// [`DriveError::Unsafe`] when a symbolic link is on the way to the
    /// lock file, a directory on the way is not one, or the lock file is
    /// not a regular file with one name.
    pub fn lock(&self) -> Result<DriveLock, DriveError> {
        let all = self.open_or_make_directory(&self.root.join(KEPT_DIRECTORY_NAME))?;
        let kept_path = self.kept_path()?;
        let kept = self.open_or_make_directory(&kept_path)?;
        let locked = self
            .open_empty_file(&kept, &kept_path.join(LOCK_FILE_NAME), true)?
            .ok_or(DriveError::Missing)?;
        // Each time, not only when a name was made: a call that made one
        // and failed before its sync has no later call that knows of it.
        sync_directory(&kept).map_err(DriveError::Io)?;
        sync_directory(&all).map_err(DriveError::Io)?;
        self.sync_root()?;
        locked.lock().map_err(DriveError::Io)?;
        Ok(DriveLock {
            kept,
            kept_path,
            _locked: locked,
        })
    }

    /// Refuses a lock that is not this drive's: one of a drive with another
    /// root or another directory name.
    pub(super) fn require_lock(&self, lock: &DriveLock) -> Result<(), DriveError> {
        if lock.kept_path != self.kept_path()? {
            return Err(DriveError::Io(io::Error::new(
                io::ErrorKind::InvalidInput,
                "the lock is the lock of another drive",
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
