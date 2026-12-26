//! The save counter of a drive: a number in a file beside the drive's file.
//!
//! A snapshot of a guest holds what the guest knew of its drive when it was
//! saved. It fits the drive's file only while no guest has run on the file
//! since. The counter tells that. The caller reads it when it saves a guest,
//! raises it before a guest runs on the file again, and loads a snapshot
//! only when the number in the snapshot is the number of the file.
//!
//! [`FileDrive::create`] starts the counter at zero. An absent counter is
//! never read as zero: without it no snapshot is known to fit.

use std::ffi::OsStr;
use std::fs::File;
use std::io::{self, Read as _, Write as _};

use nix::errno::Errno;
use nix::fcntl::{OFlag, openat};
use nix::sys::stat::Mode;
use pplx_space_atomic_file::{Durability, WriteOptions, write_at_with};
use pplx_space_nofollow_fs::contained_copy::require_single_link_regular_file;

use super::{DriveLock, FileDrive, open_error, walk_error};
use crate::DriveError;

/// The name of a drive's save counter in the drive's directory.
pub const SAVE_COUNTER_FILE_NAME: &str = "save-counter";

/// The name a new counter has until it takes the counter's name. It is
/// the backend's, as the counter's name is: each write of the counter
/// first removes a file that is at it.
pub const SAVE_COUNTER_TEMPORARY_NAME: &str = "save-counter.new";

/// The longest counter: twenty digits and the end of the line.
const COUNTER_MAX_BYTES: u64 = 21;

impl FileDrive {
    /// Reads the drive's save counter from the host.
    ///
    /// Fails with [`DriveError::Missing`] when the drive's directory or the
    /// counter is absent or the drive is retired, with [`DriveError::Unsafe`] when a symbolic link
    /// is on the way or the counter is not a regular file with one name,
    /// and with [`DriveError::Io`] of the kind
    /// [`io::ErrorKind::InvalidData`] when the file does not hold a number
    /// as this module writes it.
    pub fn save_counter(&self) -> Result<u64, DriveError> {
        self.refuse_retired()?;
        self.read_counter(&self.open_directory()?)
    }

    /// Adds one to the drive's save counter and returns the new number
    /// once it is durable.
    ///
    /// Call it before a guest runs on the drive's file again. When it
    /// fails, the counter on the host is the old number or the new one, and
    /// the guest must not run.
    ///
    /// `lock` is the drive's lock, held by the caller: see
    /// [`FileDrive::lock`]. So raises of one drive at the same time, from
    /// any process on the host, are all counted: each has a lock of its
    /// own, and no two can use one lock at the same time. Fails as
    /// [`FileDrive::save_counter`] does, and with [`DriveError::Io`] when
    /// the counter is at the last number or `lock` is not this drive's.
    ///
    /// Fails with [`DriveError::PutBackPending`] while a put back is
    /// pending, with [`DriveError::BadPutBackMark`] for a bad pending mark,
    /// and as `prepare` does for a drive's file that is there and is not
    /// safe.
    pub fn raise_save_counter(&self, lock: &mut DriveLock) -> Result<u64, DriveError> {
        self.require_lock(lock)?;
        self.refuse_retired()?;
        let directory = self.open_directory()?;
        if self.pending_in(&directory)?.is_some() {
            return Err(DriveError::PutBackPending);
        }
        let raised = self
            .read_counter(&directory)?
            .checked_add(1)
            .ok_or_else(|| {
                DriveError::Io(io::Error::other("the save counter is at its last number"))
            })?;
        write_counter(&directory, raised)?;
        Ok(raised)
    }

    /// Tells whether the drive's file is as the save that recorded `saved`
    /// left it: `Ok` when the drive's save counter is `saved`.
    ///
    /// Fails with [`DriveError::Replaced`] when the counter is another
    /// number, and as [`FileDrive::save_counter`] does. Fails with
    /// [`DriveError::PutBackPending`] while a put back is pending, with
    /// [`DriveError::BadPutBackMark`] for a bad pending mark, and as
    /// `prepare` does for a drive's file that is there and is not safe. On
    /// any failure the snapshot must not be loaded.
    pub fn check_save_counter(&self, saved: u64) -> Result<(), DriveError> {
        self.refuse_retired()?;
        let directory = self.open_directory()?;
        if self.pending_in(&directory)?.is_some() {
            return Err(DriveError::PutBackPending);
        }
        if self.read_counter(&directory)? == saved {
            Ok(())
        } else {
            Err(DriveError::Replaced)
        }
    }

    /// Reads the counter in `directory`, the drive's directory.
    pub(super) fn read_counter(&self, directory: &File) -> Result<u64, DriveError> {
        let flags = OFlag::O_RDONLY | OFlag::O_NOFOLLOW | OFlag::O_NONBLOCK | OFlag::O_CLOEXEC;
        let file = openat(directory, SAVE_COUNTER_FILE_NAME, flags, Mode::empty())
            .map(File::from)
            .map_err(|errno| match errno {
                // The name is a symbolic link.
                Errno::ELOOP => DriveError::Unsafe,
                errno => open_error(errno.into()),
            })?;
        let path = self.directory.join(SAVE_COUNTER_FILE_NAME);
        require_single_link_regular_file(&self.root, &path, &file).map_err(walk_error)?;
        let mut text = String::new();
        file.take(COUNTER_MAX_BYTES + 1)
            .read_to_string(&mut text)
            .map_err(DriveError::Io)?;
        parse(&text).ok_or_else(|| DriveError::Io(io::ErrorKind::InvalidData.into()))
    }
}

/// The number in `text` when `text` is exactly what [`write_counter`]
/// writes for it.
fn parse(text: &str) -> Option<u64> {
    let number: u64 = text.strip_suffix('\n')?.parse().ok()?;
    (format!("{number}\n") == text).then_some(number)
}

/// Puts `number` at the counter's name in `directory` and returns once it
/// is durable. A reader sees the old counter or the new one. The caller
/// holds the drive's lock: the temporary name is one for all.
pub(super) fn write_counter(directory: &File, number: u64) -> Result<(), DriveError> {
    write_at_with(
        directory,
        OsStr::new(SAVE_COUNTER_FILE_NAME),
        WriteOptions::fixed(OsStr::new(SAVE_COUNTER_TEMPORARY_NAME)),
        Durability::Durable,
        |mut file: &File| file.write_all(format!("{number}\n").as_bytes()),
    )
    .map(drop)
    .map_err(|error| DriveError::Io(io::Error::other(error)))
}
