//! The record that a drive is retired: its name is used up on this host.
//!
//! [`FileDrive::retire`] writes the record before it removes the drive, and
//! nothing here removes a record. It is an empty file that has the name of
//! the drive's directory, in the directory [`RETIRED_DIRECTORY_NAME`] under
//! the root. So it is not in the drive's directory and does not go with it.

use std::fs::File;

use super::{FileDrive, open_error, sync_directory};
use crate::DriveError;

/// The name, in the root, of the directory that holds the records of the
/// retired drives. No drive can have this name.
pub const RETIRED_DIRECTORY_NAME: &str = ".retired";

impl FileDrive {
    /// Tells whether the drive is retired: whether [`FileDrive::retire`]
    /// wrote its record on this host. It makes nothing.
    ///
    /// Fails with [`DriveError::Missing`] when the root is absent, and with
    /// [`DriveError::Unsafe`] when a symbolic link is on the way to the
    /// record or the record is not a regular file with one name. A caller
    /// that cannot tell takes the drive for retired.
    pub fn is_retired(&self) -> Result<bool, DriveError> {
        let records = match self.open_directory_at(&self.records()) {
            // No drive of this root is retired, when there is a root.
            Err(DriveError::Missing) => {
                return File::open(&self.root).map(|_| false).map_err(open_error);
            }
            records => records?,
        };
        Ok(self.open_record(&records, false)?.is_some())
    }

    /// Fails with [`DriveError::Missing`] when the drive is retired, and
    /// as [`FileDrive::is_retired`] does.
    pub(super) fn refuse_retired(&self) -> Result<(), DriveError> {
        if self.is_retired()? {
            return Err(DriveError::Missing);
        }
        Ok(())
    }

    /// Writes the drive's record where it is absent and returns once it is
    /// durable.
    pub(super) fn record_retired(&self) -> Result<(), DriveError> {
        let records = self.open_or_make_directory(&self.records())?;
        let record = self
            .open_record(&records, true)?
            .ok_or(DriveError::Missing)?;
        record.sync_all().map_err(DriveError::Io)?;
        sync_directory(&records).map_err(DriveError::Io)?;
        // Each time, not only when this call made the directory of the
        // records: a call that made it and failed before this sync has no
        // later call that knows of it.
        self.sync_root()
    }

    /// Opens the record in the directory of the records, and makes it
    /// where it is absent when `make` is set. `None` when it is absent.
    fn open_record(&self, records: &File, make: bool) -> Result<Option<File>, DriveError> {
        let path = self.records().join(self.directory_name()?);
        self.open_empty_file(records, &path, make)
    }

    fn records(&self) -> std::path::PathBuf {
        self.root.join(RETIRED_DIRECTORY_NAME)
    }
}
