//! Admission against a filesystem's available space: a check that a root has
//! a required number of bytes available, and reservations of pending bytes
//! that are checked against a floor when they are taken and on every write,
//! and released when dropped.

use std::path::{Path, PathBuf};

use pplx_space_host_linux::disk::{DiskStatus, statvfs_status};

mod blob_storage;

pub use blob_storage::{BlobStorageAdmission, BlobStorageError, BlobStorageReservation};

/// Reports the capacity of the filesystem that holds a root; `None` when it
/// cannot be read.
pub trait StorageProbe: Send + Sync {
    fn status(&self, root: &Path) -> Option<DiskStatus>;
}

/// Probes with `statvfs`; a root that is not UTF-8 or a failed call is `None`.
#[derive(Debug)]
pub struct StatvfsStorageProbe;

impl StorageProbe for StatvfsStorageProbe {
    fn status(&self, root: &Path) -> Option<DiskStatus> {
        statvfs_status(root.to_str()?)
    }
}

/// Whether a shortfall rejects new work (`Admission`) or stops work already
/// running (`Active`); it selects the error variant.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StorageCheck {
    Admission,
    Active,
}

/// Returns the probed status when at least `required_available_bytes` are
/// available. Otherwise fails with `Unavailable` when the probe returns
/// `None`, `AdmissionRejected` for [`StorageCheck::Admission`] and
/// `HeadroomExhausted` for [`StorageCheck::Active`].
pub fn check_available(
    root: &Path,
    probe: &dyn StorageProbe,
    required_available_bytes: u64,
    check: StorageCheck,
) -> Result<DiskStatus, StorageAdmissionError> {
    let status = probe
        .status(root)
        .ok_or_else(|| StorageAdmissionError::Unavailable {
            path: root.to_path_buf(),
        })?;
    if status.available_bytes >= required_available_bytes {
        return Ok(status);
    }
    match check {
        StorageCheck::Admission => Err(StorageAdmissionError::AdmissionRejected {
            available_bytes: status.available_bytes,
            required_available_bytes,
        }),
        StorageCheck::Active => Err(StorageAdmissionError::HeadroomExhausted {
            available_bytes: status.available_bytes,
            required_available_bytes,
        }),
    }
}

#[derive(Debug, thiserror::Error)]
pub enum StorageAdmissionError {
    #[error("storage status is unavailable for {path}")]
    Unavailable { path: PathBuf },
    #[error(
        "storage admission requires {required_available_bytes} available bytes but found {available_bytes}"
    )]
    AdmissionRejected {
        available_bytes: u64,
        required_available_bytes: u64,
    },
    #[error(
        "storage has {available_bytes} available bytes, below the required {required_available_bytes} bytes"
    )]
    HeadroomExhausted {
        available_bytes: u64,
        required_available_bytes: u64,
    },
}
