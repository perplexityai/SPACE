use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::TryLockError;

use crate::{
    StatvfsStorageProbe, StorageAdmissionError, StorageCheck, StorageProbe, check_available,
};

/// Admits reservations while the filesystem at `root` keeps
/// `min_available_bytes` available beyond every pending reservation. Clones
/// share the pending total.
#[derive(Clone)]
pub struct BlobStorageAdmission {
    root: PathBuf,
    min_available_bytes: u64,
    pending_bytes: Arc<Mutex<u64>>,
    probe: Arc<dyn StorageProbe>,
}

impl BlobStorageAdmission {
    /// Uses [`StatvfsStorageProbe`]. `new` does no I/O: `root` is first probed
    /// by [`BlobStorageAdmission::reserve`], and is only probed, never written.
    pub fn new(root: PathBuf, min_available_bytes: u64) -> Self {
        Self {
            root,
            min_available_bytes,
            pending_bytes: Arc::new(Mutex::new(0)),
            probe: Arc::new(StatvfsStorageProbe),
        }
    }

    /// Like [`BlobStorageAdmission::new`], with the caller's probe.
    #[cfg(any(test, feature = "test-support"))]
    pub fn for_test(root: PathBuf, min_available_bytes: u64, probe: Arc<dyn StorageProbe>) -> Self {
        Self {
            root,
            min_available_bytes,
            pending_bytes: Arc::new(Mutex::new(0)),
            probe,
        }
    }

    /// Requires `min_available_bytes` plus every pending byte plus `bytes`,
    /// as a [`StorageCheck::Admission`]. On success `bytes` stay pending
    /// until they are recorded as written or the reservation is dropped.
    pub fn reserve(&self, bytes: u64) -> Result<BlobStorageReservation, BlobStorageError> {
        let mut pending_bytes = self
            .pending_bytes
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let reserved_bytes = pending_bytes.saturating_add(bytes);
        let required_available_bytes = self.min_available_bytes.saturating_add(reserved_bytes);
        check_available(
            &self.root,
            self.probe.as_ref(),
            required_available_bytes,
            StorageCheck::Admission,
        )?;
        *pending_bytes = reserved_bytes;
        Ok(BlobStorageReservation {
            root: self.root.clone(),
            min_available_bytes: self.min_available_bytes,
            pending_bytes: Arc::clone(&self.pending_bytes),
            probe: Arc::clone(&self.probe),
            remaining_bytes: bytes,
        })
    }
}

impl fmt::Debug for BlobStorageAdmission {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BlobStorageAdmission")
            .field("root", &self.root)
            .field("min_available_bytes", &self.min_available_bytes)
            .field("pending_bytes", &PendingBytes(&self.pending_bytes))
            .finish_non_exhaustive()
    }
}

/// Pending bytes held against a [`BlobStorageAdmission`]. Dropping it
/// releases the bytes not yet recorded as written.
pub struct BlobStorageReservation {
    root: PathBuf,
    min_available_bytes: u64,
    pending_bytes: Arc<Mutex<u64>>,
    probe: Arc<dyn StorageProbe>,
    remaining_bytes: u64,
}

impl BlobStorageReservation {
    /// Fails with `ReservationExceeded`, changing nothing, when `bytes` is
    /// more than remains reserved. Otherwise releases `bytes`, then requires
    /// `min_available_bytes` plus every pending byte, as a
    /// [`StorageCheck::Active`]; the bytes stay released when that fails.
    pub fn record_written(&mut self, bytes: u64) -> Result<(), BlobStorageError> {
        if bytes > self.remaining_bytes {
            return Err(BlobStorageError::ReservationExceeded {
                written_bytes: bytes,
                remaining_bytes: self.remaining_bytes,
            });
        }
        self.remaining_bytes -= bytes;
        let pending_bytes = {
            let mut pending_bytes = self
                .pending_bytes
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            *pending_bytes -= bytes;
            *pending_bytes
        };
        let required_available_bytes = self.min_available_bytes.saturating_add(pending_bytes);
        check_available(
            &self.root,
            self.probe.as_ref(),
            required_available_bytes,
            StorageCheck::Active,
        )?;
        Ok(())
    }
}

impl Drop for BlobStorageReservation {
    fn drop(&mut self) {
        let mut pending_bytes = self
            .pending_bytes
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *pending_bytes -= self.remaining_bytes;
    }
}

impl fmt::Debug for BlobStorageReservation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BlobStorageReservation")
            .field("root", &self.root)
            .field("min_available_bytes", &self.min_available_bytes)
            .field("remaining_bytes", &self.remaining_bytes)
            .field("pending_bytes", &PendingBytes(&self.pending_bytes))
            .finish_non_exhaustive()
    }
}

/// Formats the shared pending total without waiting: `<locked>` while
/// another holder has the lock.
struct PendingBytes<'a>(&'a Mutex<u64>);

impl fmt::Debug for PendingBytes<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0.try_lock() {
            Ok(pending_bytes) => fmt::Debug::fmt(&*pending_bytes, f),
            Err(TryLockError::Poisoned(poisoned)) => fmt::Debug::fmt(&*poisoned.into_inner(), f),
            Err(TryLockError::WouldBlock) => f.write_str("<locked>"),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum BlobStorageError {
    #[error(transparent)]
    Admission(#[from] StorageAdmissionError),
    #[error(
        "blob upload wrote {written_bytes} bytes with only {remaining_bytes} reserved bytes remaining"
    )]
    ReservationExceeded {
        written_bytes: u64,
        remaining_bytes: u64,
    },
}

#[cfg(test)]
mod tests;
