//! A default-off gate on starting attempt-disk work: cloning a new attempt
//! disk and preparing or launching from one. Work on a trial that's already
//! started (inspect, commit, seal, delete and cleanup) is never gated, so a
//! trial begun before the gate closed can still be settled.
use std::ffi::OsStr;
use std::sync::atomic::{AtomicBool, Ordering};

use tonic::Status;

use super::launch_source::is_attempt_name;

#[derive(Debug, Default)]
pub(crate) struct AttemptDiskGate(AtomicBool);

impl AttemptDiskGate {
    /// Only the applied cluster policy opens or closes the gate, from its
    /// `upgrade_on_restore_enabled` (see `UpgradeOnRestore::apply`). It's
    /// closed at start and held in memory only, so every start is closed
    /// until node-ctl reapplies the policy.
    pub(super) fn set_open(&self, open: bool) {
        self.0.store(open, Ordering::SeqCst);
    }

    pub(crate) fn is_open(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }

    /// Refuse new attempt-disk work while the gate is closed.
    pub(super) fn require_open(&self, attempt: bool) -> Result<(), Status> {
        if attempt && !self.is_open() {
            return Err(Status::failed_precondition(
                "attempt-disk launch is disabled on this node",
            ));
        }
        Ok(())
    }
}

/// CreateBtrfsSnapshot clones a new attempt disk only while no runtime can
/// write `instance/`, so the clone holds every write its origin made. Other
/// snapshot names pass untouched.
pub(super) fn refuse_live_clone(
    name: &OsStr,
    runtime_live: impl FnOnce() -> Result<bool, Status>,
) -> Result<(), Status> {
    if is_attempt_name(name) && runtime_live()? {
        return Err(Status::failed_precondition(
            "stop the runtime before cloning an attempt disk",
        ));
    }
    Ok(())
}

/// An encrypted capture publishes a snapshot of an intermediate subvolume,
/// so its lineage never matches `instance/`, and its writable attempt name
/// would block ordinary start. It's refused before anything's published.
pub(super) fn refuse_encrypted_clone(attempt: bool, encrypted: bool) -> Result<(), Status> {
    if attempt && encrypted {
        return Err(Status::failed_precondition(
            "attempt disks aren't supported for encrypted sandboxes",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
