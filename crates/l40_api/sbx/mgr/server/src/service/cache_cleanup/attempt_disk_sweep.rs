//! Leftover restore attempt-disk sweep.
//!
//! All node-manager calls from the sweep flow through [`AttemptDiskNodeClient`],
//! backed by an opaque handle from the sibling-private `attempt_disk_client`
//! module, keeping service handles and `NodeManagerConnector` out of sweep
//! signatures while `NodeRuntimeUpgradeEffects` stays private to
//! `service::runtime_upgrade`. Because `pplx-space-sbx-mgr` still depends on
//! the raw node-manager client crate, the narrow trait and sibling-private
//! adapter limit the surface while the `cache_cleanup::tests` audit (tokenized
//! with proc-macro2) is the enforced backstop. Macro expansion and ancestor
//! module edits remain a trust boundary; true compile-time exclusion would
//! require a separate crate, which is out of scope.
//!
//! Note: the discovery and durable-proof helpers below carry `#[allow(dead_code)]`
//! until the per-sandbox sweep pass is wired in 3b-2.

use std::fs::{read_dir, symlink_metadata};
use std::future::Future;
use std::io::{Error, ErrorKind};
use std::path::Path;

use pplx_space_host_layout::paths::INTERNAL_OPERATION_SNAPSHOT_PREFIX;
use pplx_space_node_mgr_client::execution_fence::ExecutionFence;
use pplx_space_sbx_mgr_store::state::SandboxState;
use uuid::Uuid;

use crate::btrfs_via_nodemgr::{AttemptDiskState, BtrfsViaNodemgrError};
use crate::db::read::{sandbox, sandbox_view};
use crate::db::{CleanupCompletion, Connection, Transaction};
use crate::metrics::sandbox::worker::AttemptDiskSweepReason;
use crate::rootfs_encryption::ROOTFS_COW_FILE;

#[allow(dead_code)]
const ATTEMPT_DISK_SUBPREFIX: &str = "restore-upgrade-";
#[allow(dead_code)]
const ENCRYPTED_DISK_MARKERS: [&str; 2] = [ROOTFS_COW_FILE, "cow.plain"];

/// Narrow node-manager capability boundary for the leftover attempt-disk sweep.
///
/// Exposes only attempt inspection and fenced pending-only discard; production
/// handles are returned as an opaque `impl AttemptDiskNodeClient` from the
/// sibling-private `attempt_disk_client` module.
#[allow(dead_code)]
pub(super) trait AttemptDiskNodeClient {
    fn inspect_attempt_disk<'a>(
        &'a self,
        sandbox_id: &'a str,
        attempt_id: &'a str,
    ) -> impl Future<Output = Result<AttemptDiskState, BtrfsViaNodemgrError>> + Send + 'a;

    fn discard_attempt_disk<'a>(
        &'a self,
        sandbox_id: &'a str,
        attempt_id: &'a str,
        execution_fence: ExecutionFence,
    ) -> impl Future<Output = Result<bool, BtrfsViaNodemgrError>> + Send + 'a;
}

/// One attempt-named child entry discovered under `<sandbox>/snapshots/`.
#[allow(dead_code)]
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct AttemptDiskEntry {
    pub(super) entry_name: String,
    pub(super) attempt_id: String,
}

/// Result of verifying durable disuse before inspecting or discarding an
/// attempt disk.
#[allow(dead_code)]
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) enum DurableProof {
    Proven {
        execution_fence: ExecutionFence,
    },
    AlertOnly {
        reason: AttemptDiskSweepReason,
        detail: String,
    },
    /// Fail-closed read or decode failure from the store. The 3b-2 consumer
    /// must surface `DbError` as an alert without discarding any attempt disk
    /// and leave the sandbox rediscoverable on future sweeps.
    DbError(String),
}

/// Parses a `snapshots/` child entry name as a leftover restore attempt disk:
/// `d-operation-restore-upgrade-<canonical-lowercase-hyphenated-uuid>`.
#[allow(dead_code)]
pub(super) fn parse_attempt_disk_name(name: &str) -> Option<&str> {
    let rest = name
        .strip_prefix(INTERNAL_OPERATION_SNAPSHOT_PREFIX)?
        .strip_prefix(ATTEMPT_DISK_SUBPREFIX)?;
    let parsed = Uuid::try_parse(rest).ok()?;
    (parsed.hyphenated().to_string() == rest).then_some(rest)
}

fn require_real_directory(path: &Path, label: &str) -> Result<(), Error> {
    let file_type = symlink_metadata(path)?.file_type();
    if file_type.is_symlink() || !file_type.is_dir() {
        return Err(Error::new(
            ErrorKind::InvalidData,
            format!("{label} is not a real directory"),
        ));
    }
    Ok(())
}

/// Lists attempt-named real directory entries under
/// `<cache_dir>/<sandbox_id>/snapshots`.
///
/// A missing `snapshots/` directory returns an empty list without error. A
/// symlinked or non-directory `snapshots/` root, or any attempt-named child
/// that is a symlink, dangling link, non-directory, or vanished entry, fails
/// closed with an error so callers surface it as alert-only and never discard.
///
/// This is a best-effort local discovery pre-check, not a TOCTOU-free guard:
/// `symlink_metadata` runs before `read_dir` and only checks `snapshots_dir`
/// and its direct children, not ancestor components. The 3b-2 per-sandbox sweep
/// caller must validate the `<cache_dir>/<sandbox_id>` sandbox ancestor
/// directory before calling this helper, while node-manager's pinned no-follow
/// traversal on `InspectAttemptDisk` / `DiscardAttemptDisk` remains the
/// authoritative guard against symlink swaps and path races.
#[allow(dead_code)]
pub(super) fn list_attempt_disks(snapshots_dir: &Path) -> Result<Vec<AttemptDiskEntry>, Error> {
    match symlink_metadata(snapshots_dir) {
        Ok(metadata) => {
            let file_type = metadata.file_type();
            if file_type.is_symlink() || !file_type.is_dir() {
                return Err(Error::new(
                    ErrorKind::InvalidData,
                    "snapshots root is not a real directory",
                ));
            }
        }
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error),
    }

    let entries = read_dir(snapshots_dir)?;
    let mut found = Vec::new();
    for entry in entries {
        let entry = entry?;
        let file_name = entry.file_name();
        let Some(name) = file_name.to_str() else {
            continue;
        };
        if let Some(attempt_id) = parse_attempt_disk_name(name) {
            require_real_directory(&entry.path(), "attempt disk entry")?;
            found.push(AttemptDiskEntry {
                entry_name: name.to_owned(),
                attempt_id: attempt_id.to_owned(),
            });
        }
    }
    found.sort_by(|a, b| a.entry_name.cmp(&b.entry_name));
    Ok(found)
}

/// Re-lists `snapshots_dir` and checks whether `entry_name` is still present.
#[allow(dead_code)]
pub(super) fn attempt_entry_present_on_relist(
    snapshots_dir: &Path,
    entry_name: &str,
) -> Result<bool, Error> {
    let entries = list_attempt_disks(snapshots_dir)?;
    Ok(entries.iter().any(|entry| entry.entry_name == entry_name))
}

/// Returns `true` when real directory `dir` contains an encrypted rootfs disk
/// marker (`cow.luks` or `cow.plain`), matching node-manager's
/// `ENCRYPTED_DISK_FILES`.
///
/// Fails closed if `dir` is missing, vanished, symlinked, or not a directory.
/// Like [`list_attempt_disks`], this is a best-effort local pre-check whose
/// `symlink_metadata` precedes marker lookups (not TOCTOU-free, and it does not
/// validate ancestor directories); the 3b-2 caller validates the sandbox
/// ancestor and node-manager's pinned no-follow traversal is the authoritative
/// guard.
#[allow(dead_code)]
pub(super) fn dir_has_encrypted_disk_marker(dir: &Path) -> Result<bool, Error> {
    require_real_directory(dir, "attempt disk directory")?;
    for marker in ENCRYPTED_DISK_MARKERS {
        match symlink_metadata(dir.join(marker)) {
            Ok(_) => return Ok(true),
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
    }
    Ok(false)
}

/// Verifies durable disuse in a single read-only deferred SQLite transaction
/// (`Transaction::deferred`, rolled back on drop with 0 writes; at most 5
/// primary-key equality reads on the candidate-Proven path, and at most 4 on
/// early refusals).
///
/// Running reads 1 through 5 inside one deferred read transaction pins a single
/// SQLite snapshot across all five reads even when another connection or
/// replica writes concurrently. Callers must still hold the sandbox's
/// in-process exclusions and DB connection guard before calling this check and
/// keep exclusions held across inspection and discard; runtime jail binding
/// happens in `LaunchSandbox`'s jail bind, not `PrepareSandbox`, so holding
/// exclusions plus proving an unowned idle row prevents any concurrent launch
/// or restore from adopting the attempt disk.
///
/// In-flight local restores (`Restoring` or any active restore transfer scope),
/// cleanup episodes, encrypted rows, non-idle rows, cleanup intents (including
/// unknown future `cleanup_completion` strings with `NULL` keep, caught by the
/// strict read-5 decoder), missing execution fences, cross-read fence
/// mismatches, and malformed fences (`previous == current`) all fail closed as
/// `AlertOnly`. Ownership and state consistency across reads 1 through 5 come
/// from the enclosing deferred read transaction, not from read 5 being an
/// independent ownership re-check. Store read and decode errors on lookups
/// 2-4 (or starting the read transaction) fail closed as `DbError` with
/// sanitized messages that never echo raw error strings (such as malformed
/// storage URIs); the 3b-2 consumer must surface `DbError` as an alert without
/// discarding and while leaving the sandbox rediscoverable.
#[allow(dead_code)]
pub(super) fn verify_attempt_disk_durable_proof(db: &Connection, sandbox_id: &str) -> DurableProof {
    let tx = match Transaction::deferred(db) {
        Ok(tx) => tx,
        Err(_) => {
            return DurableProof::DbError(
                "failed to open durable proof read transaction".to_owned(),
            );
        }
    };
    let view = sandbox_view(&tx, sandbox_id);

    // 1. No restore transfer scope row (1 PK read).
    match view.restore_scope().scope() {
        Ok(None) => {}
        Ok(Some(_)) => {
            return DurableProof::AlertOnly {
                reason: AttemptDiskSweepReason::ScopePresent,
                detail: "restore transfer scope row is present".to_owned(),
            };
        }
        Err(_) => {
            return DurableProof::AlertOnly {
                reason: AttemptDiskSweepReason::ScopePresent,
                detail: "unreadable restore transfer scope row".to_owned(),
            };
        }
    }

    // 2. No outstanding cleanup episode (1 PK read; authoritative even for
    //    undecodable newer-binary rows).
    match view.cleanup_episode().present() {
        Ok(false) => {}
        Ok(true) => {
            return DurableProof::AlertOnly {
                reason: AttemptDiskSweepReason::EpisodePresent,
                detail: "outstanding cleanup episode row is present".to_owned(),
            };
        }
        Err(_) => {
            return DurableProof::DbError("cleanup episode lookup failed".to_owned());
        }
    }

    // 3. Sandbox row exists, is unencrypted, and is in provably idle unowned
    //    Stopped or Suspended state (1 PK read). Restoring (including in-flight
    //    local restore) and all other states fail closed as alert-only.
    let row = match sandbox(&tx, sandbox_id) {
        Ok(Some(row)) => row,
        Ok(None) => {
            return DurableProof::AlertOnly {
                reason: AttemptDiskSweepReason::RowState,
                detail: "sandbox row is missing".to_owned(),
            };
        }
        Err(_) => {
            // Do not interpolate the raw error Display: decode failures such as
            // `StorageUriParseError` include the raw malformed storage URI.
            return DurableProof::DbError("sandbox row lookup or decode failed".to_owned());
        }
    };

    if row.volume_encryption {
        return DurableProof::AlertOnly {
            reason: AttemptDiskSweepReason::Encrypted,
            detail: "sandbox has volume_encryption enabled".to_owned(),
        };
    }

    let state_is_idle = row.state.is_unowned(SandboxState::Stopped)
        || row.state.is_unowned(SandboxState::Suspended);
    let has_restore_operation = row.restore_operation.is_some();
    let has_runtime_fields = row.has_runtime_fields();
    if !state_is_idle
        || row.cleanup_completion.is_some()
        || row.cleanup_keep_filesystem.is_some()
        || has_restore_operation
        || has_runtime_fields
    {
        return DurableProof::AlertOnly {
            reason: AttemptDiskSweepReason::RowState,
            detail: format!(
                "row state {:?} (cleanup_completion={:?}, cleanup_keep_filesystem={:?}, has_restore_operation={}, has_runtime_fields={}) is not provably idle",
                row.state,
                row.cleanup_completion,
                row.cleanup_keep_filesystem,
                has_restore_operation,
                has_runtime_fields
            ),
        };
    }

    // 4. Execution fence required by DiscardAttemptDisk (1 PK read).
    //    A missing current execution fence, a fence mismatch against read 3, or
    //    a malformed duplicate (`previous == current`) fails closed as
    //    alert-only with no discard.
    let Some(row_execution_id) = row.node_execution_id else {
        return DurableProof::AlertOnly {
            reason: AttemptDiskSweepReason::RowState,
            detail: "sandbox row has no node_execution_id fence".to_owned(),
        };
    };
    let execution_fence = match view.node_execution_fence() {
        Ok(Some(execution_fence)) => {
            if execution_fence.current() != row_execution_id {
                return DurableProof::AlertOnly {
                    reason: AttemptDiskSweepReason::InvalidFence,
                    detail: "sandbox node_execution_id changed between durable proof reads"
                        .to_owned(),
                };
            }
            if execution_fence.previous() == Some(execution_fence.current()) {
                return DurableProof::AlertOnly {
                    reason: AttemptDiskSweepReason::InvalidFence,
                    detail: "sandbox execution fence previous_node_execution_id duplicates current node_execution_id".to_owned(),
                };
            }
            execution_fence
        }
        Ok(None) => {
            return DurableProof::AlertOnly {
                reason: AttemptDiskSweepReason::RowState,
                detail: "sandbox row has no node_execution_id fence".to_owned(),
            };
        }
        Err(_) => {
            return DurableProof::DbError(
                "node execution fence lookup or decode failed".to_owned(),
            );
        }
    };

    // 5. Strict `cleanup_completion` decoder check (1 PK read, run last only
    //    when everything else would prove). Exists solely to catch unknown
    //    non-NULL `cleanup_completion` strings that `db::read::sandbox`
    //    collapses to `None`: `cleanup_intent_current(Quarantine)` returns
    //    `Ok(false)` for other cleanup states (such as owned `DeleteRow` or
    //    `MarkStopped`), so ownership consistency across reads 3 through 5
    //    comes from the enclosing deferred read transaction snapshot rather
    //    than from this query acting as an independent ownership re-check.
    match view.cleanup_intent_current(CleanupCompletion::Quarantine) {
        Ok(false) => DurableProof::Proven { execution_fence },
        Ok(true) => DurableProof::AlertOnly {
            reason: AttemptDiskSweepReason::RowState,
            detail: "sandbox cleanup ownership present on strict intent check".to_owned(),
        },
        Err(_) => DurableProof::AlertOnly {
            reason: AttemptDiskSweepReason::RowState,
            detail: "strict cleanup_completion intent check failed".to_owned(),
        },
    }
}

mod queue;
#[cfg(test)]
mod tests;
