//! Refuse to load, stage, stop or roll back a checkpoint over a restore
//! upgrade's leftover disk.
//!
//! An upgrading restore leaves `snapshots/<ATTEMPT_DISK_PREFIX><attempt>`
//! behind only when it didn't finish: a failure whose settlement couldn't
//! discard its copy, a crash, or a success whose displaced `instance/`
//! wasn't deleted. Until it's gone, `instance/` may be a disk the new
//! environment wrote while the row still pins the old environment's memory,
//! so every path that would pair the two checks here first.
//!
//! The check reads one directory and asks node-manager about an attempt only
//! when that attempt's snapshot exists, so an ordinary sandbox pays a
//! `read_dir`. It deletes only two things: an attempt's uncommitted copy once
//! the row records staging or binding that attempt, and a committed
//! attempt's displaced `instance/` once the row records that its target bind
//! committed that attempt. Anything else is held for an
//! operator, deleting nothing. An attempt whose cleanup episode is still
//! outstanding is left to the episode's owner: its activation, or the
//! cleanup executor once a failure or startup recovery requested it. That
//! cleanup keeps the filesystem and returns the row to its checkpoint, so
//! the next check finds the disk with no episode and settles it.

use std::path::Path;

use pplx_space_node_mgr_client::NodeManagerGrpcClient;
use pplx_space_node_mgr_client::proto::{AttemptDiskState, CommitAttemptDiskRequest};
use pplx_space_sandbox_model::{
    SandboxActivationAttemptId, SandboxQuarantineNextAction, SandboxQuarantineReasonCode,
    SandboxQuarantineSource,
};
use tonic::Status;

use super::restore_upgrade::{
    ATTEMPT_DISK_PREFIX, attempt_disk_name, attempt_id_wire, delete_attempt_disk,
    discard_pending_attempt_disk, inspect_attempt_disk,
};
use crate::service::SandboxManagerService;
use crate::service::cleanup_support::read_node_execution_fence;
use crate::service::tail_support::{
    RuntimeArtifactReadError, checkpoint_execution_metadata, connect_node,
};
use crate::service::write_gate::{ArtifactWriteGuard, DrainCompatible};
use crate::state::SandboxState;

/// Every refusal over an unsettled attempt disk carries this.
pub(in crate::service) const RESTORE_UPGRADE_UNSETTLED_ATTEMPT_DISK: &str =
    "a restore upgrade's attempt disk isn't settled";

/// A legacy adoption refuses a canonical checkpoint whose producer isn't the
/// row's environment with this.
pub(in crate::service) const RESTORE_UPGRADE_SUPERSEDED_CHECKPOINT: &str =
    "the canonical checkpoint's environment isn't the row's";

const HELD_REASON: &str = "a restore upgrade's attempt disk is committed, \
     but the row doesn't bind its target";

const UNOWNED_REASON: &str = "a snapshot under a restore upgrade attempt's name \
     wasn't staged by one";

/// What SQLite says about one attempt.
#[derive(Debug)]
enum AttemptRecord {
    /// The attempt's episode is outstanding: its activation still runs, or
    /// a failure or startup recovery requested it and the cleanup executor
    /// runs it. Whoever owns it settles the row, so nothing here does.
    InFlight,
    /// The row is already held.
    Quarantined,
    /// The row records the attempt as the one its target bind committed.
    Committed,
    /// The row records staging the attempt's disk, but not binding it.
    Staged,
    /// No episode and no record of the attempt: the episode was compensated
    /// ordinarily, or the bind never committed, so the row can't be shown
    /// to bind the target.
    Unproven,
}

impl SandboxManagerService {
    /// Refuse while any restore upgrade attempt's disk is unsettled, settling
    /// what it can first. See the module docs for what's deleted. The caller
    /// holds `sandbox_id`'s artifact lock, which keeps the checkpoint still
    /// while a settlement validates it and keeps a runtime upgrade from
    /// fencing the row meanwhile.
    pub(in crate::service) async fn refuse_unsettled_restore_upgrade(
        &self,
        sandbox_id: &str,
        _artifact_lock: &ArtifactWriteGuard,
    ) -> Result<(), Status> {
        let attempts = leftover_attempts(self.cache_root(), sandbox_id)?;
        if attempts.is_empty() {
            return Ok(());
        }
        let mut client = connect_node(&self.node_manager)
            .await
            .map_err(|e| Status::unavailable(format!("cannot connect to node-manager: {e}")))?;
        for attempt in attempts {
            self.settle_leftover_attempt(&mut client, sandbox_id, attempt)
                .await?;
        }
        Ok(())
    }

    /// [`Self::refuse_unsettled_restore_upgrade`] for a caller that doesn't
    /// hold the artifact lock. It's taken only when there's a leftover, so an
    /// ordinary sandbox still pays a `read_dir`.
    pub(in crate::service) async fn refuse_unsettled_restore_upgrade_unlocked(
        &self,
        sandbox_id: &str,
    ) -> Result<(), Status> {
        if leftover_attempts(self.cache_root(), sandbox_id)?.is_empty() {
            return Ok(());
        }
        let artifact_lock = self
            .write_gate
            .lock(sandbox_id, DrainCompatible::Cleanup)
            .await;
        self.refuse_unsettled_restore_upgrade(sandbox_id, &artifact_lock)
            .await
    }

    async fn settle_leftover_attempt(
        &self,
        client: &mut NodeManagerGrpcClient,
        sandbox_id: &str,
        attempt: SandboxActivationAttemptId,
    ) -> Result<(), Status> {
        let disk = inspect_attempt_disk(client, sandbox_id, attempt).await?;
        if disk == AttemptDiskState::Absent {
            // Deleted since the listing; nothing pairs with it.
            return Ok(());
        }
        let record = self.attempt_record(sandbox_id, attempt)?;
        tracing::warn!(
            sandbox_id,
            %attempt,
            disk = disk.as_str_name(),
            ?record,
            "found a restore upgrade's leftover attempt disk"
        );
        match (disk, record) {
            (AttemptDiskState::Committed, AttemptRecord::Committed) => {
                delete_attempt_disk(client, sandbox_id, attempt).await?;
                Ok(())
            }
            (_, AttemptRecord::InFlight) => Err(Status::unavailable(format!(
                "{RESTORE_UPGRADE_UNSETTLED_ATTEMPT_DISK}: attempt {attempt}'s cleanup episode \
                 is outstanding; retry"
            ))),
            (_, AttemptRecord::Quarantined) => Err(unsettled(attempt, disk, "the row is held")),
            (AttemptDiskState::Pending, AttemptRecord::Committed | AttemptRecord::Staged) => {
                // Never committed, so the row still binds what `instance/`
                // holds. The retry finds no leftover.
                discard_pending_attempt_disk(client, sandbox_id, attempt).await?;
                Err(Status::unavailable(format!(
                    "{RESTORE_UPGRADE_UNSETTLED_ATTEMPT_DISK}: discarded attempt {attempt}'s \
                     uncommitted copy; retry"
                )))
            }
            (AttemptDiskState::Pending, AttemptRecord::Unproven) => {
                // Nothing shows a restore upgrade made it, so it's kept.
                self.hold_row(sandbox_id, UNOWNED_REASON)?;
                Err(unsettled(attempt, disk, "the row is held for an operator"))
            }
            (disk, AttemptRecord::Committed | AttemptRecord::Staged | AttemptRecord::Unproven) => {
                if disk == AttemptDiskState::Committed {
                    self.reseal_committed_attempt_disk(client, sandbox_id, attempt)
                        .await;
                }
                self.hold_row(sandbox_id, HELD_REASON)?;
                Err(unsettled(attempt, disk, "the row is held for an operator"))
            }
        }
    }

    /// Repeat the attempt's commit before holding its row. A node-manager that
    /// died between the exchange and the seal reports the attempt committed
    /// with its displaced copy still writable; the repeat only seals it.
    /// Best effort: the row is held either way. The node refuses a commit
    /// without a fence, so a row with none skips the repeat.
    async fn reseal_committed_attempt_disk(
        &self,
        client: &mut NodeManagerGrpcClient,
        sandbox_id: &str,
        attempt: SandboxActivationAttemptId,
    ) {
        let result = async {
            let Some(execution_fence) = read_node_execution_fence(&self.db, sandbox_id)? else {
                tracing::warn!(sandbox_id, %attempt, "committed attempt disk has no fence to reseal under");
                return Ok(());
            };
            client
                .commit_attempt_disk(CommitAttemptDiskRequest {
                    sandbox_id: sandbox_id.to_string(),
                    attempt_id: attempt_id_wire(attempt),
                    execution_fence: Some(execution_fence.into()),
                })
                .await
                .map(drop)
        }
        .await;
        if let Err(error) = result {
            tracing::warn!(sandbox_id, %attempt, %error, "committed attempt disk not resealed");
        }
    }

    fn attempt_record(
        &self,
        sandbox_id: &str,
        attempt: SandboxActivationAttemptId,
    ) -> Result<AttemptRecord, Status> {
        let conn = self.db_conn()?;
        let episode = crate::db::read::sandbox_view(&conn, sandbox_id)
            .cleanup_episode()
            .strict()
            .map_err(|e| Status::internal(format!("read restore upgrade cleanup: {e}")))?
            .filter(|episode| {
                episode.activation_attempt_id == Some(attempt)
                    || episode.operation_activation_attempt_id == Some(attempt)
            });
        let bound = crate::db::read::restore_upgrade_bound_attempt(&conn, sandbox_id)
            .map_err(|e| Status::internal(format!("read restore upgrade bound attempt: {e}")))?;
        let staged = crate::db::read::restore_upgrade_staged_attempt(&conn, sandbox_id)
            .map_err(|e| Status::internal(format!("read restore upgrade staged attempt: {e}")))?;
        drop(conn);
        let row = self.lookup_sandbox(sandbox_id)?;
        let lifecycle = row.state.lifecycle();
        // An outstanding episode, requested or not, is never settled here:
        // a requested one was requested with a reason the failed-upgrade
        // settlement didn't choose, so it can't vouch for that request.
        Ok(match episode {
            Some(_) => AttemptRecord::InFlight,
            None if lifecycle == SandboxState::Quarantined => AttemptRecord::Quarantined,
            // `started` records the attempt in the transaction that binds the
            // target, and nothing else writes it, so it holds through any
            // later suspend. Without it the row may still bind the copy.
            None if bound == Some(attempt) => AttemptRecord::Committed,
            None if staged == Some(attempt) => AttemptRecord::Staged,
            None => AttemptRecord::Unproven,
        })
    }

    /// Whether a restore upgrade staged or bound an attempt on the row: the
    /// durable evidence [`refuse_superseded_checkpoint`] needs.
    pub(in crate::service) fn restore_upgrade_marked(
        &self,
        sandbox_id: &str,
    ) -> Result<bool, Status> {
        let conn = self.db_conn()?;
        let bound = crate::db::read::restore_upgrade_bound_attempt(&conn, sandbox_id)
            .map_err(|e| Status::internal(format!("read restore upgrade bound attempt: {e}")))?;
        let staged = crate::db::read::restore_upgrade_staged_attempt(&conn, sandbox_id)
            .map_err(|e| Status::internal(format!("read restore upgrade staged attempt: {e}")))?;
        Ok(bound.is_some() || staged.is_some())
    }

    /// Quarantine the row in whatever lifecycle it's in, for an operator.
    fn hold_row(&self, sandbox_id: &str, reason: &str) -> Result<(), Status> {
        let read = self.lookup_sandbox(sandbox_id)?.state.lifecycle();
        self.hold_row_read_in(sandbox_id, read, reason)
    }

    /// Quarantine the row from the state it was read in.
    fn hold_row_read_in(
        &self,
        sandbox_id: &str,
        read: SandboxState,
        reason: &str,
    ) -> Result<(), Status> {
        let conn = self.db_conn()?;
        let held = crate::db::mark_quarantined_from_state(
            &conn,
            sandbox_id,
            read,
            SandboxQuarantineSource::SbxManager,
            SandboxQuarantineReasonCode::RestoreActivationInterrupted,
            reason,
            SandboxQuarantineNextAction::RequiresOperatorAttention,
        )
        .map_err(|e| Status::internal(format!("hold restore upgrade row: {e}")))?;
        drop(conn);
        if held {
            crate::node_state_sync::mark_sandbox_dirty(&self.db, sandbox_id);
            return Ok(());
        }
        // The row left the state it was read in. It's held only if something
        // else quarantined it; otherwise the caller can't report it held.
        if self.lookup_sandbox(sandbox_id)?.state.lifecycle() == SandboxState::Quarantined {
            return Ok(());
        }
        Err(Status::unavailable(format!(
            "{RESTORE_UPGRADE_UNSETTLED_ATTEMPT_DISK}: the row moved before it could be \
             quarantined; retry"
        )))
    }
}

fn unsettled(attempt: SandboxActivationAttemptId, disk: AttemptDiskState, what: &str) -> Status {
    Status::failed_precondition(format!(
        "{RESTORE_UPGRADE_UNSETTLED_ATTEMPT_DISK}: attempt {attempt}'s disk is {}, and {what}",
        disk.as_str_name()
    ))
}

/// The attempts whose disks are under `sandbox_id`'s `snapshots/`.
fn leftover_attempts(
    cache_root: &Path,
    sandbox_id: &str,
) -> Result<Vec<SandboxActivationAttemptId>, Status> {
    let snapshots = cache_root.join(sandbox_id).join("snapshots");
    let entries = match std::fs::read_dir(&snapshots) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(vec![]),
        Err(error) => {
            return Err(Status::unavailable(format!(
                "list {}: {error}",
                snapshots.display()
            )));
        }
    };
    let mut attempts = Vec::new();
    for entry in entries {
        let entry =
            entry.map_err(|e| Status::unavailable(format!("list {}: {e}", snapshots.display())))?;
        let name = entry.file_name();
        let Some(suffix) = name
            .to_str()
            .and_then(|n| n.strip_prefix(ATTEMPT_DISK_PREFIX))
        else {
            continue;
        };
        // Only the canonical name an attempt's disk gets is one; node-manager
        // classifies the rest as ordinary snapshots, and so does this.
        match suffix.parse::<SandboxActivationAttemptId>() {
            Ok(attempt) if attempt_disk_name(attempt) == name.to_string_lossy() => {
                attempts.push(attempt);
            }
            _ => tracing::debug!(
                path = %entry.path().display(),
                "snapshot with the attempt prefix names no attempt; ordinary"
            ),
        }
    }
    attempts.sort();
    Ok(attempts)
}

/// Refuse to adopt a legacy canonical checkpoint a restore upgrade
/// superseded: `upgrade_marked` says a restore upgrade staged or bound an
/// attempt on the row, and the row's environment didn't produce the
/// checkpoint or it can't be read. An ordinary restore can also leave the row
/// binding a compatible consumer the node selected in place of the producer,
/// so inequality alone isn't evidence. A row no upgrade marked adopts as
/// before, as does a legacy checkpoint or row without an environment.
/// `upgrade_marked` is asked only when the read fails or the environments
/// differ.
pub(in crate::service) fn refuse_superseded_checkpoint(
    snapshot_dir: &Path,
    row_execution: Option<&pplx_space_execution_spec::ExecutionMetadata>,
    upgrade_marked: impl FnOnce() -> Result<bool, Status>,
) -> Result<(), Status> {
    // The reader takes an absent sidecar or an unversioned legacy
    // `snapshot.json` as legacy. Under a marked row any other read or parse
    // failure refuses, as restore does, since adopting records the checkpoint
    // without reading it again.
    let checkpoint = match checkpoint_execution_metadata(&snapshot_dir.to_string_lossy()) {
        Ok(checkpoint) => checkpoint,
        Err(_) if !upgrade_marked()? => return Ok(()),
        Err(error) => {
            let message = format!(
                "read the environment of the checkpoint under {}: {error}",
                snapshot_dir.display()
            );
            return Err(match error {
                RuntimeArtifactReadError::Read { .. } => Status::unavailable(message),
                _ => Status::failed_precondition(message),
            });
        }
    };
    let Some(row_environment) = row_execution.and_then(|e| e.environment()) else {
        return Ok(());
    };
    match checkpoint.execution().environment() {
        Some(producer) if producer != row_environment && upgrade_marked()? => {
            Err(Status::failed_precondition(format!(
                "{RESTORE_UPGRADE_SUPERSEDED_CHECKPOINT}: {} was produced by {producer}, \
                 and the row binds {row_environment}",
                snapshot_dir.display()
            )))
        }
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests;
