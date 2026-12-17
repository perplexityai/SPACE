//! Failure handling for a suspended restore that upgrades its execution
//! environment.
//!
//! An upgrading restore boots a suspended sandbox on a newer execution
//! environment from its retained disk, dropping the old environment's memory
//! snapshot. When that activation fails, the sandbox may go back to
//! `suspended` through ordinary compensation only when it's locally safe: the
//! new environment's runtime is gone, the suspend checkpoint the old
//! environment wrote is intact, the attempt never wrote to that checkpoint,
//! and the failed attempt still owns the row. Otherwise the row is held in
//! quarantine for an operator with the checkpoint kept. Neither path rolls
//! back or retries the upgrade, and three restore failure codes that let
//! quarantine recovery retry an ordinary restore are never recorded for one.
#![cfg_attr(
    not(test),
    expect(dead_code, reason = "restore activation adopts it in a later change")
)]

use std::path::Path;

use pplx_space_accounts::JobId;
use pplx_space_sandbox_model::{
    SandboxActivationAttemptId, SandboxCleanupEpisodeId, SandboxId, SandboxQuarantineReasonCode,
};
use pplx_space_snapshot_model::{ArtifactKind, ArtifactOrigin, LocalArtifactId};
use tonic::Status;

use crate::db::{CleanupCompletion, CleanupEpisode, CleanupEpisodeRequestOutcome};
use crate::node_state_sync::mark_sandbox_dirty;
use crate::retained_source::RetainedSourceVerdicts;
use crate::service::activation_support::ActivationFailureStage;
use crate::service::suspend_snapshot_publication::validate_canonical_suspend_snapshot_for_recovery;

#[cfg(test)]
mod tests;

/// Opens the evidence a failed upgrade persists in the row's failure reason,
/// and in a held row's quarantine reason message. Its reason codes are shared
/// with ordinary activation failures.
pub(super) const RESTORE_UPGRADE_FAILURE_EVIDENCE: &str = "restore upgrade failed";

/// Whether the caller confirmed a fact this module can't observe itself.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) enum Verified {
    Yes,
    #[default]
    Unknown,
}

/// What the failed activation confirmed about the node. Anything left
/// `Unknown` holds the row for an operator.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct RestoreUpgradeEvidence {
    /// The new environment's microVM and its sidecars are torn down.
    pub(super) new_runtime_gone: Verified,
    /// The attempt wrote only to a disposable copy-on-write layer over the
    /// checkpoint's disk, and that layer is discarded.
    pub(super) attempt_isolated: Verified,
    /// The row still binds the old execution environment the checkpoint
    /// needs, so a later restore boots it unchanged.
    pub(super) old_binding_intact: Verified,
}

/// A failed upgrading restore, as its activation observed it.
#[derive(Clone, Debug)]
pub(super) struct RestoreUpgradeFailure<'a> {
    pub(super) stage: ActivationFailureStage,
    pub(super) activation_attempt_id: Option<SandboxActivationAttemptId>,
    /// The suspend checkpoint the restore started from.
    pub(super) checkpoint: LocalArtifactId,
    pub(super) detail: &'a str,
}

/// What [`resolve_failed_restore_upgrade`] did to the row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum RestoreUpgradeResolution {
    /// The cleanup episode is requested, and running it returns the row to
    /// `suspended` with its checkpoint. The caller dispatches it with
    /// `schedule_async_cleanup` itself: `schedule_activation_cleanup` would
    /// find the episode already requested and dispatch nothing.
    Compensating,
    /// Something else, such as an earlier failure or startup recovery,
    /// already requested the episode, which completes by quarantine. Whoever
    /// requested it runs it; the row keeps that request's reason and message,
    /// and the caller mustn't schedule it again or quarantine it in its place.
    AlreadyQuarantining,
    /// The row is quarantined for an operator, keeping whatever checkpoint
    /// pin it has, which is `failure.checkpoint` only when the row still
    /// registers it.
    Quarantined,
    /// Another episode or attempt owns the row, so nothing changed.
    Superseded,
}

/// The cleanup reason an upgrading restore records for `stage`.
///
/// It's the stage's own code when that code has no automatic recovery
/// policy. Otherwise it's `RestoreActivationInterrupted`, which has none, so
/// quarantine recovery never retries the upgrade.
pub(super) fn restore_upgrade_failure_reason_code(
    stage: ActivationFailureStage,
) -> SandboxQuarantineReasonCode {
    let code = stage.reason_code();
    if code.automatic_recovery_policy().is_none() {
        code
    } else {
        SandboxQuarantineReasonCode::RestoreActivationInterrupted
    }
}

/// Whether the guard may request ordinary cleanup after `error`: only after a
/// refusal, which changes no rows before any safety fact is judged.
pub(crate) fn error_allows_ordinary_cleanup(error: &Status) -> bool {
    error.code() == tonic::Code::FailedPrecondition
}

/// Settle a failed upgrading restore, keeping its suspend checkpoint.
///
/// `cleanup_id` is the episode the activation armed as a restore upgrade's,
/// which keeps its filesystem and quarantines the row unless this call
/// re-arms it to complete as `suspended`. This first validates the canonical
/// suspend snapshot under `cache_dir`, without the database lock. Then, under
/// one hold of that lock, it checks that the failed attempt still owns the
/// row, that the row's registered full suspend artifact is
/// `failure.checkpoint`, and that the snapshot is that artifact with the
/// row's encryption and, when encrypted, the row's template. It then re-arms
/// and requests the episode with [`restore_upgrade_failure_reason_code`] in
/// one transaction. With every check and all of `evidence` confirmed, the
/// result is [`RestoreUpgradeResolution::Compensating`], and the caller
/// dispatches the cleanup as that variant says. Otherwise this quarantines
/// the row in its place, before the cleanup executor can see the request, and
/// the caller mustn't schedule it. Nothing on disk is touched.
///
/// The result only says what happened to this row. It isn't the signal that
/// an upgrade failed: the caller already holds `failure`, and must raise any
/// wider response to it whatever this returns, including an error or
/// `Superseded`.
///
/// An episode that isn't a restore upgrade's quarantine-armed one, including
/// an ordinary restore's even once requested, or a sandbox with an unretired
/// runtime upgrade, is refused without changing any row. A runtime upgrade's
/// boot (`StartAdmission::runtime_upgrade`) must never be routed here: the
/// upgrade is still fencing it or retiring its checkpoint, and waits for the
/// boot's own ordinary cleanup to settle the row, so that refusal is
/// defensive.
///
/// The caller:
/// - holds the sandbox's artifact lock across the call, and gathers
///   `verdicts` for the sandbox's cache directory under it, so the snapshot
///   can't change between validation and the row write. A retained source
///   the snapshot needs that has no verdict doesn't validate, which holds the
///   row. So does any validation error, including an inconclusive one, and
///   the error is recorded in the evidence;
/// - runs it on a blocking thread when async, since it reads the disk and
///   takes the database mutex;
/// - attempts keep-filesystem teardown of the new runtime first, and passes
///   `new_runtime_gone: Unknown` when it didn't finish. A held row keeps the
///   checkpoint pin it finds, but nothing here proves the disk is quiescent;
/// - keeps its activation cleanup guard armed across the call, and on `Ok`
///   completes it as a handled failure. On an error,
///   [`error_allows_ordinary_cleanup`] decides. A refusal is made before any
///   safety fact is judged, for an episode this helper doesn't settle, so the
///   caller lets the guard request it with its interrupted reason code. Any
///   other error may have rolled back a decision to hold the row, and the
///   guard's ordinary cleanup would return it to `suspended` without these
///   checks. So the caller completes the guard as a handled failure instead,
///   leaving the episode armed and unrequested, which nothing compensates at
///   runtime, and reports it;
/// - owns `job_id` on every result but `Quarantined`, the only one that
///   finishes it.
///
/// Anything else that requests the episode first, such as startup recovery
/// after a restart, requests the quarantine it was armed with, never a
/// return to `suspended`; the store also clamps that request's reason to one
/// without an automatic recovery policy. This call then reports
/// [`RestoreUpgradeResolution::AlreadyQuarantining`] and changes nothing,
/// whatever `evidence` says, since the cleanup executor may already own it.
///
/// Wiring has a precondition this helper can't enforce: the activation must
/// claim the row with `ActivationRouteAdmission::restore_upgrade`, or its
/// episode completes to `suspended` and this refuses it. No caller sets that
/// flag yet.
#[expect(
    clippy::too_many_arguments,
    reason = "each argument is an independent input the activation's failure path already holds"
)]
pub(super) fn resolve_failed_restore_upgrade(
    db: &crate::db::SharedConnection,
    cache_dir: &Path,
    sandbox_id: &str,
    cleanup_id: SandboxCleanupEpisodeId,
    failure: &RestoreUpgradeFailure<'_>,
    evidence: RestoreUpgradeEvidence,
    verdicts: &RetainedSourceVerdicts,
    job_id: Option<&JobId>,
) -> Result<RestoreUpgradeResolution, Status> {
    // Read before taking the database mutex, which other writers share; the
    // caller's artifact lock keeps the files still until the row write.
    let snapshot = read_snapshot(cache_dir, sandbox_id, verdicts);
    let resolution = {
        let conn = db
            .lock()
            .map_err(|_| Status::internal("sandbox database mutex poisoned"))?;
        let Some(episode) = current_episode(&conn, sandbox_id, cleanup_id)? else {
            return Ok(RestoreUpgradeResolution::Superseded);
        };
        if episode.activation_attempt_id != failure.activation_attempt_id {
            return Ok(RestoreUpgradeResolution::Superseded);
        }
        // Only a restore-upgrade episode, which quarantines unless this call
        // re-arms it. A re-armed one completes to `suspended` like an
        // ordinary restore's, so it's refused too.
        if !episode.is_restore_upgrade_armed() {
            return Err(Status::failed_precondition(format!(
                "restore upgrade cleanup completes to {} with keep_filesystem={}, \
                 which isn't a restore upgrade's quarantine-armed episode",
                episode.completion, episode.keep_filesystem,
            )));
        }
        // Its request's reason was clamped, and it completes by quarantine.
        if episode.requested_at.is_some() {
            return Ok(RestoreUpgradeResolution::AlreadyQuarantining);
        }
        if let Some(operation_id) = crate::db::read::unretired_runtime_upgrade(&conn, sandbox_id)
            .map_err(|e| Status::internal(format!("read restore upgrade fence: {e}")))?
        {
            return Err(Status::failed_precondition(format!(
                "runtime upgrade {operation_id} is still fencing the sandbox or retiring its \
                 checkpoint, and its boot's own cleanup settles the row"
            )));
        }
        let mut unsafe_reasons = caller_unsafe_reasons(evidence);
        let row = registered_checkpoint_row(&conn, sandbox_id, failure.checkpoint)?;
        if row.is_none() {
            unsafe_reasons
                .push("the row's checkpoint isn't the one the restore started from".to_owned());
        }
        unsafe_reasons.extend(snapshot_mismatch(
            &snapshot,
            failure.checkpoint,
            row.as_ref(),
        ));
        let evidence_text =
            restore_upgrade_evidence(failure, &unsafe_reasons, episode.quarantine_reason_code);
        let reason_code = restore_upgrade_failure_reason_code(failure.stage);
        if unsafe_reasons.is_empty() {
            let requested = crate::db::request_restore_upgrade_cleanup_episode(
                &conn,
                sandbox_id,
                cleanup_id,
                reason_code,
                &evidence_text,
            )
            .map_err(|e| Status::internal(format!("request restore upgrade cleanup: {e}")))?;
            match requested {
                CleanupEpisodeRequestOutcome::Requested => RestoreUpgradeResolution::Compensating,
                // Checked unrequested under this same lock.
                CleanupEpisodeRequestOutcome::AlreadyRequested => {
                    return Err(Status::internal(
                        "restore upgrade cleanup was requested under the database lock",
                    ));
                }
                CleanupEpisodeRequestOutcome::Superseded => RestoreUpgradeResolution::Superseded,
            }
        } else if crate::db::request_and_quarantine_cleanup_episode_for_job(
            &conn,
            sandbox_id,
            cleanup_id,
            reason_code,
            &evidence_text,
            job_id,
        )
        .map_err(|e| Status::internal(format!("quarantine failed restore upgrade: {e}")))?
        {
            // One transaction, so a restart never finds a requested
            // compensation recovery could run without these checks.
            RestoreUpgradeResolution::Quarantined
        } else {
            RestoreUpgradeResolution::Superseded
        }
    };
    if matches!(
        resolution,
        RestoreUpgradeResolution::Compensating | RestoreUpgradeResolution::Quarantined
    ) {
        mark_sandbox_dirty(db, sandbox_id);
    }
    Ok(resolution)
}

fn current_episode(
    conn: &crate::db::Connection,
    sandbox_id: &str,
    cleanup_id: SandboxCleanupEpisodeId,
) -> Result<Option<CleanupEpisode>, Status> {
    Ok(crate::db::read::sandbox_view(conn, sandbox_id)
        .cleanup_episode()
        .strict()
        .map_err(|e| Status::internal(format!("read restore upgrade cleanup: {e}")))?
        .filter(|episode| episode.id == cleanup_id))
}

fn caller_unsafe_reasons(evidence: RestoreUpgradeEvidence) -> Vec<String> {
    let RestoreUpgradeEvidence {
        new_runtime_gone,
        attempt_isolated,
        old_binding_intact,
    } = evidence;
    [
        (
            new_runtime_gone,
            "the new environment's runtime isn't confirmed gone",
        ),
        (
            attempt_isolated,
            "the attempt isn't confirmed isolated from the checkpoint's disk",
        ),
        (
            old_binding_intact,
            "the old environment binding isn't confirmed intact",
        ),
    ]
    .into_iter()
    .filter(|(verified, _)| *verified != Verified::Yes)
    .map(|(_, reason)| reason.to_owned())
    .collect()
}

/// The row, when its current artifact is `checkpoint`, registered as the
/// full suspend artifact a restore boots from.
fn registered_checkpoint_row(
    conn: &crate::db::Connection,
    sandbox_id: &str,
    checkpoint: LocalArtifactId,
) -> Result<Option<crate::db::SandboxRow>, Status> {
    let read = |e| Status::internal(format!("read restore upgrade checkpoint: {e}"));
    let Some(row) = crate::db::read::sandbox(conn, sandbox_id).map_err(read)? else {
        return Ok(None);
    };
    if row.current_local_artifact_id != Some(checkpoint)
        || row.current_local_artifact_kind != Some(ArtifactKind::Full)
        || row.current_local_artifact_origin != Some(ArtifactOrigin::Suspend)
    {
        return Ok(None);
    }
    let artifact =
        crate::db::read::local_artifact(conn, crate::db::read::LocalArtifactKey::Id(checkpoint))
            .map_err(read)?;
    Ok(artifact
        .is_some_and(|artifact| {
            artifact.sandbox_id == sandbox_id
                && artifact.artifact_kind == ArtifactKind::Full
                && artifact.artifact_origin == ArtifactOrigin::Suspend
        })
        .then_some(row))
}

/// The canonical suspend snapshot as validated on disk.
struct SnapshotOnDisk {
    local_artifact_id: LocalArtifactId,
    encrypted: bool,
    template: Option<String>,
}

/// The canonical suspend snapshot, or why it doesn't validate. A layout with
/// only the encrypted `instance/` directory isn't canonical, so it doesn't.
fn read_snapshot(
    cache_dir: &Path,
    sandbox_id: &str,
    verdicts: &RetainedSourceVerdicts,
) -> Result<SnapshotOnDisk, String> {
    let sandbox_id = sandbox_id.parse::<SandboxId>().map_err(|e| e.to_string())?;
    let artifact =
        validate_canonical_suspend_snapshot_for_recovery(cache_dir, sandbox_id, verdicts)
            .map_err(|e| e.to_string())?;
    Ok(SnapshotOnDisk {
        local_artifact_id: artifact.local_artifact_id,
        encrypted: artifact.row.volume_encryption,
        template: artifact.row.template_hash.map(|hash| hash.to_string()),
    })
}

/// Why the snapshot on disk isn't `checkpoint` as `row` would restore it.
/// A row that doesn't register the checkpoint is held on its own.
fn snapshot_mismatch(
    snapshot: &Result<SnapshotOnDisk, String>,
    checkpoint: LocalArtifactId,
    row: Option<&crate::db::SandboxRow>,
) -> Option<String> {
    let snapshot = match snapshot {
        Ok(snapshot) => snapshot,
        Err(error) => {
            return Some(format!(
                "the checkpoint's suspend snapshot doesn't validate on disk: {error}"
            ));
        }
    };
    if snapshot.local_artifact_id != checkpoint {
        return Some(format!(
            "the suspend snapshot on disk is artifact {}, not the checkpoint",
            snapshot.local_artifact_id
        ));
    }
    row.and_then(|row| {
        layout_mismatch(
            snapshot.encrypted,
            snapshot.template.as_deref(),
            row.volume_encryption,
            row.template_hash.as_deref(),
        )
    })
}

/// Why a snapshot with this encryption and template can't restore a row with
/// these, as `runtime_upgrade::staged_disk` judges a pinned checkpoint. An
/// encrypted restore clones the row's template, so the snapshot's copy-on-
/// write layer must have been written over the same one.
fn layout_mismatch(
    snapshot_encrypted: bool,
    snapshot_template: Option<&str>,
    row_encrypted: bool,
    row_template: Option<&str>,
) -> Option<String> {
    if snapshot_encrypted != row_encrypted {
        return Some(format!(
            "the suspend snapshot's encryption is {snapshot_encrypted}, the row's {row_encrypted}"
        ));
    }
    (row_encrypted
        && !crate::rootfs_encryption::same_template_digest(snapshot_template, row_template))
    .then(|| {
        format!(
            "the suspend snapshot was written over template {}, the row names {}",
            snapshot_template.unwrap_or("<none>"),
            row_template.unwrap_or("<none>")
        )
    })
}

fn restore_upgrade_evidence(
    failure: &RestoreUpgradeFailure<'_>,
    unsafe_reasons: &[String],
    earlier_reason: Option<SandboxQuarantineReasonCode>,
) -> String {
    let attempt = failure
        .activation_attempt_id
        .map_or_else(|| "none".to_owned(), |id| id.to_string());
    let disposition = if unsafe_reasons.is_empty() {
        "returning to suspended with the checkpoint".to_owned()
    } else {
        format!(
            "the row's checkpoint pin is retained for operator repair because {}",
            unsafe_reasons.join(", and ")
        )
    };
    // An earlier request keeps its reason code, which may differ from the
    // stage's.
    let earlier = earlier_reason.map_or_else(String::new, |code| {
        format!("; the cleanup was already requested with {}", code.as_str())
    });
    format!(
        "{RESTORE_UPGRADE_FAILURE_EVIDENCE} at {:?} (activation attempt {attempt}, \
         checkpoint {}): {}; {disposition}{earlier}",
        failure.stage, failure.checkpoint, failure.detail,
    )
}
