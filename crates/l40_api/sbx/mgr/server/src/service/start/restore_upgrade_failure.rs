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
    /// An earlier failure already requested the cleanup episode, and whoever
    /// requested it runs it. The row keeps that request's reason and message,
    /// not this failure's evidence, and the caller mustn't schedule it again.
    /// This doesn't vouch for that earlier request: it never ran these checks.
    AlreadyCompensating,
    /// The row is quarantined for an operator with its checkpoint.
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

/// Settle a failed upgrading restore, keeping its suspend checkpoint.
///
/// `cleanup_id` is the episode the activation armed, which completes to
/// `suspended` and keeps its filesystem. Under one hold of the database lock,
/// this checks that the failed attempt still owns the row, that the row's
/// registered full suspend artifact is `failure.checkpoint`, and that the
/// canonical suspend snapshot under `cache_dir` validates as that artifact,
/// then requests the episode with [`restore_upgrade_failure_reason_code`]. With every check and all of
/// `evidence` confirmed, the caller runs that cleanup as usual, unless the
/// result is [`RestoreUpgradeResolution::AlreadyCompensating`]. Otherwise
/// this quarantines the row in its place, before the cleanup executor can see
/// the request, and the caller mustn't schedule it. Nothing on disk is touched.
///
/// The result only says what happened to this row. It isn't the signal that
/// an upgrade failed: the caller already holds `failure`, and must raise any
/// wider response to it whatever this returns, including an error or
/// `Superseded`.
///
/// An episode another failure already requested is settled only when its
/// recorded reason has no automatic recovery policy. That one, an episode
/// that wouldn't keep the filesystem, or a sandbox with an unretired runtime
/// upgrade, is refused without changing any row: a runtime upgrade's own
/// rollback owns its failed boot.
///
/// The caller:
/// - holds the sandbox's artifact lock across the call, and gathers
///   `verdicts` for the sandbox's cache directory under it, so the snapshot
///   can't change between validation and the row write. A retained source
///   without a verdict doesn't validate, which holds the row;
/// - attempts keep-filesystem teardown of the new runtime first, and passes
///   `new_runtime_gone: Unknown` when it didn't finish. A held row keeps the
///   checkpoint pinned, but nothing here proves the disk is quiescent;
/// - disarms its activation cleanup guard before calling, so an error here
///   isn't followed by an ordinary request with the stage's own code;
/// - owns `job_id` on every result but `Quarantined`, the only one that
///   finishes it.
///
/// Wiring has two preconditions this helper can't enforce. Startup recovery
/// must tell an interrupted upgrade from an ordinary restore: today it
/// requests an interrupted activation's armed episode as ordinary cleanup,
/// and completion returns the row to `suspended` on its registered artifact
/// alone. And nothing may request the episode before this call, since a
/// request the cleanup executor already admitted can complete to `suspended`
/// first, leaving this call `Superseded`, and quarantining doesn't recall
/// work it already dispatched.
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
        if episode.completion != CleanupCompletion::MarkSuspended || !episode.keep_filesystem {
            return Err(Status::failed_precondition(format!(
                "restore upgrade cleanup completes to {} with keep_filesystem={}, \
                 which doesn't keep the suspend checkpoint",
                episode.completion, episode.keep_filesystem,
            )));
        }
        if let Some(code) = episode.quarantine_reason_code
            && code.automatic_recovery_policy().is_some()
        {
            return Err(Status::failed_precondition(format!(
                "restore upgrade cleanup was already requested with {}, \
                 which quarantine recovery retries automatically",
                code.as_str(),
            )));
        }
        if let Some(operation_id) = crate::db::read::unretired_runtime_upgrade(&conn, sandbox_id)
            .map_err(|e| Status::internal(format!("read restore upgrade fence: {e}")))?
        {
            return Err(Status::failed_precondition(format!(
                "runtime upgrade {operation_id} hasn't retired, and its rollback owns the failure"
            )));
        }
        let mut unsafe_reasons = caller_unsafe_reasons(evidence);
        if !checkpoint_registered(&conn, sandbox_id, failure.checkpoint)? {
            unsafe_reasons.push("the row's checkpoint isn't the one the restore started from");
        }
        // Read under the database lock so the files and the row are judged
        // together; the caller's artifact lock keeps the files still.
        if !snapshot_is_checkpoint(cache_dir, sandbox_id, failure.checkpoint, verdicts) {
            unsafe_reasons.push("the checkpoint's suspend snapshot doesn't validate on disk");
        }
        let evidence_text =
            restore_upgrade_evidence(failure, &unsafe_reasons, episode.quarantine_reason_code);
        let reason_code = restore_upgrade_failure_reason_code(failure.stage);
        if unsafe_reasons.is_empty() {
            let requested = crate::db::request_cleanup_episode(
                &conn,
                sandbox_id,
                cleanup_id,
                reason_code,
                &evidence_text,
            )
            .map_err(|e| Status::internal(format!("request restore upgrade cleanup: {e}")))?;
            match requested {
                CleanupEpisodeRequestOutcome::Requested => RestoreUpgradeResolution::Compensating,
                CleanupEpisodeRequestOutcome::AlreadyRequested => {
                    RestoreUpgradeResolution::AlreadyCompensating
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

fn caller_unsafe_reasons(evidence: RestoreUpgradeEvidence) -> Vec<&'static str> {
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
    .map(|(_, reason)| reason)
    .collect()
}

/// Whether the row's current artifact is `checkpoint`, registered as the
/// full suspend artifact a restore boots from.
fn checkpoint_registered(
    conn: &crate::db::Connection,
    sandbox_id: &str,
    checkpoint: LocalArtifactId,
) -> Result<bool, Status> {
    let read = |e| Status::internal(format!("read restore upgrade checkpoint: {e}"));
    let Some(row) = crate::db::read::sandbox(conn, sandbox_id).map_err(read)? else {
        return Ok(false);
    };
    if row.current_local_artifact_id != Some(checkpoint)
        || row.current_local_artifact_kind != Some(ArtifactKind::Full)
        || row.current_local_artifact_origin != Some(ArtifactOrigin::Suspend)
    {
        return Ok(false);
    }
    let artifact =
        crate::db::read::local_artifact(conn, crate::db::read::LocalArtifactKey::Id(checkpoint))
            .map_err(read)?;
    Ok(artifact.is_some_and(|artifact| {
        artifact.sandbox_id == sandbox_id
            && artifact.artifact_kind == ArtifactKind::Full
            && artifact.artifact_origin == ArtifactOrigin::Suspend
    }))
}

/// Whether the canonical suspend snapshot validates as `checkpoint`. The
/// encrypted same-node layout isn't canonical, so it doesn't.
fn snapshot_is_checkpoint(
    cache_dir: &Path,
    sandbox_id: &str,
    checkpoint: LocalArtifactId,
    verdicts: &RetainedSourceVerdicts,
) -> bool {
    sandbox_id.parse::<SandboxId>().is_ok_and(|sandbox_id| {
        validate_canonical_suspend_snapshot_for_recovery(cache_dir, sandbox_id, verdicts)
            .is_ok_and(|artifact| artifact.local_artifact_id == checkpoint)
    })
}

fn restore_upgrade_evidence(
    failure: &RestoreUpgradeFailure<'_>,
    unsafe_reasons: &[&str],
    earlier_reason: Option<SandboxQuarantineReasonCode>,
) -> String {
    let attempt = failure
        .activation_attempt_id
        .map_or_else(|| "none".to_owned(), |id| id.to_string());
    let disposition = if unsafe_reasons.is_empty() {
        "returning to suspended with the checkpoint".to_owned()
    } else {
        format!(
            "the checkpoint is retained for operator repair because {}",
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
