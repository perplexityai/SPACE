//! Failure handling for a suspended restore that upgrades its execution
//! environment.
//!
//! An upgrading restore boots a suspended sandbox on a newer execution
//! environment from its retained disk, dropping the old environment's memory
//! snapshot. When that activation fails, the ordinary restore compensation
//! returns the row to `suspended`, and three restore failure codes then let
//! quarantine recovery retry the restore automatically. Neither is safe for an
//! upgrade: a retry on the new environment can fail the same way again, and the
//! suspend checkpoint the old environment wrote is the only remaining copy of
//! the sandbox's disk. This helper holds the failed upgrade for an operator
//! instead, keeping that checkpoint and its local artifact registration.
#![cfg_attr(
    not(test),
    expect(dead_code, reason = "restore activation adopts it in a later change")
)]

use pplx_space_accounts::JobId;
use pplx_space_sandbox_model::{
    SandboxActivationAttemptId, SandboxCleanupEpisodeId, SandboxQuarantineReasonCode,
};
use tonic::Status;

use crate::db::{CleanupCompletion, CleanupEpisode, CleanupEpisodeRequestOutcome};
use crate::node_state_sync::mark_sandbox_dirty;
use crate::service::activation_support::ActivationFailureStage;

#[cfg(test)]
mod tests;

/// A failed upgrading restore, as its activation observed it.
#[derive(Clone, Debug)]
pub(super) struct RestoreUpgradeFailure<'a> {
    pub(super) stage: ActivationFailureStage,
    pub(super) activation_attempt_id: Option<SandboxActivationAttemptId>,
    pub(super) detail: &'a str,
}

/// What [`quarantine_failed_restore_upgrade`] did to the row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum RestoreUpgradeQuarantine {
    /// The row is quarantined for an operator with its suspend checkpoint.
    Quarantined,
    /// The cleanup episode isn't current any more, so another owner moved the
    /// row and nothing changed.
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

/// Quarantine a failed upgrading restore and keep its suspend checkpoint.
///
/// The caller has torn the new environment's runtime down. `cleanup_id` is
/// the episode the activation armed, which completes to `suspended` and keeps
/// its filesystem. Under one hold of the database lock, this requests that
/// episode with [`restore_upgrade_failure_reason_code`] and quarantines the
/// row in place of running its cleanup, so the cleanup executor never sees a
/// requested episode it could compensate back to `suspended`. The caller
/// mustn't request or schedule the episode's cleanup itself. The row moves to
/// `quarantined` with operator attention as its next action, the episode is
/// retired, and the row's local artifact stays registered. Nothing on disk is
/// touched.
///
/// The result only says what happened to this row. It isn't the signal that
/// an upgrade failed: the caller already holds `failure`, and must raise any
/// wider response to it whatever this returns, including an error or
/// `Superseded`.
///
/// An episode another failure already requested is quarantined only when its
/// recorded reason has no automatic recovery policy. That one, or an episode
/// that wouldn't keep the filesystem, is refused without changing any row.
pub(super) fn quarantine_failed_restore_upgrade(
    db: &crate::db::SharedConnection,
    sandbox_id: &str,
    cleanup_id: SandboxCleanupEpisodeId,
    failure: &RestoreUpgradeFailure<'_>,
    job_id: Option<&JobId>,
) -> Result<RestoreUpgradeQuarantine, Status> {
    let quarantined = {
        let conn = db
            .lock()
            .map_err(|_| Status::internal("sandbox database mutex poisoned"))?;
        let Some(episode) = current_episode(&conn, sandbox_id, cleanup_id)? else {
            return Ok(RestoreUpgradeQuarantine::Superseded);
        };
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
        let evidence = restore_upgrade_evidence(failure);
        let requested = crate::db::request_cleanup_episode(
            &conn,
            sandbox_id,
            cleanup_id,
            restore_upgrade_failure_reason_code(failure.stage),
            &evidence,
        )
        .map_err(|e| Status::internal(format!("request restore upgrade cleanup: {e}")))?;
        if requested == CleanupEpisodeRequestOutcome::Superseded {
            return Ok(RestoreUpgradeQuarantine::Superseded);
        }
        crate::db::quarantine_cleanup_episode_for_job(
            &conn, sandbox_id, cleanup_id, &evidence, job_id,
        )
        .map_err(|e| Status::internal(format!("quarantine failed restore upgrade: {e}")))?
    };
    if !quarantined {
        return Ok(RestoreUpgradeQuarantine::Superseded);
    }
    mark_sandbox_dirty(db, sandbox_id);
    Ok(RestoreUpgradeQuarantine::Quarantined)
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

fn restore_upgrade_evidence(failure: &RestoreUpgradeFailure<'_>) -> String {
    let attempt = failure
        .activation_attempt_id
        .map_or_else(|| "none".to_owned(), |id| id.to_string());
    format!(
        "restore upgrade failed at {:?} (activation attempt {attempt}): {}; \
         the suspend checkpoint is retained for operator repair",
        failure.stage, failure.detail,
    )
}
