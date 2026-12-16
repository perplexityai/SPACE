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

use crate::db::CleanupCompletion;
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

/// The cleanup reason an upgrading restore requests for `stage`.
///
/// It's the stage's own code when that code never recovers automatically.
/// Otherwise it's `RestoreActivationInterrupted`, the code a restart records
/// for an interrupted restore, which also requires an operator.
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
/// The caller has torn the new environment's runtime down and requested
/// `cleanup_id` with [`restore_upgrade_failure_reason_code`], so the row is
/// cleanup-owned with an episode that would complete to `suspended` and keep
/// its filesystem. This replaces running that cleanup: the row moves to
/// `quarantined` with operator attention as its next action, the episode is
/// retired, and the row's local artifact stays registered. Nothing on disk is
/// touched.
///
/// Refuses an episode that wouldn't keep the filesystem, or one whose recorded
/// reason recovers automatically, without changing any row.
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
        let Some(episode) = crate::db::read::sandbox_view(&conn, sandbox_id)
            .cleanup_episode()
            .strict()
            .map_err(|e| Status::internal(format!("read restore upgrade cleanup: {e}")))?
            .filter(|episode| episode.id == cleanup_id)
        else {
            return Ok(RestoreUpgradeQuarantine::Superseded);
        };
        if episode.completion != CleanupCompletion::MarkSuspended || !episode.keep_filesystem {
            return Err(Status::failed_precondition(format!(
                "restore upgrade cleanup completes to {} with keep_filesystem={}, \
                 which doesn't keep the suspend checkpoint",
                episode.completion, episode.keep_filesystem,
            )));
        }
        match episode.quarantine_reason_code {
            Some(code) if code.automatic_recovery_policy().is_none() => {}
            code => {
                return Err(Status::failed_precondition(format!(
                    "restore upgrade cleanup records {code:?}, \
                     which doesn't hold the sandbox for an operator"
                )));
            }
        }
        crate::db::quarantine_cleanup_episode_for_job(
            &conn,
            sandbox_id,
            cleanup_id,
            &restore_upgrade_evidence(failure),
            job_id,
        )
        .map_err(|e| Status::internal(format!("quarantine failed restore upgrade: {e}")))?
    };
    if !quarantined {
        return Ok(RestoreUpgradeQuarantine::Superseded);
    }
    mark_sandbox_dirty(db, sandbox_id);
    Ok(RestoreUpgradeQuarantine::Quarantined)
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
