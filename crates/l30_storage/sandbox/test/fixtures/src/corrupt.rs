//! Values no release writes, and rows no verb chain builds, kept because a
//! reader has a refusal, acceptance or decode-failure arm for them that the
//! test covers.
//!
//! Each function names the value or row and the arm that reads it. No
//! writer in any release stores these values, and no verb chain builds
//! these rows, so a test reaches the arm only by writing them itself.

use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use uuid::Uuid;

use crate::{DbError, Executor, wrote_a_row};

/// Store `cleanup_required` as `sandbox_id`'s lifecycle, through the
/// lifecycle triggers. Fails with `DbErrorKind::NotFound` when the row
/// doesn't exist.
///
/// `cleanup_required` is sandbox-manager's node-local cleanup status, not a
/// stored lifecycle: no control-plane writer in any release has stored it
/// (`pplx_space_sandbox_store`'s lifecycle module docs), and a row holding
/// it parses as an unknown lifecycle. Readers since the initial public
/// release still name it among the terminal values they skip, and the
/// orphaned-restore-pod classifier reads it through its `Unrecognized`
/// arm.
pub async fn node_local_cleanup_status_as_lifecycle(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandboxes SET lifecycle = 'cleanup_required' WHERE id = $1"
        ))
        .bind(sandbox_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Put a live restore lease under `token`, expiring 60 seconds from now, on
/// `sandbox_id`'s row. Fails with `DbErrorKind::NotFound` when the row
/// doesn't exist.
///
/// The row is a user restore rolled back to `suspended` whose active
/// execution keeps its dispatch fence, and this puts a live lease on it. No
/// verb chain builds that: every restore rollback clears the lease, since
/// the `sandboxes_clear_restore_lease` trigger keeps one only on a
/// `suspended` to `suspended` write, and a memory drop's seal
/// (`memory_drop::seal`) refuses the row, since its candidate excludes a
/// row with an active execution. Two arms read it: the
/// rolled-back restore takeover
/// (`restore_dispatch_fence::take_over_reverted_user_restore`) leaves a row
/// under a live lease alone, and the user restore's sealed-row refusal
/// reports a memory drop in progress.
pub async fn suspended_row_sealed_beside_its_active_execution(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    token: Uuid,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandboxes
                        SET restore_lease_expires_at = NOW() + INTERVAL '60 seconds',
                            restore_lease_token = $2
                      WHERE id = $1"
        ))
        .bind(sandbox_id)
        .bind(token)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Store the `started` evacuation marker on `sandbox_id`'s row, leaving its
/// lifecycle alone. Fails with `DbErrorKind::NotFound` when the row doesn't
/// exist.
///
/// The row is a user restore rolled back to `suspended` with its execution
/// left active. The drain marks a row only as it claims a resident for an
/// evacuation suspend (`drain::claim_evacuation_suspend`, which needs a
/// resident on a force-draining node), and the user restore claim
/// (`restore_lease::claim_user_restore`) clears the marker as it takes the
/// row, so no release marks a rolled-back user restore. The rolled-back
/// restore takeover (`restore_dispatch_fence::take_over_reverted_user_restore`)
/// reads it through its marked-row refusal, which leaves the row to the
/// evacuation.
pub async fn evacuation_marker_on_a_rolled_back_user_restore(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandboxes SET evacuation_restore_target = 'started' WHERE id = $1"
        ))
        .bind(sandbox_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move every execution of `sandbox_id` to generation 2, in place. Fails
/// with `DbErrorKind::NotFound` when the sandbox has no execution.
///
/// No writer changes an execution's generation: a replacement claims a new
/// execution under a new pod name, and so a new pod UID. The
/// local-backup-pending read's generation match, which alone refuses the
/// suspend handoff while the pod UID still matches, reads the row.
pub async fn execution_generation_rewritten_in_place(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions SET generation = 2 WHERE sandbox_id = $1"
        ))
        .bind(sandbox_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}
