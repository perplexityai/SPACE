//! Writes of `sandboxes` from the activation-rollback receipts a
//! `PublishNodeState` publication consumes, after its activation-completion
//! receipts: the rollback convergence, and the read that decides whether a
//! restore's rollback retires its execution. The caller owns the transaction,
//! the locking reads that select candidates, the executions it retires, and
//! the events it emits.

use std::sync::LazyLock;

use pplx_space_accounts::NodeId;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::{SandboxId, SandboxTransitionTargetState};
use pplx_space_sandbox_portability::{
    restore_retry_source_agreed, restore_retry_suspended_revert_agreed,
    restore_revert_forfeits_window_agreed,
};
use pplx_space_sql_locator::sql;

/// Converge a sandbox whose node rolled back an activation to the receipt's
/// `target_state`, unplaced, keeping the node as its `target_node_id` when it
/// has none. Returns `true` when the row converged. **Observed projection**:
/// the node reported it gave up the activation.
///
/// `clear_placement_changed_at` also clears `placement_changed_at`, as a
/// retired restore's revert does. When rolling a `restoring` row back toward
/// `suspended` would forfeit its pre-claim restore source window
/// ([`restore_revert_forfeits_source_window`]), `lifecycle` and
/// `lifecycle_changed_at` stay as stored and the restore lease pair is cleared
/// so the next wake retries against the original claim boundary. The write
/// re-checks that the row is still on `node_id` and outside the `quarantined`,
/// `deleted` and `deleting` lifecycles, compared exactly, and checks no
/// execution: the caller fences the receipt by first retiring the exact
/// execution generation and activation attempt it names, and its candidate
/// selection holds the row `FOR UPDATE` in the same transaction. The caller
/// treats `false` as lost ownership and rolls back. The caller must pass its
/// open transaction.
///
/// Receipt ingest doesn't call it for a failed create, which
/// [`fail_rolled_back_create`] handles. Older releases did, so rows they left
/// at `created` can still exist.
pub async fn converge_activation_rollback<C>(
    tx: &mut C,
    node_id: NodeId,
    sandbox_id: SandboxId,
    target_state: SandboxTransitionTargetState,
    clear_placement_changed_at: bool,
) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let keep = if target_state == SandboxTransitionTargetState::Suspended {
        let is_restoring: Option<bool> = sqlx::query_scalar(sql!(
            "SELECT COALESCE(LOWER(TRIM(lifecycle)) = 'restoring', FALSE)
               FROM sandboxes
              WHERE id = $1
                AND active_node_id = $2
                AND lifecycle NOT IN ('quarantined', 'deleted', 'deleting')
                AND (
                    SELECT 1
                      FROM sandbox_runtime_upgrade_dispatches d
                     WHERE d.sandbox_id = sandboxes.id
                       AND d.settled_at IS NULL
                ) IS NULL
              FOR UPDATE"
        ))
        .bind(sandbox_id)
        .bind(node_id)
        .fetch_optional((&mut *tx).into_sqlx())
        .await?;
        match is_restoring {
            None => return Ok(false),
            Some(false) => false,
            Some(true) => {
                static FORFEITS_CLEARING_QUERY: LazyLock<String> = LazyLock::new(|| {
                    let fw = restore_revert_forfeits_window_agreed("s", false);
                    sql!(format!("SELECT {fw} FROM sandboxes s WHERE s.id = $1").as_str())
                });
                static FORFEITS_RETAINING_QUERY: LazyLock<String> = LazyLock::new(|| {
                    let fw = restore_revert_forfeits_window_agreed("s", true);
                    sql!(format!("SELECT {fw} FROM sandboxes s WHERE s.id = $1").as_str())
                });
                let query = if clear_placement_changed_at {
                    FORFEITS_CLEARING_QUERY.as_str()
                } else {
                    FORFEITS_RETAINING_QUERY.as_str()
                };
                sqlx::query_scalar(sqlx::AssertSqlSafe(query))
                    .bind(sandbox_id)
                    .fetch_one((&mut *tx).into_sqlx())
                    .await?
            }
        }
    } else {
        false
    };
    let converged = sqlx::query(sql!(
        "UPDATE sandboxes
            SET lifecycle = CASE WHEN $5 THEN lifecycle ELSE $3 END,
                placement = 'unplaced',
                target_node_id = COALESCE(target_node_id, active_node_id),
                active_node_id = NULL,
                command_ready_pending = FALSE,
                lifecycle_changed_at = CASE WHEN $5 THEN lifecycle_changed_at ELSE NOW() END,
                placement_changed_at = CASE
                    WHEN $4 AND NOT (
                        $5
                        AND lifecycle_changed_at IS NOT NULL
                        AND placement_changed_at < lifecycle_changed_at
                    ) THEN NULL
                    ELSE placement_changed_at
                END,
                restore_lease_expires_at = CASE WHEN $5 THEN NULL ELSE restore_lease_expires_at END,
                restore_lease_token = CASE WHEN $5 THEN NULL ELSE restore_lease_token END
          WHERE id = $1
            AND active_node_id = $2
            AND lifecycle NOT IN ('quarantined', 'deleted', 'deleting')
            AND (
                SELECT 1
                  FROM sandbox_runtime_upgrade_dispatches d
                 WHERE d.sandbox_id = sandboxes.id
                   AND d.settled_at IS NULL
            ) IS NULL"
    ))
    .bind(sandbox_id)
    .bind(node_id)
    .bind(target_state.as_str())
    .bind(clear_placement_changed_at)
    .bind(keep)
    .execute(tx.into_sqlx())
    .await?;
    Ok(converged.rows_affected() == 1)
}

/// Fail a sandbox whose node gave up its create: nothing would move the row on
/// from `created`. Moves the row to `failed`, unplaced, keeping the node as its
/// `target_node_id` when it has none. Returns `true` when the row
/// failed. **Observed projection**: the node reported it gave up the
/// activation.
///
/// It guards the row as [`converge_activation_rollback`] does: still on
/// `node_id`, outside the `quarantined`, `deleted` and `deleting` lifecycles,
/// with no unsettled runtime-upgrade dispatch. Fencing the receipt's exact
/// execution belongs to the caller, whose
/// [`crate::k8s_executions::quarantine_rollback::lock_activation_rollback_candidates`]
/// selection holds the row and its active execution `FOR UPDATE` in the same
/// transaction. That execution must stay active: cleanup of a `failed` row
/// finds the pod through it. `false` when the row no longer matches, and
/// nothing changes. The caller must pass its open transaction.
pub async fn fail_rolled_back_create<C>(
    tx: &mut C,
    node_id: NodeId,
    sandbox_id: SandboxId,
) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let failed = sqlx::query(sql!(
        "UPDATE sandboxes
            SET lifecycle = 'failed',
                placement = 'unplaced',
                target_node_id = COALESCE(target_node_id, active_node_id),
                active_node_id = NULL,
                command_ready_pending = FALSE,
                lifecycle_changed_at = NOW()
          WHERE id = $1
            AND active_node_id = $2
            AND lifecycle NOT IN ('quarantined', 'deleted', 'deleting')
            AND (
                SELECT 1
                  FROM sandbox_runtime_upgrade_dispatches d
                 WHERE d.sandbox_id = sandboxes.id
                   AND d.settled_at IS NULL
            ) IS NULL"
    ))
    .bind(sandbox_id)
    .bind(node_id)
    .execute(tx.into_sqlx())
    .await?;
    Ok(failed.rows_affected() == 1)
}

/// Whether a rollback of a `restoring` row to `suspended` may retire
/// `generation`'s execution as `replaced`: not an evacuation restore, the
/// restore created the execution, and both timestamp-ordered (`K8sStore`
/// `suspend_restore_storage_uri`) and capture-ordered restore selection agree a
/// restorable source exists either once `suspended` or, when the rollback keeps
/// `lifecycle = 'restoring'` ([`restore_revert_forfeits_source_window`]), in
/// the pre-claim retry window. Reads only.
///
/// Read before the rollback converges the lifecycle, so `lifecycle_changed_at`
/// still names the transition into the restore the node rolled back. The
/// caller's candidate select already holds the sandbox row `FOR UPDATE`, and
/// this separate statement reads the snapshots and executions as of after
/// that lock.
pub async fn rollback_restore_retirable(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    generation: i64,
) -> Result<bool, DbError> {
    static QUERY: LazyLock<String> = LazyLock::new(|| {
        let susp_proven = restore_retry_suspended_revert_agreed("s", false);
        let forfeits_window = restore_revert_forfeits_window_agreed("s", false);
        let retry_proven = restore_retry_source_agreed("s");
        sql!(
            format!(
                "SELECT s.evacuation_restore_target IS NULL
                    AND EXISTS (
                        SELECT 1
                          FROM sandbox_k8s_executions e
                         WHERE e.sandbox_id = s.id
                           AND e.generation = $2
                           AND e.created_at >= s.lifecycle_changed_at
                    )
                    AND ({susp_proven} OR ({retry_proven} AND {forfeits_window}))
               FROM sandboxes s
              WHERE s.id = $1"
            )
            .as_str()
        )
    });
    Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(QUERY.as_str()))
        .bind(sandbox_id)
        .bind(generation)
        .fetch_one(executor.into_sqlx())
        .await?)
}
