//! The internal API's consumption of a node's activation-rollback receipts
//! during a node-state publication: the lock of the rows each receipt still
//! fences, and the retire of the execution whose activation the node rolled
//! back.
//!
//! The caller keeps the publication's transaction, the parse of each
//! candidate's stored text, the restore-retirement decision, and the
//! lifecycle convergence that follows each retire
//! ([`crate::quarantine::converge_activation_rollback`]).

use pplx_space_accounts::NodeId;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::{
    SandboxActivationAttemptId, SandboxCleanupEpisodeId, SandboxId, SandboxTransitionReceiptKind,
};
use pplx_space_sql_locator::sql;
use sqlx::types::{Json, JsonValue};

use crate::runtime_upgrade_dispatches::{GuardedWriteHandle, guard_tx::GuardTxOps};

/// One receipt [`lock_activation_rollback_candidates`] selected, with the
/// stored text the caller parses.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActivationRollbackCandidateRow {
    pub sandbox_id: SandboxId,
    pub receipt_id: SandboxCleanupEpisodeId,
    pub execution_generation: i64,
    pub activation_attempt_id: SandboxActivationAttemptId,
    /// The receipt's raw target state.
    pub target_state: String,
    /// The receipt's raw reason code.
    pub reason_code: String,
    /// The stored `sandboxes.lifecycle`, trimmed and lower-cased.
    pub prior_lifecycle: String,
    pub failure_message: Option<String>,
    /// The receipt's execution records a runtime upgrade and its claim
    /// targets the `stay_stopped_target_state` the caller passed: a
    /// stay-stopped runtime upgrade's execution.
    pub stay_stopped_upgrade: bool,
    /// The stored `sandboxes.command_ready_pending`: a create the caller
    /// stopped waiting for, whose guest nobody has reached yet.
    pub command_ready_pending: bool,
}

/// [`lock_activation_rollback_candidates`]'s statement.
const LOCK_ACTIVATION_ROLLBACK_CANDIDATES: &str = sql!(
    "SELECT s.id,
            input.transition_receipt_id,
            input.transition_receipt_execution_generation,
            input.transition_receipt_activation_attempt_id,
            input.transition_receipt_target_state,
            input.transition_receipt_reason_code,
            LOWER(TRIM(s.lifecycle)),
            input.failure_reason,
            COALESCE(
                execution.runtime_upgrade_operation_id IS NOT NULL
                    AND execution.activation_attempt_target_state = $4,
                FALSE
            ),
            s.command_ready_pending
       FROM sandboxes s
       JOIN jsonb_to_recordset($2::jsonb) AS input(
            sandbox_id UUID,
            published_lifecycle TEXT,
            transition_receipt_id UUID,
            transition_receipt_kind TEXT,
            transition_receipt_target_state TEXT,
            transition_receipt_execution_generation BIGINT,
            transition_receipt_reason_code TEXT,
            transition_receipt_recovery_policy TEXT,
            transition_receipt_activation_attempt_id UUID,
            failure_reason TEXT,
            current_local_artifact_id UUID,
            current_local_artifact_kind TEXT,
            current_local_artifact_origin TEXT,
            execution_generation BIGINT,
            pod_uid TEXT
       )
         ON input.sandbox_id = s.id
       JOIN sandbox_k8s_executions execution
         ON execution.sandbox_id = s.id
        AND execution.active
        AND execution.generation = input.transition_receipt_execution_generation
        AND execution.activation_attempt_id = input.transition_receipt_activation_attempt_id
      WHERE s.id = ANY($5::uuid[])
        AND s.active_node_id = $1
        AND input.transition_receipt_kind = $3
        AND input.published_lifecycle = input.transition_receipt_target_state
        AND input.transition_receipt_target_state IN ('created', 'stopped', 'suspended')
        AND LOWER(TRIM(s.lifecycle)) NOT IN (
            'quarantined', 'deleted', 'deleting'
        )
        AND (
            SELECT 1
              FROM sandbox_runtime_upgrade_dispatches d
             WHERE d.sandbox_id = s.id
               AND d.settled_at IS NULL
        ) IS NULL
      FOR UPDATE OF s, execution"
);

/// Lock, `FOR UPDATE OF s, execution`, each sandbox active on `node_id` and
/// its active execution, for the receipts in `rows` of `receipt_kind` whose
/// published lifecycle is their target (`created`, `stopped` or
/// `suspended`), whose execution generation and activation attempt are both
/// the active execution's, and whose sandbox's trimmed, lower-cased
/// lifecycle is not `quarantined`, `deleted` or `deleting`. Generation alone
/// is not a freshness fence: retries reuse it.
///
/// `rows` is a JSON array of transition-receipt records, in the shape of
/// [`crate::ingest::TRANSITION_RECEIPT_RECORD_COLUMNS`], which this
/// statement spells out: change them together. The lock lasts until the
/// caller's transaction ends. The caller must pass its open transaction.
pub async fn lock_activation_rollback_candidates<C>(
    conn: &mut C,
    node_id: NodeId,
    rows: JsonValue,
    receipt_kind: SandboxTransitionReceiptKind,
    stay_stopped_target_state: &str,
) -> Result<Vec<ActivationRollbackCandidateRow>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    type CandidateRow = (
        SandboxId,
        SandboxCleanupEpisodeId,
        i64,
        SandboxActivationAttemptId,
        String,
        String,
        String,
        Option<String>,
        bool,
        bool,
    );
    // Acquire `FOR UPDATE OF s, execution` in a separate statement before checking
    // unsettled dispatches so READ COMMITTED takes a fresh snapshot.
    let locked: Vec<SandboxId> = sqlx::query_scalar(sql!(
        "SELECT s.id
           FROM sandboxes s
           JOIN jsonb_to_recordset($2::jsonb) AS input(
                sandbox_id UUID,
                published_lifecycle TEXT,
                transition_receipt_kind TEXT,
                transition_receipt_target_state TEXT,
                transition_receipt_execution_generation BIGINT,
                transition_receipt_activation_attempt_id UUID
           )
             ON input.sandbox_id = s.id
           JOIN sandbox_k8s_executions execution
             ON execution.sandbox_id = s.id
            AND execution.active
            AND execution.generation = input.transition_receipt_execution_generation
            AND execution.activation_attempt_id = input.transition_receipt_activation_attempt_id
          WHERE s.active_node_id = $1
            AND input.transition_receipt_kind = $3
            AND input.published_lifecycle = input.transition_receipt_target_state
            AND input.transition_receipt_target_state IN ('created', 'stopped', 'suspended')
            AND LOWER(TRIM(s.lifecycle)) NOT IN ('quarantined', 'deleted', 'deleting')
          ORDER BY s.id
            FOR UPDATE OF s, execution"
    ))
    .bind(node_id)
    .bind(Json(&rows))
    .bind(receipt_kind.as_str())
    .fetch_all((&mut *conn).into_sqlx())
    .await?;
    if locked.is_empty() {
        return Ok(Vec::new());
    }
    let rows: Vec<CandidateRow> = sqlx::query_as(LOCK_ACTIVATION_ROLLBACK_CANDIDATES)
        .bind(node_id)
        .bind(Json(rows))
        .bind(receipt_kind.as_str())
        .bind(stay_stopped_target_state)
        .bind(&locked)
        .fetch_all(conn.into_sqlx())
        .await?;
    Ok(rows
        .into_iter()
        .map(
            |(
                sandbox_id,
                receipt_id,
                execution_generation,
                activation_attempt_id,
                target_state,
                reason_code,
                prior_lifecycle,
                failure_message,
                stay_stopped_upgrade,
                command_ready_pending,
            )| ActivationRollbackCandidateRow {
                sandbox_id,
                receipt_id,
                execution_generation,
                activation_attempt_id,
                target_state,
                reason_code,
                prior_lifecycle,
                failure_message,
                stay_stopped_upgrade,
                command_ready_pending,
            },
        )
        .collect())
}

/// Retire the active execution at `generation` holding
/// `activation_attempt_id` as `execution_state` (the caller's choice between
/// `replaced` and `suspended`). **Operation step**: the receipt's fence.
/// `false` when the active execution is no longer that generation and
/// attempt, and nothing changes.
pub async fn retire_rolled_back_execution(
    executor: impl GuardedWriteHandle,
    sandbox_id: SandboxId,
    generation: i64,
    execution_state: &str,
    activation_attempt_id: SandboxActivationAttemptId,
) -> Result<bool, DbError> {
    let mut tx = executor.begin_guard_tx().await?;
    let locked: Option<i32> = sqlx::query_scalar(sql!(
        "SELECT 1
           FROM sandboxes s
           JOIN sandbox_k8s_executions e ON e.sandbox_id = s.id
          WHERE s.id = $1
            AND e.generation = $2
            AND e.activation_attempt_id = $3
            AND e.active
            FOR NO KEY UPDATE OF s"
    ))
    .bind(sandbox_id)
    .bind(generation)
    .bind(activation_attempt_id)
    .fetch_optional(tx.as_sqlx())
    .await?;
    if locked.is_none() {
        tx.finish().await?;
        return Ok(false);
    }
    let retired = sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
                SET active = FALSE,
                    state = $3,
                    pod_ip = NULL,
                    terminated_at = COALESCE(terminated_at, NOW()),
                    updated_at = NOW()
              WHERE sandbox_id = $1
                AND generation = $2
                AND activation_attempt_id = $4
                AND active
                AND (
                    SELECT 1
                      FROM sandbox_runtime_upgrade_dispatches d
                     WHERE d.sandbox_id = sandbox_k8s_executions.sandbox_id
                       AND d.settled_at IS NULL
                ) IS NULL"
    ))
    .bind(sandbox_id)
    .bind(generation)
    .bind(execution_state)
    .bind(activation_attempt_id)
    .execute(tx.as_sqlx())
    .await?
    .rows_affected()
        > 0;
    tx.finish().await?;
    Ok(retired)
}

/// Record that a failed create's active execution, at `generation` holding
/// `activation_attempt_id`, never finished its first activation: `running`
/// goes back to `created`. **Observed projection**: the node reported it gave
/// the activation up.
///
/// The execution stays active so cleanup can find its pod, and kubelet can
/// boot that pod again. The transient lifecycle sweeper removes a live VM only
/// from a first activation that never finished
/// ([`super::list_failed_active_executions`]); one still marked `running` it
/// would try to repair, which an unplaced row refuses. Changes nothing when
/// the execution never reached `running`. The caller must pass the open
/// transaction that holds [`lock_activation_rollback_candidates`]'s locks.
pub async fn reopen_failed_create_activation<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    generation: i64,
    activation_attempt_id: SandboxActivationAttemptId,
) -> Result<(), DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET state = 'created',
                activation_attempt_expires_at = COALESCE(activation_attempt_expires_at, NOW()),
                updated_at = NOW()
          WHERE sandbox_id = $1
            AND generation = $2
            AND activation_attempt_id = $3
            AND active
            AND state = 'running'"
    ))
    .bind(sandbox_id)
    .bind(generation)
    .bind(activation_attempt_id)
    .execute(tx.into_sqlx())
    .await?;
    Ok(())
}

#[cfg(test)]
mod tests;
