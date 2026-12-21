//! Writes the Kubernetes suspend flow makes to `sandboxes`: claiming a
//! suspend, recording its committed artifact, and finalizing the suspended
//! row, including the missing-pod finalization from the current snapshot.
//!
//! Also the sandbox row lock the pod retirement takes on a row that still
//! carries the committed suspend artifact
//! ([`lock_committed_artifact`]); the suspend commit's id-only lock is
//! [`crate::row_locks::lock_id`].
//!
//! The caller keeps everything around them: the execution row locks
//! (`SELECT ... FOR UPDATE` on `sandbox_k8s_executions`), the transactions
//! the locks last for, the execution-row writes beside each step, and the
//! claimed warm-pool slot delete. Every write runs on the executor its
//! caller passes, so it composes into the caller's transaction when there
//! is one; the lock runs on the caller's open transaction.

use pplx_space_k8s_ids::PodUid;
use pplx_space_sandbox_model::{ExecutionGeneration, SandboxId, SandboxLifecycle};
use pplx_space_snapshot_model::{ArtifactKind, ArtifactOrigin, LocalArtifactId};

use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sql_locator::sql;

use crate::runtime_upgrade_dispatches::{GuardedWriteHandle, guard_tx::GuardTxOps};

/// Lock the sandbox row `FOR UPDATE` until the caller's transaction ends,
/// while it is `suspending` or `suspended` with `artifact_id` of
/// `artifact_kind` as its current local `suspend` artifact. Returns the
/// row's lifecycle as stored, or `None` when the row doesn't match. A row
/// that already fails the guard when the statement reads it is not locked;
/// under READ COMMITTED, one that a concurrent writer moves off the guard
/// while the statement waits for its lock can stay locked until the
/// transaction ends. The caller must pass its open transaction.
pub async fn lock_committed_artifact<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    artifact_id: LocalArtifactId,
    artifact_kind: ArtifactKind,
) -> Result<Option<String>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    Ok(sqlx::query_scalar::<_, String>(sql!(
        "SELECT lifecycle
              FROM sandboxes
              WHERE id = $1
                AND lifecycle IN ('suspending', 'suspended')
                AND current_local_artifact_id = $2
                AND current_local_artifact_kind = $3
                AND current_local_artifact_origin = $4
              FOR UPDATE"
    ))
    .bind(sandbox_id)
    .bind(artifact_id.as_uuid())
    .bind(artifact_kind.as_str())
    .bind(ArtifactOrigin::Suspend.as_str())
    .fetch_optional(tx.into_sqlx())
    .await?)
}

/// **Operation step.** Claim the suspend of the execution at `generation`
/// tracking `pod_uid`: flip the row from `previous` to `suspending` while
/// that execution is still the active `running` one and no active migration
/// claim owns the sandbox. Returns whether the row flipped.
///
/// Locks `sandboxes` in a separate statement before the guarded `UPDATE` so
/// `READ COMMITTED` takes a fresh snapshot for the active-migration-claim
/// check when racing with concurrent migration claim enrollment.
///
/// The caller tries each lifecycle a suspend may start from (`started`,
/// `paused`) in turn; a zero-row match means another writer won, a migration
/// claim owns the sandbox, or the execution moved on.
pub async fn claim(
    executor: impl GuardedWriteHandle,
    sandbox_id: SandboxId,
    generation: ExecutionGeneration,
    pod_uid: &PodUid,
    previous: SandboxLifecycle,
) -> Result<bool, DbError> {
    let mut tx = executor.begin_guard_tx().await?;
    let read_committed: bool = sqlx::query_scalar(sql!(
        "SELECT current_setting('transaction_isolation') = 'read committed'"
    ))
    .fetch_one(tx.as_sqlx())
    .await?;
    if !read_committed {
        return Err(DbError::from(sqlx::Error::InvalidArgument(
            "suspend::claim requires a READ COMMITTED transaction".to_owned(),
        )));
    }
    let locked: Option<i32> = sqlx::query_scalar(sql!(
        "SELECT 1
           FROM sandboxes
          WHERE id = $1
            AND lifecycle = $2
            FOR UPDATE"
    ))
    .bind(sandbox_id.as_uuid())
    .bind(previous.as_str())
    .fetch_optional(tx.as_sqlx())
    .await?;
    if locked.is_none() {
        tx.finish().await?;
        return Ok(false);
    }
    let claimed = sqlx::query(sql!(
        "UPDATE sandboxes s
                    SET lifecycle = 'suspending'
                   FROM sandbox_k8s_executions e
                  WHERE s.id = $1
                    AND s.lifecycle = $4
                    AND e.sandbox_id = s.id
                    AND e.generation = $2
                    AND e.active
                    AND e.pod_uid = $3
                    AND e.state = 'running'
                    AND NOT EXISTS (
                        SELECT 1
                          FROM sandbox_migration_claims mc
                         WHERE mc.active_sandbox_id = s.id
                    )"
    ))
    .bind(sandbox_id.as_uuid())
    .bind(generation.get())
    .bind(pod_uid.as_str())
    .bind(previous.as_str())
    .execute(tx.as_sqlx())
    .await?;
    tx.finish().await?;
    Ok(claimed.rows_affected() == 1)
}

/// **Operation step.** Record the artifact a node committed for the
/// in-flight suspend as the row's current local artifact marker (origin
/// `suspend`). Returns whether the row was still `suspending`.
///
/// The only guard is `lifecycle = 'suspending'`, which the statement also
/// re-assigns. The caller locks the row first and, in the same transaction,
/// fences a `deleting` artifact and marks the execution suspend-committed. The
/// caller must pass its open transaction.
pub async fn record_committed_artifact<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    artifact_id: LocalArtifactId,
    artifact_kind: ArtifactKind,
) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let updated = sqlx::query(sql!(
        "UPDATE sandboxes
                SET lifecycle = 'suspending',
                    current_local_artifact_id = $2,
                    current_local_artifact_kind = $3,
                    current_local_artifact_origin = 'suspend'
              WHERE id = $1
                AND lifecycle = 'suspending'"
    ))
    .bind(sandbox_id.as_uuid())
    .bind(artifact_id.as_uuid())
    .bind(artifact_kind.as_str())
    .execute(tx.into_sqlx())
    .await?;
    Ok(updated.rows_affected() == 1)
}

/// **Operation step.** Finalize a committed suspend: retire the active
/// execution, invalidate open port exposures and leave the row `suspended`
/// and unplaced, with `artifact_id` as its current local `suspend` artifact.
///
/// One statement whose CTEs also write `sandbox_k8s_executions` and the port
/// exposures. It has no lifecycle
/// predicate of its own and matches the row by id alone: it relies on the
/// caller's sandbox and execution row locks and the re-checks it made under
/// them in the same transaction. The caller must pass its open transaction.
pub async fn finalize_with_committed_artifact<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    artifact_id: LocalArtifactId,
    artifact_kind: ArtifactKind,
) -> Result<(), DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    sqlx::query(sql!(
        "WITH candidate AS MATERIALIZED (
                 SELECT id
                   FROM sandboxes
                  WHERE id = $1
             ),
             retired_execution AS (\n\
                 UPDATE sandbox_k8s_executions e\n\
                    SET active = FALSE,\n\
                        state = 'suspended',\n\
                        pod_ip = NULL,\n\
                        terminated_at = COALESCE(e.terminated_at, NOW()),\n\
                        updated_at = NOW()\n\
                   FROM candidate\n\
                  WHERE e.sandbox_id = candidate.id\n\
                    AND e.active\n\
                  RETURNING e.sandbox_id\n\
             ),
             reset_port_exposures AS (\n\
                 UPDATE sandbox_port_exposures spe\n\
                    SET apply_state = 'pending',\n\
                        last_applied_node_id = NULL,\n\
                        last_error = NULL,\n\
                        last_bridge_status = NULL,\n\
                        last_applied_bridge_generation = NULL,\n\
                        last_observed_at = NULL,\n\
                        updated_at = NOW()\n\
                   FROM candidate\n\
                  WHERE spe.sandbox_id = candidate.id\n\
                    AND spe.desired_state = 'open'\n\
                  RETURNING spe.sandbox_id\n\
             )
             UPDATE sandboxes s
                SET lifecycle = 'suspended',
                    placement = 'unplaced',
                    active_node_id = NULL,
                    command_ready_pending = FALSE,
                    current_local_artifact_id = $2,\n\
                    current_local_artifact_kind = $3,\n\
                    current_local_artifact_origin = $4
               FROM candidate
              WHERE s.id = candidate.id"
    ))
    .bind(sandbox_id)
    .bind(artifact_id.as_uuid())
    .bind(artifact_kind.as_str())
    .bind(ArtifactOrigin::Suspend.as_str())
    .execute(tx.into_sqlx())
    .await?;
    Ok(())
}

/// **Inference.** Finalize a `suspending` row whose pod went missing, from
/// the current snapshot: leave it `suspended` and unplaced, clearing the
/// current local artifact marker when `clear_marker` (the caller's
/// `missing_suspending_pod_revert_eligibility` answer) says it is stale.
///
/// Matches the row by id alone, with no lifecycle predicate of its own: it
/// relies on the caller's sandbox row lock, its eligibility select and its
/// retirement of the active execution, all in the same transaction. The caller
/// must pass its open transaction.
pub async fn finalize_missing_pod_from_current_snapshot<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    clear_marker: bool,
) -> Result<(), DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    sqlx::query(sql!(
        "UPDATE sandboxes s SET lifecycle = 'suspended',
                    placement = 'unplaced',
                    active_node_id = NULL,
                    command_ready_pending = FALSE,
                    current_local_artifact_id = CASE WHEN $2 THEN NULL ELSE s.current_local_artifact_id END,\n\
                    current_local_artifact_kind = CASE WHEN $2 THEN NULL ELSE s.current_local_artifact_kind END,\n\
                    current_local_artifact_origin = CASE WHEN $2 THEN NULL ELSE s.current_local_artifact_origin END WHERE s.id = $1"
    ))
        .bind(sandbox_id)
        .bind(clear_marker)
        .execute(tx.into_sqlx())
        .await?;
    Ok(())
}
