//! The internal API's `BeginArtifactBackup` execution-generation fence: the
//! share lock of the executions at and above a capture's generation, with
//! the columns the fence's supersession predicate reads.
//!
//! The caller keeps its transaction, the snapshot insert that already holds
//! the sandbox row's key-share lock, and the supersession decision
//! (`pplx_space_sandbox_portability::execution_supersession`).
//!
//! [`can_discard_capture`] relies on that predicate's inactive, replaced
//! generation staying refused by all registration writers, including rollback
//! versions. Change the disposal subset before relaxing the fence, never after.

use pplx_space_accounts::NodeId;
use pplx_space_k8s_ids::PodUid;
use pplx_space_node_model::SubstrateKind;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::{ExecutionGeneration, SandboxActivationAttemptId, SandboxId};
use pplx_space_snapshot_model::LocalArtifactId;
use pplx_space_sql_locator::sql;

/// One execution row as [`share_lock_from_generation`] reads it, decoded by
/// column name so a reordered `SELECT` can't swap two of the flags.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct FenceRow {
    pub generation: i64,
    pub active: bool,
    /// The execution was retired as `replaced`.
    pub replaced: bool,
    /// The execution recorded a pod: a materialization time or a non-blank
    /// pod UID.
    pub materialized: bool,
}

/// Lock the sandbox's executions at and above `generation` `FOR SHARE` and
/// read them. The lock lasts until the caller's transaction ends: it holds
/// those rows against a concurrent retire, and a retire that commits while
/// this waits is re-read. The caller must pass its open transaction.
pub async fn share_lock_from_generation<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    generation: ExecutionGeneration,
) -> Result<Vec<FenceRow>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    Ok(sqlx::query_as::<_, FenceRow>(sql!(
        "SELECT generation, active, state = 'replaced' AS replaced,
                pod_materialized_at IS NOT NULL OR NULLIF(BTRIM(pod_uid, E' \\t\\n\\r\\x0b\\x0c\\u0085\\u00a0\\u1680\\u2000\\u2001\\u2002\\u2003\\u2004\\u2005\\u2006\\u2007\\u2008\\u2009\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000'), '') IS NOT NULL
                    AS materialized
           FROM sandbox_k8s_executions
          WHERE sandbox_id = $1
            AND generation >= $2
            FOR SHARE"
    ))
    .bind(sandbox_id)
    .bind(generation.get())
    .fetch_all(tx.into_sqlx())
    .await?)
}

/// A strict, monotone subset of first-registration refusals. Never infer
/// disposal from a successor: a claim can be abandoned. Inactive executions
/// never reopen: claims mint above the maximum, which pruning preserves.
/// A pruned generation cannot supply the exact replaced row required here.
/// The route, not the temporary lease for a later operation, names the VM.
///
/// Call in the transaction holding the sandbox FOR UPDATE, in a separate
/// statement after taking that lock: an in-flight snapshot insert holds a
/// conflicting FK key-share lock. See every registration, not just READY.
pub async fn can_discard_capture<C>(
    tx: &mut C,
    sandbox: SandboxId,
    generation: ExecutionGeneration,
    node: NodeId,
    pod: &PodUid,
    route: SandboxActivationAttemptId,
    artifact: LocalArtifactId,
) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    Ok(sqlx::query_scalar(sql!(
        "SELECT EXISTS (
            SELECT 1 FROM sandbox_k8s_executions e
            JOIN node_k8s n ON n.k8s_node_name = e.k8s_node_name
            JOIN sandboxes s ON s.id = e.sandbox_id
            WHERE e.sandbox_id = $1 AND e.generation = $2 AND NOT e.active AND e.state = 'replaced'
              AND n.node_id = $3 AND e.pod_uid = $4 AND e.route_activation_id = $5
              AND s.lifecycle = 'created'
              AND s.active_node_id IS NULL AND (s.target_node_id IS NULL OR s.target_node_id = $3)
              AND NOT EXISTS (SELECT 1 FROM kubernetes_pool_slots WHERE reserved_sandbox_id = $1)
              AND s.current_local_artifact_id IS NULL
              AND s.current_local_artifact_kind IS NULL AND s.current_local_artifact_origin IS NULL
              AND NOT EXISTS (SELECT 1 FROM sandbox_k8s_executions
                               WHERE sandbox_id = $1 AND active)
              AND NOT EXISTS (SELECT 1 FROM snapshots
                               WHERE sandbox_id = $1 AND local_artifact_id = $6)
              FOR SHARE OF e, n
        )"
    ))
    .bind(sandbox)
    .bind(generation.get())
    .bind(node)
    .bind(pod.as_str())
    .bind(route)
    .bind(artifact.as_uuid())
    .fetch_one(tx.into_sqlx())
    .await?)
}

/// Caller holds the evacuating worker lock. Lock the logical row before
/// checking the execution and independent reservations. A replacement can
/// run elsewhere, but must not have selected this worker or the same pod.
///
/// A split Create retains its original pod and route. If its entire parent
/// disappeared, a new placement receives a new route and pod UID. Replaying
/// the old request after unseal is fenced only with fresh admission enabled.
/// A still-known sandbox instead requires a positive, immutable retirement.
/// This never cancels another operation or unplaces a sandbox.
pub async fn can_discard_initialization<C>(
    tx: &mut C,
    sandbox: SandboxId,
    generation: ExecutionGeneration,
    node: NodeId,
    pod: &PodUid,
    route: SandboxActivationAttemptId,
) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let present = crate::row_locks::lock_exists(&mut *tx, sandbox).await?;
    Ok(sqlx::query_scalar(sql!(
        "SELECT EXISTS (
           SELECT FROM node_k8s n LEFT JOIN sandboxes s ON s.id = $1
            WHERE n.node_id = $3 AND (s.id IS NOT NULL) = $7
              AND NOT EXISTS (SELECT FROM kubernetes_pool_slots WHERE reserved_sandbox_id = $1)
              AND NOT EXISTS (SELECT FROM public_operations op
                    WHERE op.state IN ('queued', 'running')
                      AND (op.target_id IN ($1::uuid::text, 'sbx_' || $1::uuid::text)
                           OR (op.kind = 'fork_sandbox'
                               AND op.payload_json #>> '{payload,target_sandbox_id}' = $1::uuid::text)))
              AND NOT EXISTS (SELECT FROM sandbox_runtime_upgrade_dispatches d
                    WHERE d.sandbox_id = $1 AND (d.settled_at IS NULL OR d.disk_backup_owed))
              AND NOT EXISTS (SELECT FROM node_local_backup_pending
                    WHERE sandbox_id = $1 AND node_id = $3)
              AND (
                (s.id IS NULL
                 AND NOT EXISTS (SELECT FROM sandbox_k8s_executions WHERE sandbox_id = $1)
                 AND NOT EXISTS (SELECT FROM sandbox_archives WHERE sandbox_id = $1))
                OR
                (s.managed_by = $6 AND s.lifecycle IN ('created','suspended','started','paused','stopped')
                 AND s.active_node_id IS DISTINCT FROM $3 AND s.target_node_id IS DISTINCT FROM $3
                 AND s.restore_lease_token IS NULL AND s.evacuation_restore_target IS NULL
                 AND NOT EXISTS (SELECT FROM sandbox_k8s_executions live
                      WHERE live.sandbox_id = $1 AND live.active
                        AND (live.generation <= $2 OR live.pod_uid IS NULL OR live.pod_uid = $4
                             OR live.route_activation_id IS NULL OR live.route_activation_id = $5
                             OR live.k8s_node_name IS NULL OR live.k8s_node_name = n.k8s_node_name
                             OR live.activation_attempt_id IS NOT NULL))
                 AND EXISTS (SELECT FROM sandbox_k8s_executions e
                      WHERE e.sandbox_id = $1 AND e.generation = $2 AND e.pod_uid = $4
                        AND e.k8s_node_name = n.k8s_node_name AND e.route_activation_id = $5
                        AND NOT e.active AND e.state = 'replaced' AND e.terminated_at IS NOT NULL
                      FOR SHARE OF e))
              )
        )"
    ))
    .bind(sandbox)
    .bind(generation.get())
    .bind(node)
    .bind(pod.as_str())
    .bind(route)
    .bind(SubstrateKind::Kubernetes)
    .bind(present)
    .fetch_one(tx.into_sqlx())
    .await?)
}

#[cfg(test)]
mod tests;
