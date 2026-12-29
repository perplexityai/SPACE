//! Whether a suspended sandbox's leftover pod holds nothing its backup lacks.

use std::sync::LazyLock;

use pplx_space_node_model::SubstrateKind;
use pplx_space_postgres_pool::Executor;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_portability::capture_registered_at;
use pplx_space_snapshot_model::{ArtifactKind, ArtifactOrigin};
use pplx_space_sql_locator::sql;

use crate::SandboxStoreError;
use crate::restore_source::{DurableCapture, durable_restore_capture};

/// Whether the sandbox is `suspended`, the pod `pod_uid` ran its latest
/// execution at `generation`, and the capture its next wake loads is a
/// complete backup of what that execution suspended with.
///
/// `true` requires all of:
///
/// * a Kubernetes row that is `suspended`, on no node, with no restore lease
///   and no evacuation restore pending. A `target_node_id` is allowed: on a
///   suspended row it only names the node a wake prefers;
/// * no queued or running operation on the sandbox, so not a wake that hasn't
///   changed the row yet;
/// * the execution at `generation` retired as `suspended` with exactly this
///   pod UID, and no active or newer execution;
/// * [`crate::durably_restorable`], with the capture it settles on being a
///   `ready` full suspend capture with a size and a live storage location. It matches
///   the row's current artifact when there is one, no backup of it records
///   another generation, and it registered after the execution was created and
///   no earlier than the sandbox's last command or access. The catalog doesn't
///   say which suspend took a capture with no recorded generation; being the
///   newest since the execution began is what ties it to this one;
/// * no other full snapshot still uploading, and none of another artifact
///   uploaded at or after it, not even a retry of an older one;
/// * no other artifact of the sandbox reported as not backed up by the node
///   the capture came from or the one a wake prefers. One of them must be
///   recorded.
///
/// It reads catalog rows only, so it doesn't show that the stored objects
/// exist, nor that the VM wrote nothing after the capture. It takes no lock:
/// a wake can start right after it returns.
pub async fn retired_pod_is_backed_up<C>(
    conn: &mut C,
    sandbox_id: SandboxId,
    generation: i64,
    pod_uid: &str,
) -> Result<bool, SandboxStoreError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let Some(DurableCapture {
        snapshot_id,
        artifact_id: Some(artifact_id),
    }) = durable_restore_capture(&mut *conn, sandbox_id).await?
    else {
        return Ok(false);
    };
    Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(evidence_query()))
        .bind(sandbox_id)
        .bind(generation)
        .bind(pod_uid)
        .bind(snapshot_id)
        .bind(artifact_id)
        .bind(SubstrateKind::Kubernetes)
        .bind(ArtifactKind::Full.as_str())
        .bind(ArtifactOrigin::Suspend.as_str())
        .fetch_one(conn.into_sqlx())
        .await?)
}

/// `OFFSET 0` keeps the capture's date a subquery of its own, read once rather
/// than for every other snapshot of the sandbox.
pub(super) fn evidence_query() -> &'static str {
    static QUERY: LazyLock<String> = LazyLock::new(|| {
        let captured = capture_registered_at("sn");
        sql!(format!(
            "SELECT EXISTS (
                 SELECT 1
                   FROM sandboxes s
                   JOIN sandbox_k8s_executions e
                     ON e.sandbox_id = s.id AND e.generation = $2
                   JOIN snapshots sn ON sn.id = $4 AND sn.sandbox_id = s.id
                  CROSS JOIN LATERAL (SELECT {captured} AS at OFFSET 0) captured
                  WHERE s.id = $1
                    AND s.managed_by = $6
                    AND s.lifecycle = 'suspended'
                    AND s.placement = 'unplaced'
                    AND s.active_node_id IS NULL
                    AND s.restore_lease_token IS NULL
                    AND s.evacuation_restore_target IS NULL
                    AND NOT EXISTS (
                        SELECT 1 FROM public_operations op
                         WHERE op.org_id = s.org_id
                           AND op.target_type = 'sandbox'
                           AND op.target_id IN (s.id::TEXT, 'sbx_' || s.id::TEXT)
                           AND op.state IN ('queued', 'running'))
                    AND NOT e.active
                    AND e.state = 'suspended'
                    AND e.pod_uid = $3
                    AND NOT EXISTS (
                        SELECT 1 FROM sandbox_k8s_executions later
                         WHERE later.sandbox_id = s.id
                           AND (later.active OR later.generation > e.generation))
                    AND sn.type = 'full'
                    AND sn.state = 'ready'
                    AND sn.local_artifact_id = $5
                    AND sn.artifact_kind = $7
                    AND sn.artifact_origin = $8
                    AND sn.size_bytes > 0
                    AND (sn.generation IS NULL OR sn.generation = e.generation)
                    AND (s.current_local_artifact_id IS NULL
                         OR (s.current_local_artifact_id = sn.local_artifact_id
                             AND s.current_local_artifact_kind = sn.artifact_kind))
                    AND EXISTS (
                        SELECT 1 FROM snapshot_storage_locations ssl
                         WHERE ssl.snapshot_id = sn.id AND ssl.orphaned_at IS NULL)
                    AND COALESCE(sn.source_node_id, s.target_node_id) IS NOT NULL
                    AND NOT EXISTS (
                        SELECT 1 FROM node_local_backup_pending queued
                         WHERE queued.node_id IN (sn.source_node_id, s.target_node_id)
                           AND queued.sandbox_id = s.id
                           AND (queued.artifact_id, queued.artifact_kind)
                               IS DISTINCT FROM (sn.local_artifact_id, sn.artifact_kind))
                    AND captured.at > e.created_at
                    AND (s.last_command_at IS NULL OR captured.at >= s.last_command_at)
                    AND (s.last_access_at IS NULL OR captured.at >= s.last_access_at)
                    AND NOT EXISTS (
                        SELECT 1 FROM snapshots other
                         WHERE other.sandbox_id = s.id
                           AND other.type = 'full'
                           AND other.id <> sn.id
                           AND (other.state = 'creating'
                                OR CASE WHEN (other.local_artifact_id, other.artifact_kind)
                                             IS NOT DISTINCT FROM (sn.local_artifact_id, sn.artifact_kind)
                                        THEN other.generation <> e.generation
                                        ELSE other.timestamp >= captured.at END)))"
        ))
    });
    &QUERY
}

#[cfg(test)]
mod tests;
