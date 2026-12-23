//! The registered Kubernetes nodes durably attributed to a sandbox: the nodes
//! that can legitimately be carrying work for it, or for one snapshot it
//! names, at once. More than one is normal during a handoff.
//!
//! The candidates come from the sandbox's own records (its active and target
//! placement, the node of its latest Kubernetes execution) and from the
//! snapshot's source node. The statement reads `snapshots`, which
//! `pplx-space-snapshot-store` owns, and resolves each node through
//! `node_k8s`, which `pplx-space-node-registration-store` owns. The volume-key
//! owner lookup also reads the `credmgr_restoring_fork_targets` projection of
//! `public_operations`, owned by `pplx-space-public-operation-store`, to find
//! destinations being restored from that sandbox. These queries write nothing.

use pplx_space_accounts::OrgId;
use pplx_space_k8s_ids::{K8sNodeName, K8sNodeUid};
use pplx_space_postgres_pool::{Db, DbError, Executor, Tx};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::SnapshotId;
use pplx_space_sql_locator::sql;

use crate::row_reads::OwnerRecord;

/// A node attributed to the sandbox, by its Kubernetes identity.
#[derive(Clone, Debug, Eq, PartialEq, sqlx::FromRow)]
pub struct AttributedK8sNode {
    pub k8s_node_name: K8sNodeName,
    pub k8s_node_uid: K8sNodeUid,
}

/// The registered nodes named by the sandbox's active placement, target
/// placement while it occupies a worker, or its live Kubernetes execution.
/// Snapshot source nodes are not included. Placement resolves through the
/// current node registration; it does not retain a replaced Kubernetes UID.
pub async fn attributed_k8s_nodes_for_sandbox(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<Vec<AttributedK8sNode>, DbError> {
    read_attributed_k8s_nodes(executor, &[sandbox_id], None).await
}

async fn read_attributed_k8s_nodes(
    executor: impl Executor<'_>,
    sandbox_ids: &[SandboxId],
    snapshot_id: Option<SnapshotId>,
) -> Result<Vec<AttributedK8sNode>, DbError> {
    // Cold starts keep `created` or `stopped` until the worker succeeds, so
    // their live execution is evidence even before the lifecycle advances.
    // Saved placement remains fenced: a suspended target can be an artifact pin.
    Ok(sqlx::query_as::<_, AttributedK8sNode>(sql!(
        "WITH subjects AS (
             SELECT id, org_id, lifecycle, active_node_id, target_node_id FROM sandboxes
             WHERE id = ANY($1::UUID[])
         ), placements AS (
             SELECT active_node_id, target_node_id FROM subjects
             WHERE $2::UUID IS NOT NULL OR lifecycle = ANY($3::TEXT[])
         ), latest_execution AS (
             SELECT DISTINCT ON (e.sandbox_id) e.k8s_node_name
             FROM sandbox_k8s_executions e JOIN subjects s ON s.id = e.sandbox_id
             WHERE e.k8s_node_name IS NOT NULL
               AND ($2::UUID IS NOT NULL OR
                    (e.active AND e.state IN ('creating', 'created', 'running', 'recovering')
                     AND (s.lifecycle = ANY($3::TEXT[]) OR s.lifecycle IN ('created', 'stopped'))))
             ORDER BY e.sandbox_id, e.generation DESC
         ), candidate_nodes AS (
             SELECT active_node_id AS node_id FROM placements
             UNION
             SELECT target_node_id AS node_id FROM placements
             UNION
             SELECT snapshot.source_node_id AS node_id
             FROM snapshots snapshot
             CROSS JOIN subjects subject
             WHERE snapshot.id = $2
               AND snapshot.source_node_id IS NOT NULL
               AND (
                   snapshot.sandbox_id = subject.id
                   OR (
                       snapshot.artifact_origin = 'fork'
                       AND snapshot.org_id = subject.org_id
                   )
               )
             UNION
             SELECT k.node_id
             FROM latest_execution e
             JOIN node_k8s k ON k.k8s_node_name = e.k8s_node_name
         )
         SELECT k.k8s_node_name, k.k8s_node_uid
         FROM candidate_nodes candidates
         JOIN node_k8s k ON k.node_id = candidates.node_id
         WHERE k.k8s_node_uid IS NOT NULL"
    ))
    .bind(
        sandbox_ids
            .iter()
            .map(|id| id.as_uuid())
            .collect::<Vec<_>>(),
    )
    .bind(snapshot_id)
    .bind(pplx_space_sandbox_residency::resident_lifecycle_strs())
    .fetch_all(executor.into_sqlx())
    .await?)
}

/// Resolve a key's owner only for the sandbox's current worker placement.
/// Ownership and placement come from one database snapshot.
pub async fn current_key_owner_for_k8s_node(
    db: &Db,
    sandbox_id: SandboxId,
    node_name: &K8sNodeName,
    node_uid: &K8sNodeUid,
) -> Result<Option<OwnerRecord>, DbError> {
    let mut tx = db.begin_snapshot().await?;
    let allowed = attributed_k8s_nodes_for_sandbox(&mut tx, sandbox_id)
        .await?
        .iter()
        .any(|node| node.k8s_node_name == *node_name && node.k8s_node_uid == *node_uid);
    if !allowed {
        return Ok(None);
    }
    crate::row_reads::owner(&mut tx, sandbox_id).await
}

/// Resolve a volume key's owner for a worker assigned to the sandbox.
/// A fork destination also needs the source key while re-encrypting the copied
/// rootfs. That access lasts only while a same-organization fork is restoring
/// the destination. One database snapshot keeps ownership, placement, and the
/// operation's phase consistent.
pub async fn volume_key_owner_for_k8s_node(
    db: &Db,
    sandbox_id: SandboxId,
    node_name: &K8sNodeName,
    node_uid: &K8sNodeUid,
) -> Result<Option<OwnerRecord>, DbError> {
    let mut tx = db.begin_snapshot().await?;
    let Some(owner) = crate::row_reads::owner(&mut tx, sandbox_id).await? else {
        return Ok(None);
    };
    let allowed =
        can_read_volume_key(&mut tx, sandbox_id, owner.org_id, node_name, node_uid).await?;
    Ok(allowed.then_some(owner))
}

/// Resolve an existing artifact key for current work or an unfinished upload.
/// A suspended sandbox can release its execution before its source worker
/// finishes uploading. The recorded upload grants unwrap access only until it
/// leaves `creating`; it does not authorize issuing an artifact or volume key.
pub async fn artifact_key_owner_for_k8s_node(
    db: &Db,
    sandbox_id: SandboxId,
    node_name: &K8sNodeName,
    node_uid: &K8sNodeUid,
) -> Result<Option<OwnerRecord>, DbError> {
    let mut tx = db.begin_snapshot().await?;
    let Some(owner) = crate::row_reads::owner(&mut tx, sandbox_id).await? else {
        return Ok(None);
    };
    if can_read_volume_key(&mut tx, sandbox_id, owner.org_id, node_name, node_uid).await? {
        return Ok(Some(owner));
    }
    let pending: bool = sqlx::query_scalar(sql!(
        "SELECT EXISTS (
             SELECT 1 FROM snapshots sn
             JOIN node_k8s k ON k.node_id = sn.source_node_id
             WHERE sn.sandbox_id = $1 AND sn.org_id = $2 AND sn.state = 'creating'
               AND sn.local_artifact_id IS NOT NULL
               AND k.k8s_node_name = $3 AND k.k8s_node_uid = $4
         )"
    ))
    .bind(sandbox_id)
    .bind(owner.org_id)
    .bind(node_name)
    .bind(node_uid)
    .fetch_one((&mut tx).into_sqlx())
    .await?;
    Ok(pending.then_some(owner))
}

async fn can_read_volume_key(
    tx: &mut Tx<'_>,
    sandbox_id: SandboxId,
    org_id: OrgId,
    node_name: &K8sNodeName,
    node_uid: &K8sNodeUid,
) -> Result<bool, DbError> {
    let matches_caller = |node: &AttributedK8sNode| {
        node.k8s_node_name == *node_name && node.k8s_node_uid == *node_uid
    };
    if attributed_k8s_nodes_for_sandbox(&mut *tx, sandbox_id)
        .await?
        .iter()
        .any(matches_caller)
    {
        return Ok(true);
    }

    let targets = restoring_fork_targets(&mut *tx, sandbox_id, org_id).await?;
    if targets.is_empty() {
        return Ok(false);
    }
    Ok(read_attributed_k8s_nodes(&mut *tx, &targets, None)
        .await?
        .iter()
        .any(matches_caller))
}

/// The database exposes only validated restoring-fork IDs, without giving the
/// credential role access to operation payloads and their service grants.
async fn restoring_fork_targets(
    executor: impl Executor<'_>,
    source: SandboxId,
    org_id: OrgId,
) -> Result<Vec<SandboxId>, DbError> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT DISTINCT target.id
         FROM credmgr_restoring_fork_targets operation
         JOIN sandboxes target
           ON target.id = operation.target_sandbox_id
         WHERE operation.org_id = $2 AND target.org_id = $2
           AND operation.source_sandbox_id = $1"
    ))
    .bind(source)
    .bind(org_id)
    .fetch_all(executor.into_sqlx())
    .await?)
}

/// Every registered node, with a UID, that `sandbox_id`'s records attribute
/// to it: its active and target placement, the node of its latest Kubernetes
/// execution, and the source node of `snapshot_id` when that snapshot is the
/// sandbox's own or a fork copy in the sandbox's organization. In no
/// particular order; a node attributed more than once is listed once. An
/// unknown sandbox has none.
pub async fn attributed_k8s_nodes(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    snapshot_id: SnapshotId,
) -> Result<Vec<AttributedK8sNode>, DbError> {
    read_attributed_k8s_nodes(executor, &[sandbox_id], Some(snapshot_id)).await
}
