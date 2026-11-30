use pplx_space_accounts::NodeId;

use pplx_space_sandbox_model::SandboxId;
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use pplx_space_postgres_pool::{Db, Executor};

use pplx_space_sandbox_store::delete::delete_with_dependents;
use pplx_space_sandbox_store::fork_source_lifecycle::{
    active_fork_source_operation_exists, lock_fork_source_lifecycle,
};
use pplx_space_sandbox_store::orphan::lock_orphan_observation;

pub use pplx_space_state_reconciliation::{
    NetworkPolicyTarget, ReconcileElementRef, ReconcileFacet, ReconcileReason, ReconcileRef,
};

use pplx_space_cluster_trigger_queue::{
    QueuedReconcileRefs, QueuedRefConflict, enqueue_triggers, enqueue_triggers_tx,
    queue_node_reconcile_refs,
};

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct EnqueuedNodeReconcile {
    pub node_id: NodeId,
    pub queued: u64,
}

/// Outcome of a user-initiated sandbox DB delete that has to be careful
/// about in-flight suspend-snapshot uploads.
///
/// The `BeginArtifactBackup` / `FinalizeArtifactBackup` two-call flow
/// (`crates/l40_api/node/api/server/src/cluster.rs`) INSERTs the `snapshots`
/// row with `state='creating'` **before** the S3 upload starts, and flips
/// to `state='ready'` only after the upload completes. If a user DELETEs
/// the sandbox in that window, [`delete_with_dependents`]'s
/// CASCADE drops the `snapshots` row and the storage-location row's
/// `snapshot_id` becomes NULL — but the S3 upload is still actively
/// writing under the prefix. The orphan-storage-location sweeper
/// in `space-cluster-controller` would then reap a half-written
/// prefix, and the upload's later writes land as permanent S3
/// orphans with no DB row to anchor them.
///
/// User-facing DELETEs must check this and refuse mid-upload. The
/// orphaned-sandbox reconciler also defers while the row is `creating`;
/// its cluster-wide `stuck_snapshot_reaper` backstop uses the upload
/// heartbeat to mark a provably abandoned upload `failed` after the
/// worker retry window. A later orphan sweep can then finalize deletion
/// without racing live object-store writes.
#[derive(Debug, thiserror::Error)]
pub enum FinalizeSandboxDbDeleteError {
    /// At least one `snapshots` row for the sandbox is in `state='creating'` —
    /// a suspend-snapshot upload is in flight. Caller (HTTP DELETE) maps
    /// this to a 409 Conflict; user retries after the upload finishes.
    ///
    /// `idle_for` is how long the stalest such upload has gone without
    /// activity, as [`pplx_space_snapshot_store::upload::in_flight_idle_for`]
    /// reports it.
    #[error(
        "sandbox has a suspend-snapshot upload in flight; \
         retry the DELETE after the snapshot finalizes"
    )]
    InFlightSuspendUpload { idle_for: Duration },
    #[error("sandbox has a fork operation in progress; retry the DELETE after the fork completes")]
    ForkInProgress,
    #[error("database error: {0}")]
    Db(#[from] sqlx::Error),
}

impl From<pplx_space_postgres_pool::DbError> for FinalizeSandboxDbDeleteError {
    fn from(error: pplx_space_postgres_pool::DbError) -> Self {
        Self::from(sqlx::Error::from(error))
    }
}

/// Variant of [`finalize_sandbox_db_delete`] safe for user-facing
/// DELETEs: refuses to orphan storage-location rows while any
/// `snapshots` row for the sandbox is in `state='creating'`. See
/// [`FinalizeSandboxDbDeleteError::InFlightSuspendUpload`] for why.
///
/// ## Concurrency
///
/// Serializes with node-state publication before taking any row locks:
/// publication can write observed state before it updates the sandbox row,
/// or remove observed state before locking an absent stopped Direct sandbox.
/// Finalization locks the sandbox row before deleting observed state and does
/// not require the caller to have marked the sandbox `deleting`.
///
/// Takes a `FOR UPDATE` lock on the parent `sandboxes` row before checking uploads.
/// PostgreSQL's foreign-key enforcement makes a concurrent
/// `INSERT INTO snapshots (sandbox_id, …)` take an implicit
/// `FOR KEY SHARE` lock on the same row; `FOR UPDATE` conflicts with
/// `FOR KEY SHARE`, so a concurrent `BeginArtifactBackup` is forced
/// to serialize:
///
/// - If begin-suspend acquired its lock first, our `FOR UPDATE`
///   blocks until it commits. We then read the new `creating` row in
///   the snapshot scan below and return
///   [`FinalizeSandboxDbDeleteError::InFlightSuspendUpload`].
/// - If we acquired first, begin-suspend's INSERT blocks behind us.
///   We either commit (deleting the sandbox row, so begin-suspend's
///   FK INSERT fails) or roll back (sandbox survives, begin-suspend
///   proceeds normally after we release).
///
/// Without the parent-row lock, a `BeginArtifactBackup` arriving
/// between the snapshot scan and `delete_with_dependents`
/// would slip a fresh `state='creating'` row past the gate.
pub async fn finalize_sandbox_db_delete_user_initiated(
    db: &Db,
    sandbox_id: SandboxId,
) -> Result<(), FinalizeSandboxDbDeleteError> {
    let mut tx = db.begin().await?;
    lock_orphan_observation(&mut tx, sandbox_id).await?;
    lock_fork_source_lifecycle(&mut tx, sandbox_id).await?;
    // Lock the parent sandbox row to serialize against any
    // concurrent BeginArtifactBackup INSERT (which acquires the
    // implicit FK FOR KEY SHARE on this row). Result is discarded —
    // if the sandbox doesn't exist (already deleted), the
    // subsequent delete_with_dependents deletes no `sandboxes` row
    // and only clears any dependent rows left for this id.
    pplx_space_sandbox_store::row_locks::lock_exists(&mut tx, sandbox_id).await?;
    // Under the parent-row lock above, no new `creating` row can
    // appear between this SELECT and the orphan UPDATE inside
    // `delete_with_dependents`. A plain SELECT (no row lock)
    // is enough.
    if let Some(idle_for) =
        pplx_space_snapshot_store::upload::in_flight_idle_for(&mut tx, sandbox_id).await?
    {
        // Drop tx without commit; abandoning the transaction
        // releases the FOR UPDATE lock immediately. Don't issue
        // ROLLBACK explicitly — sqlx will roll back on drop.
        return Err(FinalizeSandboxDbDeleteError::InFlightSuspendUpload { idle_for });
    }
    if active_fork_source_operation_exists(&mut tx, sandbox_id).await? {
        return Err(FinalizeSandboxDbDeleteError::ForkInProgress);
    }
    delete_with_dependents(&mut tx, sandbox_id).await?;
    tx.commit().await?;
    Ok(())
}

pub async fn finalize_sandbox_db_delete(db: &Db, sandbox_id: SandboxId) -> Result<(), sqlx::Error> {
    let mut tx = db.begin().await?;
    delete_with_dependents(&mut tx, sandbox_id).await?;
    Ok(tx.commit().await?)
}

pub async fn enqueue_node_reconcile_refs(
    db: &Db,
    node_id: NodeId,
    refs: &[ReconcileRef],
) -> Result<EnqueuedNodeReconcile, sqlx::Error> {
    enqueue_node_reconcile_refs_for_nodes(db, [node_id], refs)
        .await
        .map(|mut enqueued| {
            enqueued
                .pop()
                .unwrap_or(EnqueuedNodeReconcile { node_id, queued: 0 })
        })
}

/// The caller must pass its open transaction: a `Tx`, or a driver transaction's
/// connection as `&mut *tx`.
pub async fn enqueue_node_reconcile_refs_tx<C>(
    tx: &mut C,
    node_id: NodeId,
    refs: &[ReconcileRef],
) -> Result<EnqueuedNodeReconcile, sqlx::Error>
where
    for<'a> &'a mut C: Executor<'a>,
{
    enqueue_node_reconcile_refs_for_nodes_tx(tx, [node_id], refs)
        .await
        .map(|mut enqueued| {
            enqueued
                .pop()
                .unwrap_or(EnqueuedNodeReconcile { node_id, queued: 0 })
        })
}

pub async fn enqueue_node_reconcile_refs_for_nodes(
    db: &Db,
    node_ids: impl IntoIterator<Item = NodeId>,
    refs: &[ReconcileRef],
) -> Result<Vec<EnqueuedNodeReconcile>, sqlx::Error> {
    let node_ids = normalized_node_ids(node_ids);
    let refs = normalized_refs(refs);
    if node_ids.is_empty() || refs.is_empty() {
        return Ok(Vec::new());
    }
    enqueue_node_reconcile_refs_for_nodes_on(db, &node_ids, &refs, QueuedRefConflict::KeepProgress)
        .await
}

/// The caller must pass its open transaction: a `Tx`, or a driver transaction's
/// connection as `&mut *tx`.
pub async fn enqueue_node_reconcile_refs_for_nodes_tx<C>(
    tx: &mut C,
    node_ids: impl IntoIterator<Item = NodeId>,
    refs: &[ReconcileRef],
) -> Result<Vec<EnqueuedNodeReconcile>, sqlx::Error>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let node_ids = normalized_node_ids(node_ids);
    let refs = normalized_refs(refs);
    if node_ids.is_empty() || refs.is_empty() {
        return Ok(Vec::new());
    }
    enqueue_node_reconcile_refs_for_nodes_on(
        &mut *tx,
        &node_ids,
        &refs,
        QueuedRefConflict::KeepProgress,
    )
    .await
}

/// As [`enqueue_node_reconcile_refs_for_nodes_tx`], but a ref already queued
/// is queued again as a new request ([`QueuedRefConflict::RetryNow`]): due at
/// once even while it backs off, with its attempts and last error reset; a
/// claimed ref keeps its claim and runs again once it's released. For
/// a writer whose change replaces the desired state a failing ref was
/// retrying. The caller must pass its open transaction: a `Tx`, or a driver
/// transaction's connection as `&mut *tx`.
pub async fn requeue_node_reconcile_refs_for_nodes_tx<C>(
    tx: &mut C,
    node_ids: impl IntoIterator<Item = NodeId>,
    refs: &[ReconcileRef],
) -> Result<Vec<EnqueuedNodeReconcile>, sqlx::Error>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let node_ids = normalized_node_ids(node_ids);
    let refs = normalized_refs(refs);
    if node_ids.is_empty() || refs.is_empty() {
        return Ok(Vec::new());
    }
    enqueue_node_reconcile_refs_for_nodes_on(
        &mut *tx,
        &node_ids,
        &refs,
        QueuedRefConflict::RetryNow,
    )
    .await
}

fn normalized_node_ids(node_ids: impl IntoIterator<Item = NodeId>) -> Vec<NodeId> {
    node_ids
        .into_iter()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

fn normalized_refs(refs: &[ReconcileRef]) -> Vec<(String, String)> {
    refs.iter()
        .map(|reference| {
            (
                reference.facet_str().to_string(),
                reference.element_string().unwrap_or_default(),
            )
        })
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

async fn enqueue_node_reconcile_refs_for_nodes_on(
    executor: impl Executor<'_>,
    node_ids: &[NodeId],
    refs: &[(String, String)],
    conflict: QueuedRefConflict,
) -> Result<Vec<EnqueuedNodeReconcile>, sqlx::Error> {
    match queue_node_reconcile_refs(executor, node_ids, refs, conflict).await {
        Ok(rows) => {
            let mut by_node = BTreeMap::<NodeId, u64>::new();
            for QueuedReconcileRefs {
                node_id,
                facet,
                queued,
            } in rows
            {
                if queued > 0 {
                    crate::metrics::reconcile::queued_count(&facet, "ok", queued);
                }
                by_node
                    .entry(node_id)
                    .and_modify(|count| *count = count.saturating_add(queued))
                    .or_insert(queued);
            }
            Ok(by_node
                .into_iter()
                .map(|(node_id, queued)| EnqueuedNodeReconcile { node_id, queued })
                .collect())
        }
        Err(error) => {
            for _node_id in node_ids {
                for (facet, _) in refs {
                    crate::metrics::reconcile::queued(facet, "error");
                }
            }
            Err(sqlx::Error::from(error))
        }
    }
}

pub async fn enqueue_node_reconcile_refs_and_trigger(
    db: &Db,
    node_id: NodeId,
    refs: &[ReconcileRef],
    reason: ReconcileReason,
) -> Result<EnqueuedNodeReconcile, sqlx::Error> {
    let enqueued = enqueue_node_reconcile_refs(db, node_id, refs).await?;
    enqueue_triggers(db, [enqueued.node_id], reason).await?;
    Ok(enqueued)
}

/// The caller must pass its open transaction: a `Tx`, or a driver transaction's
/// connection as `&mut *tx`.
pub async fn enqueue_node_reconcile_refs_and_trigger_tx<C>(
    tx: &mut C,
    node_id: NodeId,
    refs: &[ReconcileRef],
    reason: ReconcileReason,
) -> Result<EnqueuedNodeReconcile, sqlx::Error>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let enqueued = enqueue_node_reconcile_refs_tx(tx, node_id, refs).await?;
    enqueue_triggers_tx(&mut *tx, [enqueued.node_id], reason).await?;
    Ok(enqueued)
}

pub async fn enqueue_sandbox_reconcile(
    db: &Db,
    sandbox_id: SandboxId,
    refs: &[ReconcileRef],
) -> Result<Option<EnqueuedNodeReconcile>, sqlx::Error> {
    let mut tx = db.begin().await?;
    let enqueued = enqueue_sandbox_reconcile_tx(&mut tx, sandbox_id, refs).await?;
    tx.commit().await?;
    Ok(enqueued)
}

/// The caller must pass its open transaction: a `Tx`, or a driver transaction's
/// connection as `&mut *tx`. When the sandbox row exists, its row lock lasts
/// until the caller's transaction ends.
pub async fn enqueue_sandbox_reconcile_tx<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    refs: &[ReconcileRef],
) -> Result<Option<EnqueuedNodeReconcile>, sqlx::Error>
where
    for<'a> &'a mut C: Executor<'a>,
{
    // Keep placement stable through enqueue without blocking foreign-key
    // checks in a node publication that already holds its reconcile trigger.
    let node_id: Option<NodeId> =
        pplx_space_sandbox_store::row_locks::lock_active_node_id_no_key_update(
            &mut *tx, sandbox_id,
        )
        .await?
        .flatten();
    let Some(node_id) = node_id else {
        return Ok(None);
    };
    enqueue_node_reconcile_refs_tx(tx, node_id, refs)
        .await
        .map(Some)
}

pub async fn enqueue_sandbox_reconcile_and_trigger(
    db: &Db,
    sandbox_id: SandboxId,
    refs: &[ReconcileRef],
    reason: ReconcileReason,
) -> Result<Option<EnqueuedNodeReconcile>, sqlx::Error> {
    let mut tx = db.begin().await?;
    let enqueued =
        enqueue_sandbox_reconcile_and_trigger_tx(&mut tx, sandbox_id, refs, reason).await?;
    tx.commit().await?;
    Ok(enqueued)
}

/// The caller must pass its open transaction: a `Tx`, or a driver transaction's
/// connection as `&mut *tx`. When the sandbox row exists, its row lock lasts
/// until the caller's transaction ends.
pub async fn enqueue_sandbox_reconcile_and_trigger_tx<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    refs: &[ReconcileRef],
    reason: ReconcileReason,
) -> Result<Option<EnqueuedNodeReconcile>, sqlx::Error>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let enqueued = enqueue_sandbox_reconcile_tx(tx, sandbox_id, refs).await?;
    if let Some(enqueued) = enqueued {
        enqueue_triggers_tx(&mut *tx, [enqueued.node_id], reason).await?;
        return Ok(Some(enqueued));
    }
    Ok(None)
}

#[cfg(test)]
mod tests;
