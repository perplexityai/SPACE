//! A sandbox delete's writes: the `deleting` intent, the compensation that
//! puts the previous lifecycle back when the delete fails, and the hard
//! delete of the row with the dependents it clears in the same transaction
//! (observed state, reconcile state and claimed warm-pool slots are deleted,
//! and snapshot storage locations are detached). The observed state and the
//! reconcile state's observed-status and condition rows are
//! `pplx-space-sandbox-teardown`'s, and its queued refs
//! `pplx-space-cluster-trigger-queue`'s; teardown's verbs delete all of them in
//! the same transaction.

use pplx_space_accounts::NodeId;
use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
use pplx_space_node_model::SubstrateKind;
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};

use pplx_space_postgres_pool::{Db, DbError, Executor};
use pplx_space_sandbox_teardown::{
    delete_reconcile_state_for_elements, observed_states, sandbox_reconcile_cleanup_refs,
};
use pplx_space_sql_locator::sql;
use time::OffsetDateTime;

use crate::StoredSandboxLifecycle;

/// What one [`mark_deleting_with_undo`] overwrote and the stamp it left, for
/// [`restore_after_failed_delete`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeletingMark {
    pub before: BeforeDelete,
    /// The stamp this delete left, which identifies its mark.
    pub marked_at: OffsetDateTime,
}

/// The columns an undo needs, as the row had them before the delete.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct BeforeDelete {
    pub lifecycle_changed_at: OffsetDateTime,
    pub evacuation_restore_target: Option<String>,
    pub restore_attempt_count: i32,
    pub next_restore_attempt_at: Option<OffsetDateTime>,
    pub active_node_id: Option<NodeId>,
    pub placement_changed_at: Option<OffsetDateTime>,
}

/// Record a caller's delete intent: set `sandboxes.lifecycle` to `deleting`.
/// An **intent** write. A missing row writes nothing and is not an error.
///
/// It has no lifecycle predicate and overwrites whatever lifecycle the row
/// holds. The caller supplies every guard, in the same transaction: the
/// fork-source lifecycle lock, the check that no fork of the sandbox is
/// queued or running, the row's `FOR UPDATE` read, which returns the
/// lifecycle to restore if the delete fails, and the check under that lock
/// that no memory drop holds the row sealed ([`crate::memory_drop::sealed`]).
/// Writing `deleting` would clear the seal under a drop mid-copy, so the
/// API's delete refuses a sealed row as retryable. The API's delete parses that
/// read as a [`SandboxLifecycle`], which has no `deleted` variant, so those
/// rows are refused before this write
/// runs; a caller that skips the parse would overwrite them.
///
/// Once committed, `deleting` fences some writers and not others. Fork
/// admission, the API's wake-completion compare-and-set
/// (`complete_wake_lifecycle`), its post-action stamps
/// ([`crate::action_stamp`]) and its pooled post-wake update refuse the row.
/// Re-asserting `deleting` on a row already in `deleting` advances
/// `lifecycle_changed_at` past any prior create-rollback delete claim
/// ([`crate::create::CreateRollbackDeleteClaim`]) so rollback compensation
/// cannot revert an explicit delete's intent. Other writers can still move it
/// off `deleting` (see [`restore_lifecycle_from_deleting`]).
///
/// The caller must pass its open transaction.
pub async fn mark_deleting<C>(tx: &mut C, sandbox_id: SandboxId) -> Result<(), DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    write_deleting(tx, sandbox_id).await?;
    Ok(())
}

/// The [`mark_deleting`] write. Returns the stamp it left, or `None` for a
/// missing row.
async fn write_deleting<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
) -> Result<Option<OffsetDateTime>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    Ok(sqlx::query_scalar(sql!(
        "UPDATE sandboxes
         SET lifecycle = 'deleting',
             lifecycle_changed_at = CASE
                 WHEN lifecycle = 'deleting'
                 THEN GREATEST(NOW(), lifecycle_changed_at + INTERVAL '1 microsecond')
                 ELSE NOW()
             END
         WHERE id = $1
         RETURNING lifecycle_changed_at"
    ))
    .bind(sandbox_id)
    .fetch_optional(tx.into_sqlx())
    .await?)
}

/// [`mark_deleting`] for a delete that may have to be undone: also returns
/// what [`restore_after_failed_delete`] needs, or `None` for a missing row.
///
/// The caller must pass its open transaction. The read locks the row until it
/// ends, so everything returned belongs to this delete.
pub async fn mark_deleting_with_undo<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
) -> Result<Option<DeletingMark>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let before: Option<BeforeDelete> = sqlx::query_as(sql!(
        "SELECT lifecycle_changed_at, evacuation_restore_target, restore_attempt_count,
                next_restore_attempt_at, active_node_id, placement_changed_at
           FROM sandboxes WHERE id = $1 FOR UPDATE"
    ))
    .bind(sandbox_id)
    .fetch_optional(tx.into_sqlx())
    .await?;
    let Some(before) = before else {
        return Ok(None);
    };
    let marked_at = write_deleting(tx, sandbox_id).await?;
    Ok(marked_at.map(|marked_at| DeletingMark { before, marked_at }))
}

#[derive(sqlx::FromRow)]
pub struct DeletePreconditionRow {
    #[sqlx(try_from = "String")]
    pub lifecycle: StoredSandboxLifecycle,
    pub lifecycle_changed_at: OffsetDateTime,
    pub managed_by: SubstrateKind,
    /// Seconds since `lifecycle_changed_at` by the database clock.
    pub lifecycle_age_secs: i64,
    #[sqlx(json, rename = "auto_lifecycle_json")]
    pub auto_lifecycle: AutoLifecyclePolicy,
}

/// Read the locked lifecycle, its stamp and age, and the stored policy for a
/// guarded delete. The caller passes its open transaction; the row lock lasts
/// until it ends.
pub async fn lock_delete_precondition<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
) -> Result<Option<DeletePreconditionRow>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    Ok(sqlx::query_as(sql!(
        "SELECT lifecycle, lifecycle_changed_at, managed_by,
                GREATEST(0, FLOOR(EXTRACT(EPOCH FROM NOW() - lifecycle_changed_at)))::BIGINT
                    AS lifecycle_age_secs,
                auto_lifecycle_json
           FROM sandboxes WHERE id = $1 FOR UPDATE"
    ))
    .bind(sandbox_id)
    .fetch_optional(tx.into_sqlx())
    .await?)
}

/// Check after locking the sandbox, in a fresh statement: execution claims
/// take the same parent lock but may insert a child without updating the parent.
pub async fn has_active_execution(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<bool, DbError> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT EXISTS (
             SELECT 1 FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active
         )"
    ))
    .bind(sandbox_id)
    .fetch_one(executor.into_sqlx())
    .await?)
}

/// Compensate a failed delete: put `lifecycle` back on a row still in
/// `deleting`, unless an unsettled runtime-upgrade dispatch still owns the row.
/// An **operation step**. Returns whether the row was restored.
///
/// Guarded by `lifecycle = 'deleting'` and the absence of an unsettled
/// runtime-upgrade dispatch. Refusing to restore while a dispatch is unsettled
/// prevents a failed unconditional delete (whose `mark_deleting` cleared the
/// restore lease via trigger) from bouncing the row back to `restoring` with a
/// `NULL` lease while an upgrade is still in flight. `false` means no row with
/// this id is in `deleting` or an unsettled runtime-upgrade dispatch owns it.
/// Telling those apart is the caller's job. The API's compensations run it
/// through [`restore_after_failed_delete`].
pub async fn restore_lifecycle_from_deleting(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    lifecycle: SandboxLifecycle,
) -> Result<bool, DbError> {
    let changed = sqlx::query(sql!(
        "UPDATE sandboxes
         SET lifecycle = $2
         WHERE id = $1
           AND lifecycle = 'deleting'
           AND (
               SELECT 1
                 FROM sandbox_runtime_upgrade_dispatches d
                WHERE d.sandbox_id = sandboxes.id
                  AND d.settled_at IS NULL
           ) IS NULL"
    ))
    .bind(sandbox_id)
    .bind(lifecycle.as_str())
    .execute(executor.into_sqlx())
    .await?
    .rows_affected();
    Ok(changed == 1)
}

/// [`restore_lifecycle_from_deleting`] for the delete that wrote `mark`, which
/// also keeps the row's suspend capture current. Returns whether the row was
/// restored.
///
/// A capture counts for the row's current suspend only if it registered at or
/// after `lifecycle_changed_at`. The suspend projections read it that way
/// ([`pplx_space_sandbox_portability::capture_registered_at`]), and so does a
/// drain adopting the remote copy of a `suspended` row that names no artifact
/// ([`crate::drain::adopt_remote_snapshot_on_gone_node`]). The
/// `sandboxes_lifecycle_changed_at` trigger stamps that column when the
/// lifecycle is put back, so a capture from before the delete would never
/// count again. The previous stamp therefore goes back too, in a second write
/// that leaves the lifecycle alone, which the trigger doesn't restamp.
///
/// `evacuation_restore_target`, which `deleting` cleared, goes back with it. A
/// forced drain fails a `suspending` row past its age limit, and spares one
/// with a recoverable capture only while that marker is set
/// ([`crate::drain::abandon_stale_resident_sandboxes`]), so the old stamp alone
/// could fail a sandbox the drain was about to finish suspending. Its retry
/// count and deadline go back too: `deleting` reset them, and without them the
/// drain would retry a failing restore at once, as if it had never failed.
///
/// The new stamp stays, without the marker, when:
/// - `lifecycle` isn't `started`, `paused`, `suspending` or `suspended`.
///   `restoring` in particular lost its lease to the delete, so an old stamp
///   could let the transient sweeper revert a live wake.
/// - the row doesn't carry `mark`, or the caller has none. The row may have
///   left `deleting` and been marked again since, so a capture older than that
///   isn't evidence.
/// - the row's placement changed under the mark. A suspend that finishes moves
///   the row out of `deleting` as it unplaces it, so this may have been a
///   teardown. An unplaced `suspending` row with the marker reads as a
///   finished suspend ([`crate::drain::redrive_stranded_suspending_query`]),
///   and the drain would restore whatever older artifact the row still names.
pub async fn restore_after_failed_delete(
    db: &Db,
    sandbox_id: SandboxId,
    lifecycle: SandboxLifecycle,
    mark: Option<DeletingMark>,
) -> Result<bool, DbError> {
    let mut tx = db.begin().await?;
    let marked: Option<(OffsetDateTime, Option<NodeId>, Option<OffsetDateTime>)> =
        sqlx::query_as(sql!(
            "SELECT lifecycle_changed_at, active_node_id, placement_changed_at
               FROM sandboxes
              WHERE id = $1 AND lifecycle = 'deleting'
                FOR NO KEY UPDATE"
        ))
        .bind(sandbox_id)
        .fetch_optional((&mut tx).into_sqlx())
        .await?;
    // With no row locked, the write below could reach a newer delete.
    let Some((marked_at, active_node_id, placement_changed_at)) = marked else {
        return Ok(false);
    };
    let restored = restore_lifecycle_from_deleting(&mut tx, sandbox_id, lifecycle).await?;
    let capture_counts = matches!(
        lifecycle,
        SandboxLifecycle::Started
            | SandboxLifecycle::Paused
            | SandboxLifecycle::Suspending
            | SandboxLifecycle::Suspended
    );
    let untouched = mark
        .filter(|mark| {
            marked_at == mark.marked_at
                && active_node_id == mark.before.active_node_id
                && placement_changed_at == mark.before.placement_changed_at
        })
        .map(|mark| mark.before);
    if let Some(before) = untouched
        && restored
        && capture_counts
    {
        sqlx::query(sql!(
            "UPDATE sandboxes
                SET lifecycle_changed_at = $2, evacuation_restore_target = $3,
                    restore_attempt_count = $4, next_restore_attempt_at = $5
              WHERE id = $1"
        ))
        .bind(sandbox_id)
        .bind(before.lifecycle_changed_at)
        .bind(before.evacuation_restore_target)
        .bind(before.restore_attempt_count)
        .bind(before.next_restore_attempt_at)
        .execute((&mut tx).into_sqlx())
        .await?;
    }
    tx.commit().await?;
    Ok(restored)
}

/// Delete a central sandbox and every non-FK reconcile row in one transaction.
///
/// Writes an **operation step**: it is the last step of each caller's
/// teardown or rollback. It has no lifecycle predicate of its own; each
/// caller decides the sandbox may go and keeps the locks and transaction that
/// decision rests on. A missing `sandboxes` row is not an error, and no
/// statement checks a row count: the row delete then matches nothing, but the
/// statements keyed by the sandbox id (observed state, reconcile state,
/// claimed warm-pool slots) still remove any rows left for it.
///
/// Reconcile queue, observed-status, and condition rows are not foreign-keyed
/// to `sandboxes`, so callers must remove them explicitly. Snapshot storage
/// locations intentionally survive their snapshot: detach and timestamp them
/// first so the S3 orphan sweeper can reclaim the bytes after snapshot rows
/// cascade. Several API, controller and receipt-consumer delete paths share
/// this helper. Others still write their own statements (the API's
/// create-failure and create-rollback deletes, tombstone retention,
/// internal-api's absent-stopped publish), so a cleanup rule added here does
/// not reach them.
///
/// Every statement here is a plain `UPDATE`/`DELETE` — no `NOWAIT`, no lock
/// bound. That is fine for the callers that open a fresh transaction per
/// sandbox, because there is nothing else of theirs to block. A caller that
/// already holds unrelated row locks in the same transaction, such as one
/// draining a batch of sandboxes, has to bound its own waits first (a
/// transaction-local `lock_timeout`) and classify the resulting `55P03` as
/// retryable; otherwise one contended row stalls everything it holds.
///
/// The caller must pass its open transaction.
pub async fn delete_with_dependents<C>(tx: &mut C, sandbox_id: SandboxId) -> Result<(), DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let cleanup_refs = sandbox_reconcile_cleanup_refs(sandbox_id);
    observed_states::delete(&mut *tx, sandbox_id).await?;
    delete_reconcile_state_for_elements(&mut *tx, &cleanup_refs).await?;
    sqlx::query(sql!(
        "UPDATE snapshot_storage_locations
         SET snapshot_id = NULL, orphaned_at = NOW()
         WHERE snapshot_id IN (SELECT id FROM snapshots WHERE sandbox_id = $1)"
    ))
    .bind(sandbox_id.as_uuid())
    .execute((&mut *tx).into_sqlx())
    .await?;
    // Warm-pool slot receipts are not foreign-keyed to `sandboxes` either
    // (the reservation predates the sandbox row), and a receipt whose sandbox
    // row is gone is unreachable by the suspended-fossil drain, which joins
    // on the sandbox row. Retire it with the sandbox; the state guard inside
    // the verb leaves open (`warming`/`ready`) and `cleanup_pending` slots
    // alone.
    pplx_space_cluster_pool::WarmPoolStore::delete_claimed_slots_for_retired_executions(
        &mut *tx,
        &[sandbox_id],
    )
    .await?;
    sqlx::query(sql!("DELETE FROM sandboxes WHERE id = $1"))
        .bind(sandbox_id.as_uuid())
        .execute(tx.into_sqlx())
        .await?;
    Ok(())
}
