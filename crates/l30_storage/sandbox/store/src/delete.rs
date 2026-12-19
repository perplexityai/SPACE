//! A sandbox delete's writes: the `deleting` intent, the compensation that
//! puts the previous lifecycle back when the delete fails, and the hard
//! delete of the row with the dependents it clears in the same transaction
//! (observed state, reconcile state and claimed warm-pool slots are deleted,
//! and snapshot storage locations are detached). The observed state and the
//! reconcile state's observed-status and condition rows are
//! `pplx-space-sandbox-teardown`'s, and its queued refs
//! `pplx-space-cluster-trigger-queue`'s; teardown's verbs delete all of them in
//! the same transaction.

use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
use pplx_space_node_model::SubstrateKind;
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};

use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_teardown::{
    delete_reconcile_state_for_elements, observed_states, sandbox_reconcile_cleanup_refs,
};
use pplx_space_sql_locator::sql;
use time::OffsetDateTime;

use crate::StoredSandboxLifecycle;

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
    sqlx::query(sql!(
        "UPDATE sandboxes
         SET lifecycle = 'deleting',
             lifecycle_changed_at = CASE
                 WHEN lifecycle = 'deleting'
                 THEN GREATEST(NOW(), lifecycle_changed_at + INTERVAL '1 microsecond')
                 ELSE NOW()
             END
         WHERE id = $1"
    ))
    .bind(sandbox_id)
    .execute(tx.into_sqlx())
    .await?;
    Ok(())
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
/// `NULL` lease while an upgrade is still in flight. The API's compensations
/// run it on the pool after the intent's transaction has committed, with no row
/// lock held, so `false` means no row with this id is in `deleting` or an
/// unsettled runtime-upgrade dispatch owns it. Telling those apart is the
/// caller's job.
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
