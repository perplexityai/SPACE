//! Stored-lifecycle matrix seeds: one row per value a writer × lifecycle
//! table sweeps, as `pplx_space_sandbox_store::test_support`'s
//! `stored_lifecycle_matrix` lists them.
//!
//! A matrix stores each value of the stored vocabulary, plus the
//! `NON_CANONICAL_ROWS` the CHECK-less column can hold, on an otherwise
//! fixed row, so the lifecycle is the only variable. Verbs reach many of
//! those values only through rows shaped differently from the matrix's
//! fixed one, and none reaches the non-canonical ones, so the matrix writes
//! the value itself.

use pplx_space_accounts::NodeId;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use time::OffsetDateTime;

use crate::{DbError, Executor, wrote_a_row};

/// Store `stored`, a matrix row's value, as `sandbox_id`'s lifecycle,
/// through the lifecycle triggers. Fails with `DbErrorKind::NotFound` when
/// the row doesn't exist.
///
/// Stands in for whichever writer leaves a row in that lifecycle, from the
/// transition verbs to an older release's write of a non-canonical
/// spelling. The triggers restamp `lifecycle_changed_at`; see
/// [`stored_lifecycle_keeping_its_stamp`] to keep it.
pub async fn stored_lifecycle(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    stored: &str,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!("UPDATE sandboxes SET lifecycle = $2 WHERE id = $1"))
            .bind(sandbox_id)
            .bind(stored)
            .execute(executor.into_sqlx())
            .await?,
    )
}

/// [`stored_lifecycle`], then put `lifecycle_changed_at` back to
/// `changed_at`, the stamp the row had before, so a reader that compares a
/// snapshot's age with it sees the seeded shape's age. Fails with
/// `DbErrorKind::NotFound` when the row doesn't exist. The caller must pass
/// its open transaction; both statements run in it.
///
/// Stands in for the same writers as [`stored_lifecycle`], on a row whose
/// lifecycle clock the matrix holds fixed: the lifecycle trigger stamps
/// `NOW()` on every change, which no verb skips.
pub async fn stored_lifecycle_keeping_its_stamp<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    stored: &str,
    changed_at: OffsetDateTime,
) -> Result<(), DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    stored_lifecycle(&mut *tx, sandbox_id, stored).await?;
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandboxes SET lifecycle_changed_at = $2 WHERE id = $1"
        ))
        .bind(sandbox_id)
        .bind(changed_at)
        .execute((&mut *tx).into_sqlx())
        .await?,
    )
}

/// Place `sandbox_id`'s row on `active` with `target` as its target node, an
/// hour ago, and set the `'stopped'` evacuation marker when `marked` (else
/// clear it). Fails with `DbErrorKind::NotFound` when the row doesn't exist.
/// Leaves the lifecycle alone, so the marker-clearing trigger keeps the
/// marker whatever the matrix row stored.
///
/// Stands in for a pod placement (`wake::record_pod_node_placement`) an
/// hour old, followed, when `marked`, by the drain's stopped evacuation
/// claim (`drain::claim_stopped_evacuation`), on a row in any stored
/// lifecycle. The placement verb stamps `NOW()` and sets both node columns
/// to one node, and the claim takes only a `stopped` row; the matrix needs
/// the two nodes told apart and the marker on every stored value.
pub async fn placed_an_hour_ago(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    active: NodeId,
    target: NodeId,
    marked: bool,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandboxes
            SET placement = 'on_node',
                active_node_id = $2,
                target_node_id = $3,
                placement_changed_at = NOW() - INTERVAL '1 hour',
                evacuation_restore_target = CASE WHEN $4 THEN 'stopped' END
          WHERE id = $1"
        ))
        .bind(sandbox_id)
        .bind(active)
        .bind(target)
        .bind(marked)
        .execute(executor.into_sqlx())
        .await?,
    )
}
