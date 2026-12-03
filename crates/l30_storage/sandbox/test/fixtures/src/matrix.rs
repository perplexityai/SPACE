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
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID};
use pplx_space_node_model::SubstrateKind;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use time::OffsetDateTime;
use uuid::Uuid;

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

/// Insert a Direct sandbox `sandbox_id` of the migrations' seed user and org,
/// `on_node` on `active_node_id`, of template `seed`, with `stored`, a matrix
/// row's value, as its lifecycle.
///
/// Stands in for whichever writer leaves a Direct row on its node in that
/// lifecycle, as [`stored_lifecycle`] does for an existing row: a sweep over
/// the stored vocabulary and the non-canonical rows reads each value on the
/// same row, and verbs reach many of them only on rows shaped differently.
pub async fn direct_row_on_node(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    active_node_id: NodeId,
    stored: &str,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "INSERT INTO sandboxes (
             id, user_id, org_id, managed_by, lifecycle, placement,
             active_node_id, template_id, content_hash, network_policy_generation
         )
         VALUES ($1, $2, $3, 'space', $4, 'on_node', $5, 'seed', 'hash-seed', 1)"
        ))
        .bind(sandbox_id)
        .bind(SEED_USER_ID)
        .bind(SEED_ORG_ID)
        .bind(stored)
        .bind(active_node_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Insert a Kubernetes sandbox `sandbox_id` of the migrations' seed user and
/// org with `stored`, a matrix row's value, as its lifecycle: `on_node` on
/// `placed_on` when given, else unplaced, and holding `restore_lease_token`
/// for five minutes when given.
///
/// Stands in for whichever writer leaves a row in that lifecycle, as
/// [`stored_lifecycle`] does, on the shapes a create's finalize meets: an
/// unplaced row, one on a node, and one a restore-shaped create leases
/// (`create::insert_unplaced` with its restore operation's token, which
/// writes only `restoring`). The matrix crosses every stored value with
/// each shape.
pub async fn kubernetes_row_for_finalize(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    stored: &str,
    placed_on: Option<NodeId>,
    restore_lease_token: Option<Uuid>,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "INSERT INTO sandboxes (
                     id, user_id, org_id, managed_by, lifecycle, placement, active_node_id,
                     network_policy_generation, restore_lease_token, restore_lease_expires_at
                 )
                 VALUES (
                     $1, $2, $3, 'k8s', $4,
                     CASE WHEN $5::uuid IS NULL THEN 'unplaced' ELSE 'on_node' END, $5, 1,
                     $6, CASE WHEN $6::uuid IS NULL THEN NULL ELSE NOW() + INTERVAL '5 minutes' END
                 )"
        ))
        .bind(sandbox_id)
        .bind(SEED_USER_ID)
        .bind(SEED_ORG_ID)
        .bind(stored)
        .bind(placed_on)
        .bind(restore_lease_token)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// One row [`node_hold_cells`] inserts.
#[derive(Clone, Copy, Debug)]
pub struct NodeHoldCell<'a> {
    pub id: SandboxId,
    pub node: NodeId,
    /// A matrix row's value.
    pub lifecycle: &'a str,
    /// Whether `node` is the row's `active_node_id`.
    pub active: bool,
    /// Whether `node` is the row's `target_node_id`.
    pub target: bool,
    /// The `evacuation_restore_target` marker.
    pub marker: Option<&'a str>,
}

/// Insert one `managed_by` sandbox of the migrations' seed user and org per
/// cell, in one statement, failing with `DbErrorKind::NotFound` when `cells`
/// is empty: the cell's lifecycle and marker, its node as the
/// active node, the target node, both or neither, placed two hours ago and
/// its lifecycle changed an hour ago, with placement text `placed`.
///
/// Stands in for whichever writers leave a row in each cell of a node-holds
/// sweep: every stored lifecycle crossed with each node column and marker,
/// settled before the census that proves absence. The writers reach most
/// cells only on rows shaped differently (the marker's claim takes only a
/// resident row, a placement sets both node columns), and none writes
/// `placed`, which no reader of these cells reads.
pub async fn node_hold_cells(
    executor: impl Executor<'_>,
    cells: &[NodeHoldCell<'_>],
    managed_by: SubstrateKind,
) -> Result<(), DbError> {
    let ids: Vec<Uuid> = cells.iter().map(|cell| cell.id.as_uuid()).collect();
    let nodes: Vec<Uuid> = cells.iter().map(|cell| cell.node.as_uuid()).collect();
    let lifecycles: Vec<&str> = cells.iter().map(|cell| cell.lifecycle).collect();
    let active: Vec<bool> = cells.iter().map(|cell| cell.active).collect();
    let target: Vec<bool> = cells.iter().map(|cell| cell.target).collect();
    let markers: Vec<Option<&str>> = cells.iter().map(|cell| cell.marker).collect();
    let inserted = sqlx::query(sql!(
        "INSERT INTO sandboxes (
             id, user_id, org_id, lifecycle, placement, managed_by,
             active_node_id, target_node_id, evacuation_restore_target,
             placement_changed_at, lifecycle_changed_at, network_policy_generation
         )
         SELECT c.id, $7, $8, c.lifecycle, 'placed', $9,
                CASE WHEN c.active THEN c.node END, CASE WHEN c.target THEN c.node END,
                c.marker, NOW() - INTERVAL '2 hours', NOW() - INTERVAL '1 hour', 1
           FROM UNNEST($1::UUID[], $2::UUID[], $3::TEXT[], $4::BOOL[], $5::BOOL[], $6::TEXT[])
                AS c(id, node, lifecycle, active, target, marker)"
    ))
    .bind(&ids)
    .bind(&nodes)
    .bind(&lifecycles)
    .bind(&active)
    .bind(&target)
    .bind(&markers)
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .bind(managed_by)
    .execute(executor.into_sqlx())
    .await?;
    wrote_a_row(inserted)
}
