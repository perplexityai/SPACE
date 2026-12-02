//! Writer × stored-lifecycle matrices for the two writes that end a row's
//! placement after its pods are torn down: the unplace every pod-tracking
//! cleanup ends with (`clear_pod_tracking_in`), under both placement clocks,
//! and the drain's release of a stopped evacuation's node
//! (`release_stopped_evacuation_placement`). Each runs against each shape a
//! drain can leave on the row. The expected tables are written out rather
//! than derived from the statements.

use std::future::Future;

use futures_util::StreamExt as _;
use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::publish_ready_disk_artifact;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_store::test_support::stored_lifecycle_matrix;
use pplx_space_snapshot_model::LocalArtifactId;

use super::*;

/// What a drain can have left on the row before the write runs.
#[derive(Debug, Clone, Copy)]
struct Shape {
    /// The `'stopped'` evacuation marker, which the drain's claim sets.
    marked: bool,
    /// A durable pinned disk artifact, which the drain publishes.
    durable: bool,
    /// An active execution, which a `start` holds.
    executing: bool,
}

impl Shape {
    const NEITHER: Self = Self::new(false, false, false);
    const MARKED: Self = Self::new(true, false, false);
    const DURABLE: Self = Self::new(false, true, false);
    const PUBLISHED: Self = Self::new(true, true, false);
    const STARTING: Self = Self::new(true, true, true);

    const fn new(marked: bool, durable: bool, executing: bool) -> Self {
        Self {
            marked,
            durable,
            executing,
        }
    }
}

/// The unplace on each shape: it refuses every `stopped` row, including one
/// the drain has marked and published, since a start may have written to the
/// rootfs since. `B` and `P` are the bump and preserve clocks. `A`: the row is
/// unplaced; `.`: every placement column is left as it was.
const UNPLACE_EXPECTED: &[&str] = &[
    // shape:        neither marked  durable published
    // clock:        B   P   B   P   B   P   B   P
    "created         A   A   A   A   A   A   A   A",
    "creating        A   A   A   A   A   A   A   A",
    "starting        A   A   A   A   A   A   A   A",
    "started         A   A   A   A   A   A   A   A",
    "restoring       A   A   A   A   A   A   A   A",
    "pausing         A   A   A   A   A   A   A   A",
    "paused          A   A   A   A   A   A   A   A",
    "resuming        A   A   A   A   A   A   A   A",
    "suspending      A   A   A   A   A   A   A   A",
    "suspended       A   A   A   A   A   A   A   A",
    "stopping        A   A   A   A   A   A   A   A",
    "stopped         .   .   .   .   .   .   .   .",
    "deleting        A   A   A   A   A   A   A   A",
    "checkpointing   A   A   A   A   A   A   A   A",
    "quarantined     A   A   A   A   A   A   A   A",
    "failed          A   A   A   A   A   A   A   A",
    "deleted         A   A   A   A   A   A   A   A",
    "bogus           A   A   A   A   A   A   A   A",
    "_Suspended_     A   A   A   A   A   A   A   A",
];

/// The release on each shape: only a `stopped` row the drain has marked and
/// published, with no execution a start holds. Same marks as above; the
/// release always bumps the clock.
const RELEASE_EXPECTED: &[&str] = &[
    // shape:        neither marked durable published starting
    "created         .       .      .       .         .",
    "creating        .       .      .       .         .",
    "starting        .       .      .       .         .",
    "started         .       .      .       .         .",
    "restoring       .       .      .       .         .",
    "pausing         .       .      .       .         .",
    "paused          .       .      .       .         .",
    "resuming        .       .      .       .         .",
    "suspending      .       .      .       .         .",
    "suspended       .       .      .       .         .",
    "stopping        .       .      .       .         .",
    "stopped         .       .      .       A         .",
    "deleting        .       .      .       .         .",
    "checkpointing   .       .      .       .         .",
    "quarantined     .       .      .       .         .",
    "failed          .       .      .       .         .",
    "deleted         .       .      .       .         .",
    "bogus           .       .      .       .         .",
    "_Suspended_     .       .      .       .         .",
];

/// The `sandboxes` columns both writes set.
#[derive(Debug, PartialEq, Eq)]
struct PlacementColumns {
    placement: String,
    active_node_id: Option<NodeId>,
    target_node_id: Option<NodeId>,
    placement_changed_at: Option<OffsetDateTime>,
}

async fn placement_columns(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<PlacementColumns> {
    let sandbox = pplx_space_sandbox_store::debug_reads::record(pool, sandbox_id)
        .await?
        .ok_or("the seeded sandbox row exists")?;
    Ok(PlacementColumns {
        placement: sandbox.placement,
        active_node_id: sandbox.active_node_id,
        target_node_id: sandbox.target_node_id,
        placement_changed_at: sandbox.placement_changed_at,
    })
}

/// A placed row in `stored`, with an hour-old placement clock, in `shape`.
async fn seed(
    fixture: &PostgresStore,
    stored: &str,
    shape: Shape,
) -> TestResult<(SandboxId, PlacementColumns)> {
    let pool = &fixture.pool;
    let sandbox_id = SandboxId::new();
    insert_sandbox(pool, sandbox_id, stored).await?;
    // Leaves the lifecycle alone, so the marker-clearing trigger keeps the
    // marker on every stored value.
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
    .bind(NodeId::new())
    .bind(NodeId::new())
    .bind(shape.marked)
    .execute(pool)
    .await?;
    if shape.durable {
        publish_ready_disk_artifact(
            pool,
            sandbox_id,
            LocalArtifactId::new(),
            "s3://space-test/unplace-matrix-disk?region=us-east-1",
        )
        .await?;
    }
    if shape.executing {
        fixture
            .store
            .ensure_active_execution_row(sandbox_id)
            .await?;
    }
    Ok((sandbox_id, placement_columns(pool, sandbox_id).await?))
}

/// The tests each matrix deals its cells into by position, one per `shard`
/// value from 0 to `SHARDS - 1`, so every cell, a new one included, lands in
/// exactly one of them. Each cell seeds its own sandbox and checks it in
/// about twenty round trips to Postgres; one after another, the unplace
/// matrix's 152 cells took two seconds and more on a loaded CI runner.
const SHARDS: usize = 4;
// Both tests below list their shards as `#[values(0, 1, 2, 3)]`, which can't
// name `SHARDS`; a mismatch would silently skip cells, so changing one without
// the other fails to compile.
const _: () = assert!(
    SHARDS == 4,
    "update both `#[values]` shard lists to match SHARDS"
);

/// The cells a shard checks at once, each on its own connection, so both
/// matrices' shards running together hold 64 connections.
const CONCURRENT_CELLS: usize = 8;

/// The fixture for a matrix: one connection per concurrent cell, since a cell
/// holds at most one at a time.
async fn matrix_store() -> TestResult<PostgresStore> {
    postgres_store_with_max_connections(CONCURRENT_CELLS as u32).await
}

/// Runs `check` on `shard`'s cells, [`CONCURRENT_CELLS`] at a time, and
/// returns the mismatches it reports, in table order.
async fn shard_mismatches<C, F>(
    shard: usize,
    cells: impl IntoIterator<Item = C>,
    check: impl FnMut(C) -> F,
) -> TestResult<Vec<String>>
where
    F: Future<Output = TestResult<Option<String>>>,
{
    let cells = cells.into_iter().skip(shard).step_by(SHARDS);
    let checked: Vec<_> = futures_util::stream::iter(cells)
        .map(check)
        .buffered(CONCURRENT_CELLS)
        .collect()
        .await;
    let mut mismatches = Vec::new();
    for mismatch in checked {
        mismatches.extend(mismatch?);
    }
    Ok(mismatches)
}

/// Whether `after` is `before` unplaced, with the clock bumped or kept.
fn unplaced(before: &PlacementColumns, after: &PlacementColumns, clock: PlacementClock) -> bool {
    let clock_matches = match clock {
        PlacementClock::Bump => after.placement_changed_at > before.placement_changed_at,
        PlacementClock::Preserve => after.placement_changed_at == before.placement_changed_at,
    };
    after.placement == "unplaced"
        && after.active_node_id.is_none()
        && after.target_node_id.is_none()
        && clock_matches
}

#[rstest::rstest]
#[tokio::test(flavor = "current_thread")]
async fn pod_teardown_never_unplaces_a_stopped_row(
    #[values(0, 1, 2, 3)] shard: usize,
) -> TestResult {
    let fixture = &matrix_store().await?;
    let pool = &fixture.pool;
    let columns = [
        (Shape::NEITHER, PlacementClock::Bump),
        (Shape::NEITHER, PlacementClock::Preserve),
        (Shape::MARKED, PlacementClock::Bump),
        (Shape::MARKED, PlacementClock::Preserve),
        (Shape::DURABLE, PlacementClock::Bump),
        (Shape::DURABLE, PlacementClock::Preserve),
        (Shape::PUBLISHED, PlacementClock::Bump),
        (Shape::PUBLISHED, PlacementClock::Preserve),
    ];

    let cells = stored_lifecycle_matrix(columns, UNPLACE_EXPECTED)
        .into_iter()
        .flat_map(|(stored, cells)| cells.map(|(column, expect)| (stored, column, expect)));

    let mismatches = shard_mismatches(
        shard,
        cells,
        |(stored, (shape, clock), expect)| async move {
            let (sandbox_id, before) = seed(fixture, stored, shape).await?;
            let mut cleanup = Db::from(pool.clone()).begin().await?;
            assert!(
                K8sStore::lock_sandbox_for_execution_mutation_in(&mut cleanup, sandbox_id).await?
            );
            fixture
                .store
                .clear_pod_tracking_in(&mut cleanup, sandbox_id, clock)
                .await?;
            cleanup.commit().await?;

            let after = placement_columns(pool, sandbox_id).await?;
            let row_matches = if expect.applies() {
                unplaced(&before, &after, clock)
            } else {
                after == before
            };
            Ok((!row_matches)
                .then(|| format!("{shape:?} {clock:?} from {stored:?}: {before:?} -> {after:?}")))
        },
    )
    .await?;
    assert!(mismatches.is_empty(), "{mismatches:#?}");
    Ok(())
}

#[rstest::rstest]
#[tokio::test(flavor = "current_thread")]
async fn the_drain_releases_only_a_published_stopped_row_nothing_runs_in(
    #[values(0, 1, 2, 3)] shard: usize,
) -> TestResult {
    let fixture = &matrix_store().await?;
    let pool = &fixture.pool;
    let columns = [
        Shape::NEITHER,
        Shape::MARKED,
        Shape::DURABLE,
        Shape::PUBLISHED,
        Shape::STARTING,
    ];

    let cells = stored_lifecycle_matrix(columns, RELEASE_EXPECTED)
        .into_iter()
        .flat_map(|(stored, cells)| cells.map(|(shape, expect)| (stored, shape, expect)));

    let mismatches = shard_mismatches(shard, cells, |(stored, shape, expect)| async move {
        let (sandbox_id, before) = seed(fixture, stored, shape).await?;
        let source = before
            .active_node_id
            .expect("the seed places every row on a node");
        let released = fixture
            .store
            .release_stopped_evacuation_placement(sandbox_id, source)
            .await?;

        let after = placement_columns(pool, sandbox_id).await?;
        let row_matches = if expect.applies() {
            unplaced(&before, &after, PlacementClock::Bump)
        } else {
            after == before
        };
        Ok((released != expect.applies() || !row_matches).then(|| {
            format!("{shape:?} from {stored:?}: released {released}, {before:?} -> {after:?}")
        }))
    })
    .await?;
    assert!(mismatches.is_empty(), "{mismatches:#?}");
    Ok(())
}

/// The release gives up only the node the drain confirmed holds the copy. A
/// published `stopped` row is refused from any other node and left as it was,
/// then released from its own. A retry from that node then converges without
/// moving the placement clock the first release stamped, which the restore
/// sweep's stopped arm orders on.
#[tokio::test(flavor = "current_thread")]
async fn the_release_is_bound_to_its_source_node_and_a_retry_keeps_its_clock() -> TestResult {
    let fixture = postgres_store().await?;
    let pool = &fixture.pool;
    let (sandbox_id, before) = seed(&fixture, "stopped", Shape::PUBLISHED).await?;
    let source = before
        .active_node_id
        .expect("the seed places every row on a node");

    assert!(
        !fixture
            .store
            .release_stopped_evacuation_placement(sandbox_id, NodeId::new())
            .await?,
        "a release naming another node must refuse"
    );
    assert_eq!(placement_columns(pool, sandbox_id).await?, before);

    assert!(
        fixture
            .store
            .release_stopped_evacuation_placement(sandbox_id, source)
            .await?
    );
    let released = placement_columns(pool, sandbox_id).await?;
    assert!(unplaced(&before, &released, PlacementClock::Bump));

    assert!(
        fixture
            .store
            .release_stopped_evacuation_placement(sandbox_id, source)
            .await?,
        "a retry after the release must converge"
    );
    assert_eq!(
        placement_columns(pool, sandbox_id).await?,
        released,
        "and must leave the released row, clock included, as the first release left it"
    );
    Ok(())
}

/// The unplace's `stopped` refusal compares the stored value exactly, as the
/// drain's resident guards do, so a padded `' Stopped '` is unplaced like any
/// other value that isn't `stopped`. No drain guard counts such a row as a
/// stopped resident either, so the two agree on it.
#[tokio::test(flavor = "current_thread")]
async fn a_padded_stopped_value_is_unplaced_like_any_value_that_is_not_stopped() -> TestResult {
    let fixture = postgres_store().await?;
    let pool = &fixture.pool;
    let (sandbox_id, before) = seed(&fixture, " Stopped ", Shape::PUBLISHED).await?;
    let mut cleanup = Db::from(pool.clone()).begin().await?;
    assert!(K8sStore::lock_sandbox_for_execution_mutation_in(&mut cleanup, sandbox_id).await?);
    fixture
        .store
        .clear_pod_tracking_in(&mut cleanup, sandbox_id, PlacementClock::Bump)
        .await?;
    cleanup.commit().await?;
    assert!(unplaced(
        &before,
        &placement_columns(pool, sandbox_id).await?,
        PlacementClock::Bump
    ));
    Ok(())
}
