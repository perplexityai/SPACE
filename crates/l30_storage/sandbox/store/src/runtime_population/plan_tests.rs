//! Plan-cost regression coverage for [`sandbox_population`].
//!
//! Functional equivalence across cohorts is covered by [`super::tests`]; this
//! module bounds plan work and buffer growth through
//! [`pplx_space_db_test_fixtures::plan`] under both `force_custom_plan` and
//! `force_generic_plan`:
//! - [`sandbox_population_handles_rows_and_blocks_linear_in_fleet_size`] sweeps
//!   four `suspended`-Kubernetes-heavy multi-substrate fleet sizes
//!   ([`FLEET_SCALES`], `12x` span) below PostgreSQL's parallel-scan threshold,
//!   bounding per-sandbox repeated work, per-sandbox buffer accesses at scale
//!   (catching per-sandbox `Nested Loop` snapshot probes on Cohort 3 as well as
//!   `idx_snapshots_state_type` skip scans), and linear buffer growth across
//!   the full `12x` span.
//! - [`skewed_fleet_skips_inactive_probes_and_gates_failed_laterals`] sweeps
//!   four stopped- and tombstone-heavy fleet sizes
//!   ([`SKEWED_INACTIVE_SANDBOX_SCALES`], `12x` span) around a fixed
//!   `45`-snapshot `suspended` and `restoring` slice across Cohorts 2, 3, and 4
//!   plus a fixed `failed` slice covering gated, `repair.eligible = FALSE`, and
//!   `repair.eligible = TRUE` rows, bounding repeated work, total rows handled,
//!   and buffer/repeated-row growth across the `12x` inactive-history increase
//!   so probing `snapshots` per inactive sandbox, walking
//!   `idx_snapshots_state_type` over inactive history, scanning `snapshots`
//!   sequentially when active cohorts are tiny, or dropping Cohort 5's
//!   `One-Time Filter`s all trip the bounds.

use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::plan::{PLAN_CACHE_MODES, PlanNode, explain_prepared};
use pplx_space_db_test_fixtures::{
    SEED_ORG_ID, SEED_USER_ID, insert_ready_worker_node, physical_table, try_pg_test_db,
};
use pplx_space_node_model::SubstrateKind;
use pplx_space_postgres_pool::Db;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;

use super::{SANDBOX_POPULATION_QUERY, sandbox_population_snapshot};

/// Four fleet sizes spanning `12x` (`>= 10x`) while staying below PostgreSQL's
/// `8MB` `min_parallel_table_scan_size` so `Actual Loops` reflects join
/// repetition rather than worker count. Each `100`-row stride is `88%` Cohort 3
/// (`suspended` Kubernetes) plus Cohorts 1, 2, 4, 5 and `deleted` tombstones.
const FLEET_SCALES: [i32; 4] = [200, 600, 1_200, 2_400];

/// Upper bound on repeated-node rows handled per seeded sandbox across
/// [`FLEET_SCALES`]. `PlanNode::repeated_rows_handled` counts both `loops > 1`
/// nodes and hash/merge join pairs: set-based Cohort 3 (`Hash Join Inner` +
/// `Hash Join Right`) handles `~3.6` rows/sandbox, whereas a per-sandbox
/// `LATERAL` probe on Cohort 3 handles `~8.6+` and a non-sandbox index scan
/// handles dozens to hundreds.
const MAX_MIXED_REPEATED_ROWS_PER_SANDBOX: f64 = 5.5;

/// Upper bound on buffer accesses per sandbox at the largest [`FLEET_SCALES`]
/// point (`2,400` sandboxes). Set-based hash joins scan `sandboxes`,
/// `snapshots`, and `snapshot_storage_locations` once (`~0.66`–`0.68`
/// blocks/sandbox), whereas a per-sandbox `Nested Loop` probe on Cohort 3 walks
/// both snapshot B-trees per `suspended` row (`> 6.0` blocks/sandbox).
const MAX_LARGE_FLEET_BLOCKS_PER_SANDBOX: f64 = 1.8;

/// Maximum buffer-touch growth across the `12x` (`200 -> 2,400`) fleet sweep.
/// Linear scans grow proportionally (`~11.7x`–`12.9x` once past small-table
/// overhead); quadratic range walks grow toward `12 * 12` (`144x`).
const MAX_MIXED_BLOCK_GROWTH: f64 = 16.0;

/// Initial skewed-fleet size (`150` `stopped`, `50` `deleted`, `25`
/// `suspended`/`restoring` across Cohorts 2 [`4`], 3 [`17`], and 4 [`4`]
/// carrying `45` historical snapshots each, and `75` `failed` sandboxes [`55`
/// gated before `repair`, `15` with `repair.eligible = FALSE`, and `5`
/// repairable with `repair.eligible = TRUE`]).
const SKEWED_BASE_SANDBOXES: i32 = 300;

/// Four inactive-sandbox counts (`150` `stopped` + `50..=2,250` `deleted`
/// tombstones, `3` historical snapshots and `2` Kubernetes execution rows each)
/// spanning `12x` (`600 -> 1,800 -> 3,600 -> 7,200` inactive snapshots on
/// distinct `sandbox_id`s while active Cohorts 2–5 stay fixed). Cohort 3 probes
/// `idx_snapshots_sandbox_ready_latest_covering` and
/// `idx_snapshot_storage_locations_snapshot_id_unique` for only its `17`
/// `suspended` sandboxes instead of scanning `7,200` inactive snapshots, so
/// repeated work stays independent of inactive history.
const SKEWED_INACTIVE_SANDBOX_SCALES: [i32; 4] = [200, 600, 1_200, 2_400];

/// Upper bound on repeated-node rows across [`SKEWED_INACTIVE_SANDBOX_SCALES`]
/// (`~2,145`–`3,020` repeated rows across the fixed active cohorts). Scanning
/// inactive `snapshots` on Cohort 3, dropping Cohort 2's
/// `sn.type || '' = 'full'` barrier (`idx_snapshots_state_type`), or dropping
/// Cohort 5's `One-Time Filter`s across the `70` non-repairable `failed`
/// sandboxes all push repeated work past this bound.
const MAX_SKEWED_REPEATED_ROWS: f64 = 3_800.0;

/// Upper bound on total rows handled at the largest skewed scale (`2,400`
/// inactive sandboxes = `7,200` inactive snapshots; `~6,638` total rows in
/// practice because only Cohort 1 scans `sandboxes` and no cohort scans inactive
/// `snapshots`, `snapshot_storage_locations`, or `sandbox_k8s_executions`).
/// Scanning inactive snapshots or executions jumps past `11,000` rows.
const MAX_SKEWED_LARGE_TOTAL_ROWS: f64 = 8_500.0;

/// Maximum buffer-touch growth across the `12x` (`200 -> 2,400`) inactive-fleet
/// sweep (`~1.11x`–`1.13x` in practice from Cohort 1's sequential `sandboxes`
/// scan, versus `> 1.9x` if inactive `snapshots` or `snapshot_storage_locations`
/// heap pages are scanned).
const MAX_SKEWED_BLOCK_GROWTH: f64 = 1.35;

/// Maximum repeated-row growth across the `12x` (`200 -> 2,400`) inactive-fleet
/// sweep (`~0.74x`–`0.98x` across first-to-last scales because `deleted`
/// tombstones are excluded from Cohort 1 and active Cohorts 2–5 probe only their
/// `100` sandboxes).
const MAX_SKEWED_REPEATED_GROWTH: f64 = 1.15;

struct PlanMeasurement {
    plan_cache_mode: &'static str,
    blocks: f64,
    repeated: f64,
    total: f64,
    outline: String,
}

fn prepare_population() -> String {
    format!(
        "PREPARE plan_under_test(text, text) AS {}",
        SANDBOX_POPULATION_QUERY.as_str()
    )
}

fn execute_population() -> String {
    format!(
        "EXECUTE plan_under_test('{}', '{}')",
        SubstrateKind::Space.as_str(),
        SubstrateKind::Kubernetes.as_str(),
    )
}

#[tokio::test(flavor = "current_thread")]
async fn sandbox_population_handles_rows_and_blocks_linear_in_fleet_size() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = NodeId::new();
    insert_ready_worker_node(pool, node).await?;

    let mut seeded = 0;
    let mut sweep = Vec::with_capacity(FLEET_SCALES.len());
    for scale in FLEET_SCALES {
        let non_deleted = seed_mixed_fleet_range(pool, node, seeded + 1, scale).await?;
        seeded = scale;
        sweep.push((scale, measure_mixed_fleet(pool, scale, non_deleted).await?));
    }

    let &(small_scale, ref smallest) = sweep.first().expect("non-empty scales");
    let &(large_scale, ref largest) = sweep.last().expect("non-empty scales");
    for (small, large) in smallest.iter().zip(largest) {
        assert_eq!(small.plan_cache_mode, large.plan_cache_mode);
        let growth = large.blocks / small.blocks;
        assert!(
            growth <= MAX_MIXED_BLOCK_GROWTH,
            "sandbox_population ({}): touched {} blocks at {small_scale} sandboxes and {} at \
             {large_scale} sandboxes ({growth:.2}x, limit {MAX_MIXED_BLOCK_GROWTH}x). Larger plan:{}",
            small.plan_cache_mode,
            small.blocks,
            large.blocks,
            large.outline,
        );
        let blocks_per_sandbox = large.blocks / f64::from(large_scale);
        assert!(
            blocks_per_sandbox <= MAX_LARGE_FLEET_BLOCKS_PER_SANDBOX,
            "sandbox_population ({}, {large_scale} sandboxes): touched {} blocks \
             ({blocks_per_sandbox:.2}/sandbox, limit {MAX_LARGE_FLEET_BLOCKS_PER_SANDBOX}/sandbox; \
              Cohort 3 must switch to a set-based join rather than per-sandbox index probes). Plan:{}",
            large.plan_cache_mode,
            large.blocks,
            large.outline,
        );
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn skewed_fleet_skips_inactive_probes_and_gates_failed_laterals() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = NodeId::new();
    insert_ready_worker_node(pool, node).await?;
    let first_inactive = SKEWED_INACTIVE_SANDBOX_SCALES[0];
    let mut last_id = 0;
    let mut sweep = Vec::with_capacity(SKEWED_INACTIVE_SANDBOX_SCALES.len());
    for &inactive_scale in &SKEWED_INACTIVE_SANDBOX_SCALES {
        let target_id = SKEWED_BASE_SANDBOXES + inactive_scale - first_inactive;
        let non_deleted = seed_skewed_fleet_range(pool, node, last_id + 1, target_id, 3).await?;
        last_id = target_id;
        sweep.push((
            inactive_scale,
            measure_skewed_fleet(pool, non_deleted).await?,
        ));
    }

    for &(inactive_scale, ref measurements) in &sweep {
        for m in measurements {
            assert!(
                m.repeated <= MAX_SKEWED_REPEATED_ROWS,
                "skewed fleet ({}, {inactive_scale} inactive sandboxes): handled {} repeated rows \
                 (limit {MAX_SKEWED_REPEATED_ROWS}). Plan:{}",
                m.plan_cache_mode,
                m.repeated,
                m.outline,
            );
        }
    }

    let &(small_scale, ref smallest) = sweep.first().expect("non-empty scales");
    let &(large_scale, ref largest) = sweep.last().expect("non-empty scales");
    for (small, large) in smallest.iter().zip(largest) {
        assert_eq!(small.plan_cache_mode, large.plan_cache_mode);
        let block_growth = large.blocks / small.blocks;
        assert!(
            block_growth <= MAX_SKEWED_BLOCK_GROWTH,
            "skewed fleet ({}): touched {} blocks at {small_scale} inactive sandboxes and {} at \
             {large_scale} inactive sandboxes ({block_growth:.2}x, limit {MAX_SKEWED_BLOCK_GROWTH}x). Larger plan:{}",
            small.plan_cache_mode,
            small.blocks,
            large.blocks,
            large.outline,
        );
        let repeated_growth = large.repeated / small.repeated;
        assert!(
            repeated_growth <= MAX_SKEWED_REPEATED_GROWTH,
            "skewed fleet ({}): handled {} repeated rows at {small_scale} inactive sandboxes and \
             {} at {large_scale} inactive sandboxes ({repeated_growth:.2}x, limit {MAX_SKEWED_REPEATED_GROWTH}x). Larger plan:{}",
            small.plan_cache_mode,
            small.repeated,
            large.repeated,
            large.outline,
        );
        assert!(
            large.total <= MAX_SKEWED_LARGE_TOTAL_ROWS,
            "skewed fleet ({}, {large_scale} inactive sandboxes): handled {} total rows \
             (limit {MAX_SKEWED_LARGE_TOTAL_ROWS}). Plan:{}",
            large.plan_cache_mode,
            large.total,
            large.outline,
        );
    }
    Ok(())
}

async fn measure_plans(
    pool: &PgPool,
    non_deleted: i64,
    expected_recorded_failed: Option<i64>,
) -> TestResult<Vec<PlanMeasurement>> {
    let store_db = Db::from(pool.clone());
    let rows = sandbox_population_snapshot(&store_db).await?;
    assert_eq!(
        rows.iter().map(|row| row.sandboxes).sum::<i64>(),
        non_deleted
    );
    if let Some(expected_failed) = expected_recorded_failed {
        let recorded_failed: i64 = rows
            .iter()
            .filter(|row| row.lifecycle == "failed" && row.recorded)
            .map(|row| row.sandboxes)
            .sum();
        assert_eq!(recorded_failed, expected_failed);
    }

    let (prepare, execute) = (prepare_population(), execute_population());
    let mut out = Vec::with_capacity(PLAN_CACHE_MODES.len());
    for plan_cache_mode in PLAN_CACHE_MODES {
        let plan: PlanNode = explain_prepared(pool, &prepare, &execute, plan_cache_mode).await?;
        let (blocks, repeated, total) = (
            plan.blocks_touched(),
            plan.repeated_rows_handled(),
            plan.rows_handled(),
        );
        assert!(total > 0.0, "no rows parsed in {plan_cache_mode}");
        assert!(
            blocks > 0.0,
            "plan didn't report any buffer accesses:{}",
            plan.outline(),
        );
        out.push(PlanMeasurement {
            plan_cache_mode,
            blocks,
            repeated,
            total,
            outline: plan.outline(),
        });
    }
    Ok(out)
}

async fn measure_mixed_fleet(
    pool: &PgPool,
    sandboxes: i32,
    non_deleted: i64,
) -> TestResult<Vec<PlanMeasurement>> {
    let max_repeated = MAX_MIXED_REPEATED_ROWS_PER_SANDBOX * f64::from(sandboxes);
    let out = measure_plans(pool, non_deleted, None).await?;
    for m in &out {
        assert!(
            m.repeated <= max_repeated,
            "mixed fleet ({}, {sandboxes} sandboxes): handled {} repeated rows ({:.2}/sandbox, \
             limit {MAX_MIXED_REPEATED_ROWS_PER_SANDBOX}/sandbox). Plan:{}",
            m.plan_cache_mode,
            m.repeated,
            m.repeated / f64::from(sandboxes),
            m.outline,
        );
    }
    Ok(out)
}

async fn measure_skewed_fleet(pool: &PgPool, non_deleted: i64) -> TestResult<Vec<PlanMeasurement>> {
    measure_plans(pool, non_deleted, Some(25)).await
}

/// Seed `sandboxes` rows `first_sandbox..=last_sandbox` spanning all five
/// cohorts (plus `deleted` tombstones) with monotonic UUIDv7-shaped identifiers
/// and deterministic artifact pins computed up front so no post-insert `UPDATE`
/// creates dead heap tuples, then `VACUUM (ANALYZE)` every queried table so
/// planner statistics and visibility maps match steady state.
async fn seed_mixed_fleet_range(
    pool: &PgPool,
    node: NodeId,
    first_sandbox: i32,
    last_sandbox: i32,
) -> TestResult<i64> {
    let mut tx = pool.begin().await?;

    // Stride of 100 models a `suspended`-Kubernetes-heavy fleet (`88%` Cohort 3)
    // while exercising every other cohort and `deleted` tombstones:
    //   0..87  -> K8s suspended (marked + markerless)         [Cohort 3]
    //   88..90 -> stopped (k8s/space)                         [Cohort 1]
    //   91..92 -> deleted tombstones (k8s/space)              [excluded]
    //   93..95 -> started / creating (k8s), deleting (space)  [Cohort 1]
    //   96     -> Direct suspended                            [Cohort 2]
    //   97     -> Direct restoring                            [Cohort 2]
    //   98     -> K8s restoring / evacuating suspended        [Cohort 4]
    //   99     -> failed (Direct/live-obs, live-exec, repair) [Cohort 5]
    sqlx::query(sql!(
        "INSERT INTO sandboxes (
             id, user_id, org_id, lifecycle, placement, managed_by,
             evacuation_restore_target,
             current_local_artifact_id, current_local_artifact_kind, current_local_artifact_origin,
             created_at, updated_at, lifecycle_changed_at,
             placement_changed_at, network_policy_generation
         )
         SELECT ('01940000-0000-7000-8000-' || lpad(to_hex(g::bigint), 12, '0'))::uuid,
                $1,
                $2,
                CASE
                    WHEN g % 100 < 88 THEN 'suspended'
                    WHEN g % 100 < 91 THEN 'stopped'
                    WHEN g % 100 < 93 THEN 'deleted'
                    WHEN g % 100 = 93 THEN 'started'
                    WHEN g % 100 = 94 THEN 'creating'
                    WHEN g % 100 = 95 THEN 'deleting'
                    WHEN g % 100 = 96 THEN 'suspended'
                    WHEN g % 100 = 97 THEN 'restoring'
                    WHEN g % 100 = 98 AND (g / 100) % 2 = 0 THEN 'restoring'
                    WHEN g % 100 = 98 THEN 'suspended'
                    ELSE 'failed'
                END,
                'unplaced',
                CASE
                    WHEN g % 100 IN (88, 91, 95, 96, 97) THEN $3
                    WHEN g % 100 = 99 AND (g / 100) % 4 = 0 THEN $3
                    ELSE $4
                END,
                CASE
                    WHEN g % 100 = 98 AND (g / 100) % 2 = 1 THEN 'started'
                    ELSE NULL
                END,
                CASE
                    WHEN g % 100 < 44 OR (g % 100 = 99 AND (g / 100) % 4 = 3)
                        THEN ('01940002-0000-7000-8000-' || lpad(to_hex(g::bigint * 64 + 4), 12, '0'))::uuid
                    ELSE NULL
                END,
                CASE
                    WHEN g % 100 < 44 OR (g % 100 = 99 AND (g / 100) % 4 = 3) THEN 'full'
                    ELSE NULL
                END,
                CASE
                    WHEN g % 100 < 44 OR (g % 100 = 99 AND (g / 100) % 4 = 3) THEN 'suspend'
                    ELSE NULL
                END,
                TIMESTAMPTZ '2026-01-01 00:00:00+00' + g * INTERVAL '1 second',
                TIMESTAMPTZ '2026-01-02 00:00:00+00' + g * INTERVAL '1 second',
                TIMESTAMPTZ '2026-01-02 00:00:00+00' + g * INTERVAL '1 second',
                TIMESTAMPTZ '2026-01-01 12:00:00+00' + g * INTERVAL '1 second',
                1
           FROM generate_series($5, $6) AS g"
    ))
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .bind(SubstrateKind::Space)
    .bind(SubstrateKind::Kubernetes)
    .bind(first_sandbox)
    .bind(last_sandbox)
    .execute(&mut *tx)
    .await?;

    sqlx::query(sql!(
        "INSERT INTO sandbox_observed_states (
             sandbox_id, node_id, status, execution_metadata
         )
         SELECT ('01940000-0000-7000-8000-' || lpad(to_hex(g::bigint), 12, '0'))::uuid,
                $1,
                CASE
                    WHEN g % 100 = 99 AND (g / 100) % 4 >= 2 THEN 'failed'
                    ELSE 'running'
                END,
                jsonb_build_object('environment', 'env-' || (g % 8))
           FROM generate_series($2, $3) AS g
          WHERE g % 100 BETWEEN 88 AND 95 OR g % 100 = 99"
    ))
    .bind(node)
    .bind(first_sandbox)
    .bind(last_sandbox)
    .execute(&mut *tx)
    .await?;

    // Four snapshots per sandbox:
    //   slot 1 -> disk ready
    //   slot 2 -> full creating (after `lifecycle_changed_at`, so outside slot 3's
    //             pre-claim retry window; before slot 4, so slot 4 remains newest full)
    //   slot 3 -> older full ready suspend (pre-restore retry source before
    //             `lifecycle_changed_at`)
    //   slot 4 -> newer full ready suspend matching artifact pin `g * 64 + 4`
    sqlx::query(sql!(
        "WITH inserted_snapshots AS (
             INSERT INTO snapshots (
                 id, sandbox_id, type, state, artifact_origin, artifact_kind,
                 local_artifact_id, timestamp, execution_metadata
             )
             SELECT ('01940001-0000-7000-8000-' || lpad(to_hex(g::bigint * 64 + slot::bigint), 12, '0'))::uuid,
                    ('01940000-0000-7000-8000-' || lpad(to_hex(g::bigint), 12, '0'))::uuid,
                    CASE WHEN slot = 1 THEN 'disk' ELSE 'full' END,
                    CASE WHEN slot = 2 THEN 'creating' ELSE 'ready' END,
                    CASE WHEN slot = 1 THEN 'stop' ELSE 'suspend' END,
                    CASE WHEN slot = 1 THEN 'disk' ELSE 'full' END,
                    ('01940002-0000-7000-8000-' || lpad(to_hex(g::bigint * 64 + slot::bigint), 12, '0'))::uuid,
                    CASE
                        WHEN slot = 3
                            THEN TIMESTAMPTZ '2026-01-01 18:00:00+00' + g * INTERVAL '1 second'
                        ELSE TIMESTAMPTZ '2026-01-02 01:00:00+00'
                             + (g * 4 + slot) * INTERVAL '1 second'
                    END,
                    jsonb_build_object('environment', 'env-' || ((g + slot) % 8))
               FROM generate_series($1, $2) AS g
               CROSS JOIN generate_series(1, 4) AS slot
             RETURNING id, type, state
         )
         INSERT INTO snapshot_storage_locations (
             snapshot_id, storage_connection_string, orphaned_at
         )
         SELECT id,
                's3://synthetic-plan/' || id,
                NULL
           FROM inserted_snapshots
          WHERE type = 'full' AND state = 'ready'"
    ))
    .bind(first_sandbox)
    .bind(last_sandbox)
    .execute(&mut *tx)
    .await?;

    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions (
             sandbox_id, generation, pod_name, pod_namespace, active, pod_ip
         )
         SELECT ('01940000-0000-7000-8000-' || lpad(to_hex(g::bigint), 12, '0'))::uuid,
                gen,
                'pod-' || g || '-' || gen,
                'synthetic',
                (g % 100 = 99 AND (g / 100) % 4 = 2 AND gen = 2),
                NULL
           FROM generate_series($1, $2) AS g
           CROSS JOIN generate_series(1, 2) AS gen
          WHERE NOT (
              g % 100 IN (88, 91, 95, 96, 97)
              OR (g % 100 = 99 AND (g / 100) % 4 = 0)
          )"
    ))
    .bind(first_sandbox)
    .bind(last_sandbox)
    .execute(&mut *tx)
    .await?;

    finish_seed(tx, pool).await
}

/// Seed a skewed `300`-sandbox base fleet plus `deleted` tombstones above `300`
/// (`150` `stopped`, `50+` `deleted`, `4` Cohort 2, `17` Cohort 3, `4`
/// Cohort 4, and `75` Cohort 5 `failed` sandboxes [`20` Direct, `20` live
/// observation, `15` active execution, `15` unrecoverable with
/// `repair.eligible = FALSE`, and `5` repairable with `repair.eligible = TRUE`]).
async fn seed_skewed_fleet_range(
    pool: &PgPool,
    node: NodeId,
    first_sandbox: i32,
    last_sandbox: i32,
    inactive_slots: i32,
) -> TestResult<i64> {
    assert!(first_sandbox >= 1 && first_sandbox <= last_sandbox);
    assert!((3..64).contains(&inactive_slots));
    let mut tx = pool.begin().await?;

    sqlx::query(sql!(
        "INSERT INTO sandboxes (
             id, user_id, org_id, lifecycle, placement, managed_by,
             evacuation_restore_target,
             current_local_artifact_id, current_local_artifact_kind, current_local_artifact_origin,
             created_at, updated_at, lifecycle_changed_at,
             placement_changed_at, network_policy_generation
         )
         SELECT ('01940010-0000-7000-8000-' || lpad(to_hex(g::bigint), 12, '0'))::uuid,
                $1,
                $2,
                CASE
                    WHEN g <= 150 THEN 'stopped'
                    WHEN g <= 200 OR g > 300 THEN 'deleted'
                    WHEN g IN (203, 204, 222, 223) THEN 'restoring'
                    WHEN g <= 225 THEN 'suspended'
                    ELSE 'failed'
                END,
                'unplaced',
                CASE
                    WHEN (g <= 200 OR g > 300) AND g % 10 = 0 THEN $3
                    WHEN g BETWEEN 201 AND 204 THEN $3
                    WHEN g BETWEEN 226 AND 245 THEN $3
                    ELSE $4
                END,
                CASE WHEN g IN (224, 225) THEN 'started' END,
                CASE
                    WHEN g BETWEEN 205 AND 212
                        THEN ('01940012-0000-7000-8000-' || lpad(to_hex(g::bigint * 64 + 45), 12, '0'))::uuid
                    WHEN g BETWEEN 281 AND 295
                        THEN ('01940012-0000-7000-8000-' || lpad(to_hex(g::bigint * 64 + 3), 12, '0'))::uuid
                    WHEN g BETWEEN 296 AND 298
                        THEN ('01940012-0000-7000-8000-' || lpad(to_hex(g::bigint * 64 + 8), 12, '0'))::uuid
                    WHEN g BETWEEN 299 AND 300
                        THEN ('01940013-0000-7000-8000-' || lpad(to_hex(g::bigint), 12, '0'))::uuid
                END,
                CASE WHEN g BETWEEN 205 AND 212 OR g BETWEEN 281 AND 300 THEN 'full' END,
                CASE WHEN g BETWEEN 205 AND 212 OR g BETWEEN 281 AND 300 THEN 'suspend' END,
                TIMESTAMPTZ '2026-01-01 00:00:00+00' + g * INTERVAL '1 second',
                TIMESTAMPTZ '2026-01-02 00:00:00+00' + g * INTERVAL '1 second',
                TIMESTAMPTZ '2026-01-02 00:00:00+00' + g * INTERVAL '1 second',
                TIMESTAMPTZ '2026-01-01 12:00:00+00' + g * INTERVAL '1 second',
                1
           FROM generate_series($5, $6) AS g"
    ))
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .bind(SubstrateKind::Space)
    .bind(SubstrateKind::Kubernetes)
    .bind(first_sandbox)
    .bind(last_sandbox)
    .execute(&mut *tx)
    .await?;

    sqlx::query(sql!(
        "INSERT INTO sandbox_observed_states (
             sandbox_id, node_id, status, execution_metadata
         )
         SELECT ('01940010-0000-7000-8000-' || lpad(to_hex(g::bigint), 12, '0'))::uuid,
                $1,
                CASE
                    WHEN g BETWEEN 246 AND 265 THEN 'running'
                    WHEN g >= 226 THEN 'failed'
                    ELSE 'stopped'
                END,
                jsonb_build_object('environment', 'env-' || (g % 8))
           FROM generate_series($2, $3) AS g
          WHERE g <= 200 OR g BETWEEN 226 AND 300"
    ))
    .bind(node)
    .bind(first_sandbox)
    .bind(last_sandbox)
    .execute(&mut *tx)
    .await?;

    sqlx::query(sql!(
        "WITH inserted_snapshots AS (
             INSERT INTO snapshots (
                 id, sandbox_id, type, state, artifact_origin, artifact_kind,
                 local_artifact_id, timestamp, execution_metadata
             )
             SELECT ('01940011-0000-7000-8000-' || lpad(to_hex(g::bigint * 64 + slot::bigint), 12, '0'))::uuid,
                    ('01940010-0000-7000-8000-' || lpad(to_hex(g::bigint), 12, '0'))::uuid,
                    CASE
                        WHEN (g <= 200 OR g > 300) AND slot % 3 <> 0 THEN 'disk'
                        WHEN g BETWEEN 201 AND 225 AND slot <= 22 THEN 'disk'
                        WHEN g BETWEEN 226 AND 300 AND slot = 1 THEN 'disk'
                        ELSE 'full'
                    END,
                    CASE
                        WHEN g BETWEEN 201 AND 225 AND slot BETWEEN 23 AND 40 THEN 'failed'
                        WHEN g BETWEEN 226 AND 300 AND slot = 2 THEN 'creating'
                        WHEN g BETWEEN 281 AND 295 AND slot BETWEEN 4 AND 7 THEN 'failed'
                        ELSE 'ready'
                    END,
                    CASE
                        WHEN ((g <= 200 OR g > 300) AND slot % 3 <> 0)
                             OR (g BETWEEN 201 AND 225 AND slot <= 22)
                             OR (g BETWEEN 226 AND 300 AND slot = 1)
                             OR (g BETWEEN 281 AND 295 AND slot = 8)
                            THEN 'stop'
                        ELSE 'suspend'
                    END,
                    CASE
                        WHEN ((g <= 200 OR g > 300) AND slot % 3 <> 0)
                             OR (g BETWEEN 201 AND 225 AND slot <= 22)
                             OR (g BETWEEN 226 AND 300 AND slot = 1)
                            THEN 'disk'
                        ELSE 'full'
                    END,
                    ('01940012-0000-7000-8000-' || lpad(to_hex(g::bigint * 64 + slot::bigint), 12, '0'))::uuid,
                    CASE
                        WHEN g BETWEEN 201 AND 225 AND slot = 41
                            THEN TIMESTAMPTZ '2026-01-01 18:00:00+00' + g * INTERVAL '1 second'
                        ELSE TIMESTAMPTZ '2026-01-02 01:00:00+00'
                             + (g * 64 + slot) * INTERVAL '1 second'
                    END,
                    jsonb_build_object('environment', 'env-' || ((g + slot) % 8))
               FROM generate_series($1, $2) AS g
               CROSS JOIN LATERAL generate_series(
                   1,
                   CASE
                       WHEN g BETWEEN 201 AND 225 THEN 45
                       WHEN g BETWEEN 226 AND 300 THEN 8
                       ELSE $3
                   END
               ) AS slot
             RETURNING id, type, state
         )
         INSERT INTO snapshot_storage_locations (
             snapshot_id, storage_connection_string, orphaned_at
         )
         SELECT id,
                's3://synthetic-skew/' || id,
                NULL
           FROM inserted_snapshots
          WHERE type = 'full' AND state = 'ready'"
    ))
    .bind(first_sandbox)
    .bind(last_sandbox)
    .bind(inactive_slots)
    .execute(&mut *tx)
    .await?;

    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions (
             sandbox_id, generation, pod_name, pod_namespace, active, pod_ip
         )
         SELECT ('01940010-0000-7000-8000-' || lpad(to_hex(g::bigint), 12, '0'))::uuid,
                gen,
                'pod-' || g || '-' || gen,
                'synthetic',
                (g BETWEEN 266 AND 280 AND gen = 2),
                NULL
           FROM generate_series($1, $2) AS g
           CROSS JOIN generate_series(1, 2) AS gen
          WHERE NOT (
              ((g <= 200 OR g > 300) AND g % 10 = 0)
              OR (g BETWEEN 201 AND 204)
              OR (g BETWEEN 226 AND 245)
          )"
    ))
    .bind(first_sandbox)
    .bind(last_sandbox)
    .execute(&mut *tx)
    .await?;

    finish_seed(tx, pool).await
}

async fn finish_seed(tx: sqlx::Transaction<'_, sqlx::Postgres>, pool: &PgPool) -> TestResult<i64> {
    tx.commit().await?;
    let executions_table = physical_table("sandbox_k8s_executions")?;
    sqlx::query(sqlx::AssertSqlSafe(sql!(format!(
        "VACUUM (ANALYZE) sandboxes, sandbox_observed_states, snapshots, \
         snapshot_storage_locations, {executions_table}"
    ))))
    .execute(pool)
    .await?;
    Ok(sqlx::query_scalar(sql!(
        "SELECT COUNT(*) FROM sandboxes WHERE lifecycle <> 'deleted'"
    ))
    .fetch_one(pool)
    .await?)
}
