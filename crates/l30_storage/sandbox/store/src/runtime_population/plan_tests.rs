//! Plan-cost regression coverage for [`sandbox_population`].
//!
//! Functional parity is covered by [`super::tests`]; this module bounds plan
//! work and buffer growth across `8x` sweeps under both `force_custom_plan`
//! and `force_generic_plan` via [`pplx_space_db_test_fixtures::plan`].

use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::plan::{PLAN_CACHE_MODES, PlanNode, explain_prepared};
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, physical_table, try_pg_test_db};
use pplx_space_node_model::SubstrateKind;
use pplx_space_node_test_fixtures::insert_ready_worker_node;
use pplx_space_postgres_pool::Db;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;

use super::{SANDBOX_POPULATION_QUERY, sandbox_population};

/// Two fleet sizes (`8x` span) below PostgreSQL's `8MB` `min_parallel_table_scan_size`
/// so `Actual Loops` reflects join repetition rather than worker count.
const FLEET_SCALES: [i32; 2] = [200, 1_600];
const MAX_MIXED_REP_PER_SB: f64 = 5.5;
const MAX_MIXED_BLOCKS_PER_SB: f64 = 1.8;
const MAX_MIXED_BLOCK_GROWTH: f64 = 11.0;

/// Skewed base (`120` `stopped` with `7` snapshots, `40` `deleted`, `20` Cohorts
/// 2–4 with `25` snapshots, `60` Cohort 5 `failed` with `8`–`12` snapshots) swept
/// across `8x` `stopped` + `deleted` history (`160` -> `1,280`).
const SKEWED_BASE_SANDBOXES: i32 = 240;
const SKEWED_INACTIVE_SCALES: [i32; 2] = [160, 1_280];
/// Recorded `failed` rows in [`SKEWED_BASE_SANDBOXES`]: `15` live-observation
/// (`196..=210`) + `10` marked repair (`221..=230`) + `2` activity-current
/// (`237..=238`) + `2` stale-marker (`239..=240`).
const SKEWED_RECORDED_FAILED: i64 = 29;
const MAX_SKEWED_REP_ROWS: f64 = 3_000.0;
const MAX_SKEWED_TOTAL_ROWS: f64 = 8_000.0;
const MAX_SKEWED_BLOCK_GROWTH: f64 = 1.65;
const MAX_SKEWED_REP_GROWTH: f64 = 1.48;

type PlanSample = (&'static str, f64, f64, f64, String);

fn check_le((mode, _, _, _, outline): &PlanSample, actual: f64, limit: f64, label: &str) {
    assert!(
        actual <= limit,
        "{label} ({mode}): {actual:.2} > {limit:.2}:{outline}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn sandbox_population_handles_rows_and_blocks_linear_in_fleet_size() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (pool, node) = (&db.pool, NodeId::new());
    insert_ready_worker_node(pool, node).await?;

    let (mut seeded, mut sweep) = (0, Vec::with_capacity(FLEET_SCALES.len()));
    for scale in FLEET_SCALES {
        let non_deleted = seed_mixed_fleet_range(pool, node, seeded + 1, scale).await?;
        seeded = scale;
        let max_rep = MAX_MIXED_REP_PER_SB * f64::from(scale);
        let out = measure_plans(pool, non_deleted, None).await?;
        for m in &out {
            check_le(m, m.2, max_rep, "mixed rep");
        }
        sweep.push((scale, out));
    }

    let ((_, small), &(l_n, ref large)) = (&sweep[0], &sweep[1]);
    for (s, l) in small.iter().zip(large) {
        assert_eq!(s.0, l.0);
        check_le(l, l.1 / s.1, MAX_MIXED_BLOCK_GROWTH, "mixed block growth");
        check_le(
            l,
            l.1 / f64::from(l_n),
            MAX_MIXED_BLOCKS_PER_SB,
            "mixed blocks/sb",
        );
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn skewed_fleet_skips_inactive_probes_and_gates_failed_laterals() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (pool, node) = (&db.pool, NodeId::new());
    insert_ready_worker_node(pool, node).await?;

    let (mut last_id, mut sweep) = (0, Vec::new());
    for inact in SKEWED_INACTIVE_SCALES {
        let target_id = SKEWED_BASE_SANDBOXES + inact - 160;
        let non_deleted = seed_skewed_fleet_range(pool, node, last_id + 1, target_id).await?;
        last_id = target_id;
        let out = measure_plans(pool, non_deleted, Some(SKEWED_RECORDED_FAILED)).await?;
        for m in &out {
            check_le(m, m.2, MAX_SKEWED_REP_ROWS, "skewed rep");
        }
        sweep.push((inact, out));
    }

    let ((_, small), (_, large)) = (&sweep[0], &sweep[1]);
    for (s, l) in small.iter().zip(large) {
        assert_eq!(s.0, l.0);
        check_le(l, l.1 / s.1, MAX_SKEWED_BLOCK_GROWTH, "skewed block growth");
        check_le(l, l.2 / s.2, MAX_SKEWED_REP_GROWTH, "skewed rep growth");
        check_le(l, l.3, MAX_SKEWED_TOTAL_ROWS, "skewed total rows");
    }
    Ok(())
}

async fn measure_plans(
    pool: &PgPool,
    non_del: i64,
    exp_fail: Option<i64>,
) -> TestResult<Vec<PlanSample>> {
    let rows = sandbox_population(&Db::from(pool.clone())).await?;
    assert_eq!(rows.iter().map(|r| r.sandboxes).sum::<i64>(), non_del);
    if let Some(expected) = exp_fail {
        let actual: i64 = rows
            .iter()
            .filter(|r| r.lifecycle == "failed" && r.recorded)
            .map(|r| r.sandboxes)
            .sum();
        assert_eq!(actual, expected);
    }

    let query = SANDBOX_POPULATION_QUERY.as_str();
    let prepare = format!("PREPARE plan_under_test(text, text) AS {query}");
    let execute = format!(
        "EXECUTE plan_under_test('{}', '{}')",
        SubstrateKind::Space.as_str(),
        SubstrateKind::Kubernetes.as_str()
    );
    let mut out = Vec::with_capacity(PLAN_CACHE_MODES.len());
    for mode in PLAN_CACHE_MODES {
        let p: PlanNode = explain_prepared(pool, &prepare, &execute, mode).await?;
        let b = p.blocks_touched();
        let (r, t, outline) = (p.repeated_rows_handled(), p.rows_handled(), p.outline());
        assert!(t > 0.0 && b > 0.0, "empty plan ({mode}):{outline}");
        out.push((mode, b, r, t, outline));
    }
    Ok(out)
}

async fn seed_mixed_fleet_range(
    pool: &PgPool,
    node: NodeId,
    first: i32,
    last: i32,
) -> TestResult<i64> {
    let sb_sql = sql!(
        "INSERT INTO sandboxes (
             id, user_id, org_id, lifecycle, placement, managed_by, evacuation_restore_target,
             current_local_artifact_id, current_local_artifact_kind, current_local_artifact_origin,
             created_at, updated_at, lifecycle_changed_at, placement_changed_at, network_policy_generation
         )
         SELECT ('01940000-0000-7000-8000-' || lpad(to_hex(g::bigint), 12, '0'))::uuid, $1, $2,
                CASE WHEN g % 50 < 43 THEN 'suspended' WHEN g % 50 = 43 THEN 'stopped'
                     WHEN g % 50 = 44 THEN 'deleted' WHEN g % 50 = 45 THEN 'started'
                     WHEN g % 50 = 46 THEN 'deleting'
                     WHEN g % 50 = 47 AND (g / 50) % 2 = 0 THEN 'suspended'
                     WHEN g % 50 = 47 THEN 'restoring'
                     WHEN g % 50 = 48 AND (g / 50) % 2 = 0 THEN 'restoring'
                     WHEN g % 50 = 48 THEN 'suspended' ELSE 'failed' END,
                'unplaced',
                CASE WHEN g % 50 IN (43, 46, 47) OR (g % 50 = 49 AND (g / 50) % 4 = 0)
                     THEN $3 ELSE $4 END,
                CASE WHEN g % 50 = 48 AND (g / 50) % 2 = 1 THEN 'started' END,
                CASE WHEN g % 50 < 21 OR (g % 50 = 49 AND (g / 50) % 4 = 3)
                     THEN ('01940002-0000-7000-8000-' || lpad(to_hex(g::bigint * 64 + 3), 12, '0'))::uuid END,
                CASE WHEN g % 50 < 21 OR (g % 50 = 49 AND (g / 50) % 4 = 3) THEN 'full' END,
                CASE WHEN g % 50 < 21 OR (g % 50 = 49 AND (g / 50) % 4 = 3) THEN 'suspend' END,
                TIMESTAMPTZ '2026-01-01 00:00:00+00' + g * INTERVAL '1 second',
                TIMESTAMPTZ '2026-01-02 00:00:00+00' + g * INTERVAL '1 second',
                TIMESTAMPTZ '2026-01-02 00:00:00+00' + g * INTERVAL '1 second',
                TIMESTAMPTZ '2026-01-01 12:00:00+00' + g * INTERVAL '1 second', 1
           FROM generate_series($5, $6) AS g"
    );
    let dep_sql = sql!(
        "WITH ins_sos AS (
             INSERT INTO sandbox_observed_states (sandbox_id, node_id, status, execution_metadata)
             SELECT ('01940000-0000-7000-8000-' || lpad(to_hex(g::bigint), 12, '0'))::uuid, $1,
                    CASE WHEN g % 50 = 49 AND (g / 50) % 4 >= 2 THEN 'failed' ELSE 'running' END,
                    jsonb_build_object('environment', 'env-' || (g % 8))
               FROM generate_series($2, $3) AS g WHERE g % 50 BETWEEN 43 AND 46 OR g % 50 = 49
         ),
         ins_sn AS (
             INSERT INTO snapshots (id, sandbox_id, type, state, artifact_origin, artifact_kind,
                                    local_artifact_id, timestamp, execution_metadata)
             SELECT ('01940001-0000-7000-8000-' || lpad(to_hex(g::bigint * 64 + slot::bigint), 12, '0'))::uuid,
                    ('01940000-0000-7000-8000-' || lpad(to_hex(g::bigint), 12, '0'))::uuid,
                    CASE WHEN slot = 1 THEN 'disk' ELSE 'full' END,
                    CASE WHEN slot = 2 AND g % 2 = 0 THEN 'creating' ELSE 'ready' END,
                    CASE WHEN slot = 1 THEN 'stop' ELSE 'suspend' END,
                    CASE WHEN slot = 1 THEN 'disk' ELSE 'full' END,
                    ('01940002-0000-7000-8000-' || lpad(to_hex(g::bigint * 64 + slot::bigint), 12, '0'))::uuid,
                    CASE WHEN slot = 2 THEN TIMESTAMPTZ '2026-01-01 18:00:00+00' + g * INTERVAL '1 second'
                         ELSE TIMESTAMPTZ '2026-01-02 01:00:00+00' + (g * 4 + slot) * INTERVAL '1 second' END,
                    jsonb_build_object('environment', 'env-' || ((g + slot) % 8))
               FROM generate_series($2, $3) AS g CROSS JOIN generate_series(1, 3) AS slot
             RETURNING id, type, state
         ),
         ins_ssl AS (
             INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string, orphaned_at)
             SELECT id, 's3://synthetic-plan/' || id, NULL FROM ins_sn WHERE type = 'full' AND state = 'ready'
         )
         INSERT INTO sandbox_k8s_executions (sandbox_id, generation, pod_name, pod_namespace, active, pod_ip)
         SELECT ('01940000-0000-7000-8000-' || lpad(to_hex(g::bigint), 12, '0'))::uuid,
                gen, 'pod-' || g || '-' || gen, 'synthetic',
                (g % 50 = 49 AND (g / 50) % 4 = 2 AND gen = 2), NULL
           FROM generate_series($2, $3) AS g
           CROSS JOIN LATERAL generate_series(1, CASE WHEN g % 50 >= 48 THEN 2 ELSE 1 END) AS gen
          WHERE NOT (g % 50 IN (43, 46, 47) OR (g % 50 = 49 AND (g / 50) % 4 = 0))"
    );
    run_seed_pair(pool, node, (first, last), sb_sql, dep_sql).await
}

async fn seed_skewed_fleet_range(
    pool: &PgPool,
    node: NodeId,
    first: i32,
    last: i32,
) -> TestResult<i64> {
    assert!(first >= 1 && first <= last);
    let sb_sql = sql!(
        "INSERT INTO sandboxes (
             id, user_id, org_id, lifecycle, placement, managed_by, evacuation_restore_target,
             current_local_artifact_id, current_local_artifact_kind, current_local_artifact_origin,
             created_at, updated_at, lifecycle_changed_at, placement_changed_at, network_policy_generation
         )
         SELECT ('01940010-0000-7000-8000-' || lpad(to_hex(g::bigint), 12, '0'))::uuid, $1, $2,
                CASE WHEN g <= 120 OR (g > 240 AND g % 2 = 1) THEN 'stopped'
                     WHEN g <= 160 OR g > 240 THEN 'deleted'
                     WHEN g IN (163, 164, 177, 178) THEN 'restoring'
                     WHEN g <= 180 THEN 'suspended' ELSE 'failed' END,
                'unplaced',
                CASE WHEN ((g <= 160 OR g > 240) AND g % 10 = 0) OR g BETWEEN 161 AND 164 OR g BETWEEN 181 AND 195
                     THEN $3 ELSE $4 END,
                CASE WHEN g IN (179, 180) THEN 'started' END,
                CASE WHEN g BETWEEN 165 AND 170 THEN ('01940012-0000-7000-8000-' || lpad(to_hex(g::bigint * 64 + 25), 12, '0'))::uuid
                     WHEN g BETWEEN 221 AND 236 THEN ('01940012-0000-7000-8000-' || lpad(to_hex(g::bigint * 64 + 3), 12, '0'))::uuid
                     WHEN g BETWEEN 237 AND 238 THEN ('01940012-0000-7000-8000-' || lpad(to_hex(g::bigint * 64 + 8), 12, '0'))::uuid
                     WHEN g BETWEEN 239 AND 240 THEN ('01940013-0000-7000-8000-' || lpad(to_hex(g::bigint), 12, '0'))::uuid END,
                CASE WHEN g BETWEEN 165 AND 170 OR g BETWEEN 221 AND 240 THEN 'full' END,
                CASE WHEN g BETWEEN 165 AND 170 OR g BETWEEN 221 AND 240 THEN 'suspend' END,
                TIMESTAMPTZ '2026-01-01 00:00:00+00' + g * INTERVAL '1 second',
                TIMESTAMPTZ '2026-01-02 00:00:00+00' + g * INTERVAL '1 second',
                TIMESTAMPTZ '2026-01-02 00:00:00+00' + g * INTERVAL '1 second',
                TIMESTAMPTZ '2026-01-01 12:00:00+00' + g * INTERVAL '1 second', 1
           FROM generate_series($5, $6) AS g"
    );
    let dep_sql = sql!(
         "WITH ins_sos AS (
             INSERT INTO sandbox_observed_states (sandbox_id, node_id, status, execution_metadata)
             SELECT ('01940010-0000-7000-8000-' || lpad(to_hex(g::bigint), 12, '0'))::uuid, $1,
                    CASE WHEN g BETWEEN 196 AND 210 THEN 'running'
                         WHEN g BETWEEN 181 AND 240 THEN 'failed' ELSE 'stopped' END,
                    jsonb_build_object('environment', 'env-' || (g % 8))
               FROM generate_series($2, $3) AS g
              WHERE g <= 160 OR g BETWEEN 181 AND 240 OR (g > 240 AND g % 4 = 1)
         ),
         ins_sn AS (
             INSERT INTO snapshots (id, sandbox_id, type, state, artifact_origin, artifact_kind,
                                    local_artifact_id, timestamp, execution_metadata)
             SELECT ('01940011-0000-7000-8000-' || lpad(to_hex(g::bigint * 64 + slot::bigint), 12, '0'))::uuid,
                    ('01940010-0000-7000-8000-' || lpad(to_hex(g::bigint), 12, '0'))::uuid,
                    CASE WHEN ((g BETWEEN 121 AND 160 OR g > 240) AND slot = 1)
                              OR (g BETWEEN 161 AND 180 AND slot <= 12)
                              OR (g BETWEEN 181 AND 240 AND slot = 1) THEN 'disk' ELSE 'full' END,
                    CASE WHEN (g BETWEEN 161 AND 180 AND slot BETWEEN 13 AND 21)
                              OR (g BETWEEN 221 AND 236 AND slot BETWEEN 4 AND 7) THEN 'failed'
                         WHEN g BETWEEN 181 AND 240 AND slot = 2 THEN 'creating' ELSE 'ready' END,
                    CASE WHEN (g <= 120 AND slot >= 2)
                              OR ((g BETWEEN 121 AND 160 OR g > 240) AND slot = 1)
                              OR (g BETWEEN 161 AND 180 AND slot <= 12)
                              OR (g BETWEEN 181 AND 240 AND slot = 1) OR (g BETWEEN 231 AND 236 AND slot = 8)
                         THEN 'stop' ELSE 'suspend' END,
                    CASE WHEN ((g BETWEEN 121 AND 160 OR g > 240) AND slot = 1)
                              OR (g BETWEEN 161 AND 180 AND slot <= 12)
                              OR (g BETWEEN 181 AND 240 AND slot = 1) THEN 'disk' ELSE 'full' END,
                    ('01940012-0000-7000-8000-' || lpad(to_hex(g::bigint * 64 + slot::bigint), 12, '0'))::uuid,
                    CASE WHEN g BETWEEN 161 AND 180 AND slot = 22
                         THEN TIMESTAMPTZ '2026-01-01 18:00:00+00' + g * INTERVAL '1 second'
                         ELSE TIMESTAMPTZ '2026-01-02 01:00:00+00' + (g * 64 + slot) * INTERVAL '1 second' END,
                    jsonb_build_object('environment', 'env-' || ((g + slot) % 8))
               FROM generate_series($2, $3) AS g
               CROSS JOIN LATERAL generate_series(
                   1, CASE WHEN g <= 120 THEN 7 WHEN g BETWEEN 161 AND 180 THEN 25
                           WHEN g BETWEEN 181 AND 220 THEN 12 WHEN g BETWEEN 221 AND 240 THEN 8
                           WHEN g > 240 THEN 2 ELSE 0 END
               ) AS slot
             RETURNING id, sandbox_id, type, state, artifact_origin
         ),
         ins_ssl AS (
             INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string, orphaned_at)
             SELECT id, 's3://synthetic-skew/' || id,
                    CASE WHEN sandbox_id <= '01940010-0000-7000-8000-000000000078'::uuid AND artifact_origin = 'stop'
                         THEN TIMESTAMPTZ '2026-01-02 03:00:00+00' END
               FROM ins_sn WHERE type = 'full' AND state = 'ready'
         )
         INSERT INTO sandbox_k8s_executions (sandbox_id, generation, pod_name, pod_namespace, active, pod_ip)
         SELECT ('01940010-0000-7000-8000-' || lpad(to_hex(g::bigint), 12, '0'))::uuid,
                gen, 'pod-' || g || '-' || gen, 'synthetic', (g BETWEEN 211 AND 220 AND gen = 2), NULL
           FROM generate_series($2, $3) AS g
           CROSS JOIN LATERAL generate_series(1, CASE WHEN g <= 240 THEN 3 ELSE 1 END) AS gen
          WHERE (g <= 240 OR g % 2 = 0)
            AND NOT (((g <= 160 OR g > 240) AND g % 10 = 0) OR g BETWEEN 161 AND 164 OR g BETWEEN 181 AND 195)"
    );
    run_seed_pair(pool, node, (first, last), sb_sql, dep_sql).await
}

async fn run_seed_pair(
    pool: &PgPool,
    node: NodeId,
    (first, last): (i32, i32),
    sb_sql: &'static str,
    dep_sql: &'static str,
) -> TestResult<i64> {
    let mut tx = pool.begin().await?;
    sqlx::query(sb_sql)
        .bind(SEED_USER_ID)
        .bind(SEED_ORG_ID)
        .bind(SubstrateKind::Space)
        .bind(SubstrateKind::Kubernetes)
        .bind(first)
        .bind(last)
        .execute(&mut *tx)
        .await?;
    sqlx::query(dep_sql)
        .bind(node)
        .bind(first)
        .bind(last)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    let exec_tbl = physical_table("sandbox_k8s_executions")?;
    let vac = format!(
        "VACUUM (ANALYZE) sandboxes, sandbox_observed_states, snapshots, snapshot_storage_locations, {exec_tbl}"
    );
    sqlx::query(sqlx::AssertSqlSafe(sql!(vac)))
        .execute(pool)
        .await?;
    let count_sql = sql!("SELECT COUNT(*) FROM sandboxes WHERE lifecycle <> 'deleted'");
    Ok(sqlx::query_scalar(count_sql).fetch_one(pool).await?)
}
