use pplx_space_db_test_fixtures::plan::{PLAN_CACHE_MODES, explain_prepared};
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, pg_test_db};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::SnapshotId;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::{Connection as _, PgPool};
use uuid::Uuid;

use super::{CANDIDATES, candidates, claim};

async fn insert_sandbox(pool: &PgPool) -> TestResult<SandboxId> {
    let id = SandboxId::new();
    sqlx::query(sql!(
        "INSERT INTO sandboxes (id, user_id, org_id, network_policy_generation)
         VALUES ($1, $2::UUID, $3::UUID, 1)"
    ))
    .bind(id)
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .execute(pool)
    .await?;
    Ok(id)
}

async fn insert_snapshot(
    pool: &PgPool,
    sandbox_id: SandboxId,
    state: &str,
) -> TestResult<SnapshotId> {
    let id = SnapshotId::new();
    sqlx::query(sql!(
        "INSERT INTO snapshots (id, sandbox_id, type, state, org_id)
         VALUES ($1, $2, 'full', $3, $4::UUID)"
    ))
    .bind(id)
    .bind(sandbox_id)
    .bind(state)
    .bind(SEED_ORG_ID)
    .execute(pool)
    .await?;
    Ok(id)
}

async fn snapshot_state(pool: &PgPool, id: SnapshotId) -> TestResult<Option<String>> {
    Ok(
        sqlx::query_scalar(sql!("SELECT state FROM snapshots WHERE id = $1"))
            .bind(id)
            .fetch_optional(pool)
            .await?,
    )
}

/// A `ready` snapshot is claimed once. The losing cases: a claimed row, a row
/// in any other state and a missing row match nothing and change nothing.
#[tokio::test(flavor = "current_thread")]
async fn claim_moves_only_a_ready_snapshot_to_deleting() -> TestResult {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let sandbox = insert_sandbox(pool).await?;
    let ready = insert_snapshot(pool, sandbox, "ready").await?;
    let creating = insert_snapshot(pool, sandbox, "creating").await?;
    let failed = insert_snapshot(pool, sandbox, "failed").await?;

    let mut tx = pool.begin().await?;
    assert!(claim(&mut *tx, ready).await?);
    assert!(!claim(&mut *tx, ready).await?);
    assert!(!claim(&mut *tx, creating).await?);
    assert!(!claim(&mut *tx, failed).await?);
    assert!(!claim(&mut *tx, SnapshotId::new()).await?);
    tx.commit().await?;

    assert_eq!(
        snapshot_state(pool, ready).await?.as_deref(),
        Some("deleting")
    );
    assert_eq!(
        snapshot_state(pool, creating).await?.as_deref(),
        Some("creating")
    );
    assert_eq!(
        snapshot_state(pool, failed).await?.as_deref(),
        Some("failed")
    );
    Ok(())
}

/// Two keeper-page sizes spanning 8x around a capture-ordered history:
/// single-snapshot keepers drop inside the `keep_n` floor (`~1` repeated row
/// per keeper), custom-plan cost stays well below `jit_above_cost` (`100_000`),
/// and an older-timestamp capture with higher `generation` stays shielded.
#[tokio::test(flavor = "current_thread")]
async fn candidates_plan_bounds_keeper_work_and_shields_capture_winner() -> TestResult {
    const KEEPER_SCALES: [i32; 2] = [200, 1_600];
    const MAX_REPEATED_PER_KEEPER: f64 = 1.6;
    const MAX_BLOCK_GROWTH: f64 = 16.0;
    const MAX_CUSTOM_PLAN_COST: f64 = 25_000.0;

    let db = pg_test_db().await?;
    let pool = &db.pool;
    let gen0 = SnapshotId::from_uuid(Uuid::parse_str("20000000-0000-7000-8000-000000000001")?);
    sqlx::query(sql!(
        "WITH target_sb AS (
             INSERT INTO sandboxes (id, user_id, org_id, network_policy_generation)
             VALUES ('01000000-0000-7000-8000-000000000001'::UUID, $1::UUID, $2::UUID, 1)
             RETURNING id
         ),
         seed(sn_id, art_id, generation, age_days) AS (
             VALUES ('20000000-0000-7000-8000-000000000001'::UUID,
                     '40000000-0000-7000-8000-000000000001'::UUID, 0::BIGINT, 5),
                    ('20000000-0000-7000-8000-000000000002'::UUID,
                     '40000000-0000-7000-8000-000000000002'::UUID, 2::BIGINT, 3),
                    ('20000000-0000-7000-8000-000000000003'::UUID,
                     '40000000-0000-7000-8000-000000000003'::UUID, 1::BIGINT, 1)
         ),
         ins_sn AS (
             INSERT INTO snapshots
                 (id, sandbox_id, type, state, timestamp, local_artifact_id, artifact_kind,
                  artifact_origin, generation, org_id)
             SELECT seed.sn_id, target_sb.id, 'full', 'ready',
                    NOW() - make_interval(days => seed.age_days),
                    seed.art_id, 'full', 'suspend', seed.generation, $2::UUID
               FROM seed, target_sb
         )
         INSERT INTO snapshot_storage_locations (id, snapshot_id, storage_connection_string)
         SELECT space_uuid_v7(), sn_id, 's3://test-bucket/snap/' || sn_id FROM seed"
    ))
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .execute(pool)
    .await?;

    let prepare = format!(
        "PREPARE plan_under_test(bigint, bigint, uuid[], bigint, uuid, uuid) AS {}",
        CANDIDATES.as_str()
    );
    let mut seeded = 0_i32;
    let mut base_metrics = [(0.0_f64, 0.0_f64); PLAN_CACHE_MODES.len()];

    for (scale_idx, keepers) in KEEPER_SCALES.into_iter().enumerate() {
        sqlx::query(sql!(
            "WITH batch AS (
                 SELECT g,
                        ('10000000-0000-7000-8000-' || lpad(to_hex(g), 12, '0'))::UUID AS sb_id,
                        ('20000000-0001-7000-8000-' || lpad(to_hex(g), 12, '0'))::UUID AS sn_id,
                        ('30000000-0001-7000-8000-' || lpad(to_hex(g), 12, '0'))::UUID AS loc_id,
                        ('40000000-0001-7000-8000-' || lpad(to_hex(g), 12, '0'))::UUID AS art_id
                   FROM generate_series($1::INT, $2::INT) g
             ),
             ins_sb AS (
                 INSERT INTO sandboxes (id, user_id, org_id, network_policy_generation)
                 SELECT sb_id, $3::UUID, $4::UUID, 1 FROM batch
             ),
             ins_sn AS (
                 INSERT INTO snapshots
                     (id, sandbox_id, type, state, timestamp, local_artifact_id, artifact_kind,
                      artifact_origin, generation, org_id)
                 SELECT sn_id, sb_id, 'full', 'ready', NOW() - INTERVAL '14 days',
                        CASE WHEN g % 4 <> 0 THEN art_id END,
                        CASE WHEN g % 4 <> 0 THEN 'full' END,
                        CASE WHEN g % 4 <> 0 THEN 'suspend' END,
                        CASE WHEN g % 4 <> 0 THEN 1::BIGINT END,
                        $4::UUID
                   FROM batch
             )
             INSERT INTO snapshot_storage_locations (id, snapshot_id, storage_connection_string)
             SELECT loc_id, sn_id, 's3://test-bucket/snap/' || sn_id FROM batch"
        ))
        .bind(seeded + 1)
        .bind(keepers)
        .bind(SEED_USER_ID)
        .bind(SEED_ORG_ID)
        .execute(pool)
        .await?;
        seeded = keepers;
        sqlx::query(sql!(
            "ANALYZE sandboxes, snapshots, snapshot_storage_locations,
                     snapshot_storage_location_encrypted_fields"
        ))
        .execute(pool)
        .await?;

        let ids: Vec<SnapshotId> =
            sqlx::query_scalar(sql!("SELECT id FROM snapshots ORDER BY id ASC"))
                .fetch_all(pool)
                .await?;
        let array = ids
            .iter()
            .map(|id| format!("'{id}'"))
            .collect::<Vec<_>>()
            .join(", ");
        let (first, last) = (ids.first().expect("seeded"), ids.last().expect("seeded"));
        let execute = format!(
            "EXECUTE plan_under_test(1, 2000, ARRAY[{array}]::uuid[], NULL, '{first}'::uuid, '{last}'::uuid)"
        );

        if scale_idx + 1 == KEEPER_SCALES.len() {
            let found = candidates(pool, &ids, 1, 2_000, None).await?;
            assert_eq!(
                found.iter().map(|row| row.snapshot_id).collect::<Vec<_>>(),
                vec![gen0]
            );
            let mut conn = pool.acquire().await?.detach();
            sqlx::query(sqlx::AssertSqlSafe(sql!(prepare.as_str())))
                .execute(&mut conn)
                .await?;
            sqlx::query(sql!("SET plan_cache_mode = force_custom_plan"))
                .execute(&mut conn)
                .await?;
            let raw: serde_json::Value = sqlx::query_scalar(sqlx::AssertSqlSafe(sql!(format!(
                "EXPLAIN (FORMAT JSON) {execute}"
            ))))
            .fetch_one(&mut conn)
            .await?;
            conn.close().await?;
            let total_cost = raw[0]["Plan"]["Total Cost"]
                .as_f64()
                .ok_or("missing Total Cost")?;
            assert!(
                total_cost <= MAX_CUSTOM_PLAN_COST,
                "keepers={keepers}: custom-plan Total Cost {total_cost:.1} > {MAX_CUSTOM_PLAN_COST}"
            );
        }

        for (mode_idx, mode) in PLAN_CACHE_MODES.into_iter().enumerate() {
            let plan = explain_prepared(pool, &prepare, &execute, mode).await?;
            let (repeated, blocks) = (plan.repeated_rows_handled(), plan.blocks_touched());
            if scale_idx == 0 {
                base_metrics[mode_idx] = (repeated, blocks);
            } else {
                let (base_repeated, base_blocks) = base_metrics[mode_idx];
                let per_keeper = (repeated - base_repeated) / f64::from(keepers - KEEPER_SCALES[0]);
                assert!(
                    per_keeper <= MAX_REPEATED_PER_KEEPER,
                    "mode={mode} keepers={keepers}: {per_keeper:.2} repeated rows/keeper > {MAX_REPEATED_PER_KEEPER}{}",
                    plan.outline()
                );
                if scale_idx + 1 == KEEPER_SCALES.len() {
                    let growth = blocks / base_blocks.max(1.0);
                    assert!(
                        growth <= MAX_BLOCK_GROWTH,
                        "mode={mode} keepers={keepers}: block growth {growth:.2}x > {MAX_BLOCK_GROWTH}x{}",
                        plan.outline()
                    );
                }
            }
        }
    }
    Ok(())
}
