//! Work per capture on the wake reads and the proof run under the repair's
//! row locks. Both pin states must actually select and release the latest
//! capture; explaining an empty branch would measure the wrong work.

use std::collections::HashMap;

use pplx_space_db_test_fixtures::plan::{PLAN_CACHE_MODES, explain_prepared};
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, try_pg_test_db};
use pplx_space_node_model::SubstrateKind;
use pplx_space_snapshot_model::SnapshotId;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

use super::super::tests::{TTL_SECS, insert_node, insert_sandbox};
use super::{FACTS, repair_pins};
use crate::restore_source::{
    RestoreSourceMode::{NewestFull, PlacementFresh, Retry},
    RestoreSourcePlacement, durable_query, select_restore_source, selection_query,
};

const SMALL: i32 = 200;
const SCALE: i32 = 4;
// Repair makes three selections. Allow several repeated probes and joins
// per backup per selection, not a walk of the history for each backup.
// For 4x the history, allow linear buffer growth plus index depth, not 16x.
const MAX_REPEATED_PER_BACKUP: f64 = 24.0;
const MAX_BLOCK_GROWTH: f64 = 7.0;

async fn history(pool: &PgPool, owners: &[Uuid], count: i32) -> TestResult {
    let inserted = sqlx::query(sql!(
        "WITH backups AS (
             INSERT INTO snapshots (id, sandbox_id, type, state, timestamp, local_artifact_id,
                                    artifact_kind, artifact_origin, generation, org_id)
             SELECT space_uuid_v7(), owner, 'full', 'ready',
                    NOW() - INTERVAL '10 minutes' - ($2 - g) * INTERVAL '1 second', space_uuid_v7(),
                    'full', 'suspend', g, $3
               FROM unnest($1::uuid[]) owner CROSS JOIN generate_series(1, $2::int) g
             RETURNING id
         )
         INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string, org_id)
         SELECT id, 's3://test-bucket/history/' || id || '?region=us-east-1', $3 FROM backups"
    ))
    .bind(owners)
    .bind(count)
    .bind(SEED_ORG_ID)
    .execute(pool)
    .await?;
    assert_eq!(
        inserted.rows_affected(),
        owners.len() as u64 * u64::try_from(count)?
    );
    Ok(())
}

#[tokio::test]
async fn restore_and_locked_repair_scale_with_capture_history() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = insert_node(pool).await?;
    // A per-candidate scan of unrelated owners must not be cheap.
    let others: Vec<Uuid> = sqlx::query_scalar(sql!(
        "INSERT INTO sandboxes (id, user_id, org_id, managed_by, lifecycle, network_policy_generation)
         SELECT space_uuid_v7(), $1, $2, $3, 'suspended', 1 FROM generate_series(1, 2000)
         RETURNING id"
    ))
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .bind(SubstrateKind::Kubernetes)
    .fetch_all(pool)
    .await?;
    history(pool, &others, 4).await?;
    let mut baseline = HashMap::new();
    for count in [SMALL, SMALL * SCALE] {
        let id = insert_sandbox(pool, "suspended", Some(node), None).await?;
        history(pool, &[id.as_uuid()], count).await?;
        let (latest, artifact): (SnapshotId, Uuid) = sqlx::query_as(sql!(
            "SELECT id, local_artifact_id FROM snapshots WHERE sandbox_id = $1 AND generation = $2"
        ))
        .bind(id)
        .bind(i64::from(count))
        .fetch_one(pool)
        .await?;
        // Exercise both evacuation and takeover in the durability read.
        sqlx::query(sql!(
            "UPDATE sandboxes SET evacuation_restore_target = 'started' WHERE id = $1"
        ))
        .bind(id)
        .execute(pool)
        .await?;
        sqlx::query(sql!(
            "VACUUM (ANALYZE) snapshots, snapshot_storage_locations, sandboxes"
        ))
        .execute(pool)
        .await?;
        for pinned in [false, true] {
            if pinned {
                super::tests::mark(pool, id, artifact).await?;
            }
            let mut cases = Vec::new();
            for mode in [PlacementFresh, NewestFull, Retry] {
                let selected =
                    select_restore_source(pool, id, mode, RestoreSourcePlacement::Any).await?;
                assert_eq!(
                    selected.selected().map(|s| s.snapshot_id),
                    Some(latest),
                    "{mode:?}"
                );
                cases.push((
                    format!("{mode:?}"),
                    selection_query(mode),
                    "uuid, uuid[]",
                    format!("'{id}', NULL"),
                ));
            }
            assert!(crate::durably_restorable(pool, id).await?);
            cases.push((
                "durable".into(),
                durable_query(),
                "uuid, text",
                format!("'{id}', '{}'", SubstrateKind::Space.as_str()),
            ));
            let mut tx = pool.begin().await?;
            sqlx::query(sql!("SELECT id FROM nodes WHERE id = $1 FOR UPDATE"))
                .bind(node)
                .fetch_one(&mut *tx)
                .await?;
            let listed = HashMap::from([(id, artifact)]);
            let batch = repair_pins(&mut *tx, node, None, &[id], &listed, TTL_SECS).await?;
            assert_eq!(batch.released, [id]);
            tx.rollback().await?;
            cases.push((
                "repair".into(),
                FACTS.as_str(),
                "uuid[], bigint",
                format!("ARRAY['{id}'::uuid], {TTL_SECS}"),
            ));

            for (label, query, types, args) in cases {
                for mode in PLAN_CACHE_MODES {
                    let plan = explain_prepared(
                        pool,
                        &format!("PREPARE probe({types}) AS {query}"),
                        &format!("EXECUTE probe({args})"),
                        mode,
                    )
                    .await?;
                    let rows = plan.repeated_rows_handled();
                    let blocks = plan.blocks_touched();
                    let key = (label.clone(), mode, pinned);
                    assert!(
                        blocks > 0.0 && rows <= MAX_REPEATED_PER_BACKUP * f64::from(count),
                        "{key:?}: {rows} repeated rows for {count}:{}",
                        plan.outline()
                    );
                    if let Some(small) = baseline.insert(key.clone(), blocks) {
                        assert!(
                            blocks <= MAX_BLOCK_GROWTH * small,
                            "{key:?}: {small} -> {blocks} blocks:{}",
                            plan.outline()
                        );
                    }
                }
            }
        }
    }
    Ok(())
}
