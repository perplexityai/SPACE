//! Work per capture on the wake reads and the proof run under the repair's
//! row locks. Both pin states must actually select and release the latest
//! capture; explaining an empty branch would measure the wrong work.

use std::collections::HashMap;

use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::plan::{PLAN_CACHE_MODES, PlanNode};
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, pg_test_db_with_max_connections};
use pplx_space_node_model::SubstrateKind;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_portability::retry_restore_history;
use pplx_space_snapshot_model::SnapshotId;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::{PgPool, Row as _, types::Json};
use uuid::Uuid;

use super::super::tests::{TTL_SECS, insert_node, insert_sandbox};
use super::{FACTS, repair_pins};
use crate::restore_source::{
    RestoreSourceMode::{NewestFull, PlacementFresh, Retry},
    RestoreSourcePlacement, SuspendRestoreSnapshot, durable_query, select_restore_source,
    selection_query, suspend_restore_storage_uri,
};

const SMALL: i32 = 200;
const SCALE: i32 = 4;
// Repair makes three selections. Allow several repeated probes and joins
// per backup per selection, not a walk of the history for each backup.
// For 4x the history, allow linear buffer growth plus index depth, not 16x.
const MAX_REPEATED_PER_BACKUP: f64 = 24.0;
const MAX_BLOCK_GROWTH: f64 = 7.0;

// Batch time-ordered IDs rather than invoking the database function per row.
fn ids(n: usize) -> Vec<Uuid> {
    (0..n).map(|_| Uuid::now_v7()).collect()
}

// Record every nth generation, or none. Every backup is a distinct
// artifact: a missing generation cannot be borrowed from another attempt.
async fn history(pool: &PgPool, owners: &[Uuid], count: i32, stride: Option<i32>) -> TestResult {
    let rows = owners.len() * usize::try_from(count)?;
    let inserted = sqlx::query(sql!(
        "WITH backups AS (
             INSERT INTO snapshots (id, sandbox_id, type, state, timestamp, local_artifact_id,
                                    artifact_kind, artifact_origin, generation, org_id)
             SELECT ($5::uuid[])[row_number() OVER ()], owner, 'full', 'ready',
                    NOW() - INTERVAL '10 minutes' - ($2 - g) * INTERVAL '1 second',
                    ($6::uuid[])[row_number() OVER ()],
                    'full', 'suspend', CASE WHEN g % $4::int = 0 THEN g END, $3
               FROM unnest($1::uuid[]) owner CROSS JOIN generate_series(1, $2::int) g
             RETURNING id
         )
         INSERT INTO snapshot_storage_locations (id, snapshot_id, storage_connection_string, org_id)
         SELECT ($7::uuid[])[row_number() OVER ()], id,
                's3://test-bucket/history/' || id || '?region=us-east-1', $3
           FROM backups"
    ))
    .bind(owners)
    .bind(count)
    .bind(SEED_ORG_ID)
    .bind(stride)
    .bind(ids(rows))
    .bind(ids(rows))
    .bind(ids(rows))
    .execute(pool)
    .await?;
    assert_eq!(
        inserted.rows_affected(),
        owners.len() as u64 * u64::try_from(count)?
    );
    Ok(())
}

// Split the 2,000 unrelated owners into four batches so their inserts can
// overlap the measured histories on the same pool.
async fn unrelated_history(pool: &PgPool) -> TestResult {
    // A per-candidate scan of unrelated owners must not be cheap.
    let others: Vec<Uuid> = sqlx::query_scalar(sql!(
        "INSERT INTO sandboxes (id, user_id, org_id, managed_by, lifecycle, network_policy_generation)
         SELECT id, $1, $2, $3, 'suspended', 1 FROM unnest($4::uuid[]) id
         RETURNING id"
    ))
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .bind(SubstrateKind::Kubernetes)
    .bind(ids(500))
    .fetch_all(pool)
    .await?;
    assert_eq!(others.len(), 500);
    history(pool, &others, 4, Some(1)).await
}

#[tokio::test]
async fn restore_and_locked_repair_scale_with_capture_history() -> TestResult {
    let db = pg_test_db_with_max_connections(6).await?;
    let pool = &db.pool;
    let seed = async |stride| -> TestResult<_> {
        // Each repair locks its node. Independent histories need not queue
        // behind one another on the same row.
        let node = insert_node(pool).await?;
        let small = insert_sandbox(pool, "suspended", Some(node), None).await?;
        let large = insert_sandbox(pool, "suspended", Some(node), None).await?;
        history(pool, &[small.as_uuid()], SMALL, stride).await?;
        history(pool, &[large.as_uuid()], SMALL * SCALE, stride).await?;
        Ok((node, [small, large]))
    };
    // Seed the unrelated owners alongside the measured histories. Analyze
    // only after all inserts finish so every plan sees the same population.
    let (known, missing, mixed, (), (), (), ()) = tokio::try_join!(
        seed(Some(1)),
        seed(None),
        seed(Some(2)),
        unrelated_history(pool),
        unrelated_history(pool),
        unrelated_history(pool),
        unrelated_history(pool),
    )?;
    sqlx::query(sql!(
        "VACUUM (ANALYZE) snapshots, snapshot_storage_locations, sandboxes"
    ))
    .execute(pool)
    .await?;
    tokio::try_join!(
        check_history(pool, known, Some(1)),
        check_history(pool, missing, None),
        check_history(pool, mixed, Some(2)),
    )?;
    Ok(())
}

async fn check_history(
    pool: &PgPool,
    (node, ids): (NodeId, [SandboxId; 2]),
    stride: Option<i32>,
) -> TestResult {
    let mut baseline = HashMap::new();
    for (id, count) in ids.into_iter().zip([SMALL, SMALL * SCALE]) {
        // Exercise both evacuation and takeover in the durability read.
        sqlx::query(sql!(
            "UPDATE sandboxes SET evacuation_restore_target = 'started',
                    placement_changed_at = CASE WHEN $2 THEN placement_changed_at END
              WHERE id = $1"
        ))
        .bind(id)
        .bind(stride.is_some())
        .execute(pool)
        .await?;
        // Only the alternating history can infer rank zero: each capture
        // missing a generation precedes a ready one from a later execution.
        let history = retry_restore_history("s");
        let query = sql!(format!(
            "SELECT sn.id, sn.local_artifact_id, COUNT(sn.generation) OVER (),
                    (SELECT COUNT(*) FROM ({history}) h WHERE h.rank = 0 AND h.full_rank = 0)
               FROM sandboxes s JOIN snapshots sn ON sn.sandbox_id = s.id
              WHERE s.id = $1 ORDER BY sn.timestamp DESC LIMIT 1"
        ));
        let (latest, artifact, recorded, inferred): (SnapshotId, Uuid, i64, i64) =
            sqlx::query_as(sqlx::AssertSqlSafe(query))
                .bind(id)
                .fetch_one(pool)
                .await?;
        assert_eq!(recorded, i64::from(stride.map_or(0, |n| count / n)));
        let expected = if recorded == 0 {
            0
        } else {
            i64::from(count) - recorded
        };
        assert_eq!(inferred, expected);
        for pinned in [false, true] {
            if pinned {
                super::tests::mark(pool, id, artifact).await?;
            }
            let mut cases = Vec::new();
            for (mode, legacy) in [
                (PlacementFresh, SuspendRestoreSnapshot::PlacementFresh),
                (NewestFull, SuspendRestoreSnapshot::NewestRemote),
                (Retry, SuspendRestoreSnapshot::RestoreRetrySource),
            ] {
                let (current, old) = tokio::try_join!(
                    select_restore_source(pool, id, mode, RestoreSourcePlacement::Any),
                    suspend_restore_storage_uri(pool, id, legacy),
                )?;
                let selected = current.selected().expect("a ready capture");
                assert_eq!(selected.snapshot_id, latest, "{mode:?}");
                assert_eq!(old, Some(selected.storage_connection_string), "{mode:?}");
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

            let mut probes = String::new();
            for (_, query, types, args) in &cases {
                probes.push_str(&format!(
                    "PREPARE probe({types}) AS {query}\n;\n\
                     EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, FORMAT JSON) EXECUTE probe({args});\n\
                     DEALLOCATE probe;\n"
                ));
            }
            let [custom, generic] = PLAN_CACHE_MODES;
            let (custom_plans, generic_plans) = tokio::try_join!(
                explain(pool, custom, &probes),
                explain(pool, generic, &probes),
            )?;
            for (mode, plans) in [(custom, custom_plans), (generic, generic_plans)] {
                assert_eq!(plans.len(), cases.len(), "{mode}");
                for ((label, ..), plan) in cases.iter().zip(plans) {
                    let rows = plan.repeated_rows_handled();
                    let blocks = plan.blocks_touched();
                    let key = (label.clone(), mode, pinned, stride);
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

// One round trip per mode instead of a new connection per plan. A simple
// query runs the batch in one implicit transaction, so SET LOCAL expires
// before the connection returns to the pool. Only the probe is deallocated,
// not the prepared statements cached by sqlx.
async fn explain(pool: &PgPool, mode: &str, probes: &str) -> TestResult<Vec<PlanNode>> {
    #[derive(serde::Deserialize)]
    struct Explained {
        #[serde(rename = "Plan")]
        plan: PlanNode,
    }

    let batch = sql!(format!("SET LOCAL plan_cache_mode = {mode};\n{probes}"));
    let fetched = sqlx::raw_sql(sqlx::AssertSqlSafe(batch))
        .fetch_all(pool)
        .await?;
    // Decoding a batch of nested plans must not stall the other queries
    // on the single-threaded test runtime.
    tokio::task::spawn_blocking(move || {
        fetched
            .iter()
            .map(|row| {
                let Json([Explained { plan }]) = row.try_get(0)?;
                Ok(plan)
            })
            .collect()
    })
    .await?
}
