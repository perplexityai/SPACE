//! Cost of the complete locking reads, including one publication covering
//! two sandboxes. More suspend cycles on the same keys mustn't turn a
//! projection into a scan of the history for every backup.

use crate::quarantine_publication as publication;
use crate::ready_suspend_projection::lock_candidates;
use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::plan::{PLAN_CACHE_MODES, PlanNode, explain_prepared};
use pplx_space_db_test_fixtures::{
    SEED_ORG_ID, SEED_USER_ID, insert_ready_worker_node, try_pg_test_db,
};
use pplx_space_sandbox_model::{
    SandboxId, SandboxQuarantineReasonCode, SandboxQuarantineRecoveryPolicy,
    SandboxQuarantineSource, SandboxTransitionReceiptKind,
};
use pplx_space_snapshot_model::SnapshotId;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;

const SHORT: i32 = 200;
const SCALE: i32 = 8;
const BINDS: publication::SuspendedProjectionBinds = publication::SuspendedProjectionBinds {
    recovery_receipt_kind: SandboxTransitionReceiptKind::QuarantineRecovery,
    quarantine_source: SandboxQuarantineSource::SbxManager,
    exact_policy: SandboxQuarantineRecoveryPolicy::ExactSuspendArtifact,
    exact_or_pre_quarantine_policy:
        SandboxQuarantineRecoveryPolicy::ExactOrPreQuarantineSuspendArtifact,
};

/// One distinct artifact per cycle, no current marker, and only the last
/// registration after the lifecycle change. Both reads must consult history.
async fn seed_history(
    pool: &PgPool,
    node: NodeId,
    count: i32,
) -> TestResult<(SandboxId, SnapshotId)> {
    let id = SandboxId::new();
    let newest = sqlx::query_scalar(sql!(
        "WITH sb AS (
             INSERT INTO sandboxes (id, user_id, org_id, lifecycle, placement, managed_by,
                                    active_node_id, target_node_id, placement_changed_at,
                                    lifecycle_changed_at, network_policy_generation)
             VALUES ($1, $2, $3, 'started', 'on_node', 'k8s', $4, $4,
                     NOW() - $5::int * INTERVAL '1 minute', NOW() - INTERVAL '30 seconds', 1)
             RETURNING id
         ), sn AS (
             INSERT INTO snapshots (id, sandbox_id, type, state, timestamp, generation,
                                    local_artifact_id, artifact_kind, artifact_origin,
                                    source_node_id, size_bytes)
             SELECT space_uuid_v7(), sb.id, 'full', 'ready',
                    NOW() - ($5 - i) * INTERVAL '1 minute', i,
                    space_uuid_v7(), 'full', 'suspend', $4, i
               FROM sb CROSS JOIN generate_series(1, $5) AS i
             RETURNING id, generation
         ), locations AS (
             INSERT INTO snapshot_storage_locations (id, snapshot_id, storage_connection_string)
             SELECT space_uuid_v7(), id, 's3://test-bucket/' || id FROM sn
         )
         SELECT id FROM sn WHERE generation = $5"
    ))
    .bind(id)
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .bind(node)
    .bind(count)
    .fetch_one(pool)
    .await?;
    Ok((id, newest))
}

// Inspect the same connection the store just used. Each substring uniquely
// identifies one prepared statement on that connection. A scalar subquery
// rejects ambiguous matches instead of measuring an arbitrary one.
async fn projection_sql(conn: &mut sqlx::PgConnection, needle: &str) -> TestResult<String> {
    let statement: Option<String> = sqlx::query_scalar(sql!(
        "SELECT (SELECT statement FROM pg_prepared_statements
                  WHERE NOT from_sql AND strpos(statement, $1) > 0)"
    ))
    .bind(needle)
    .fetch_one(conn)
    .await?;
    Ok(statement.ok_or_else(|| format!("no cached projection containing {needle}"))?)
}

async fn measure(pool: &PgPool, count: i32) -> TestResult<Vec<(PlanNode, PlanNode, PlanNode)>> {
    let node = NodeId::new();
    insert_ready_worker_node(pool, node).await?;
    let (first, snapshot) = seed_history(pool, node, count).await?;
    let (second, _) = seed_history(pool, node, count).await?;
    sqlx::query(sql!(
        "VACUUM ANALYZE sandboxes, snapshots, snapshot_storage_locations"
    ))
    .execute(pool)
    .await?;

    let input = serde_json::json!([
        {"sandbox_id": first.as_uuid(), "published_lifecycle": "suspended"},
        {"sandbox_id": second.as_uuid(), "published_lifecycle": "suspended"}
    ]);
    // A cheap plan that stopped finding the eligible rows isn't a win.
    let mut tx = pool.begin().await?;
    let ready = lock_candidates(&mut *tx, snapshot).await?;
    assert_eq!(ready.len(), 1);
    assert_eq!(ready[0].sandbox_id, first);
    let ready_query = projection_sql(&mut tx, "AS captured_artifact").await?;
    tx.rollback().await?;
    let mut tx = pool.begin().await?;
    let rows =
        publication::lock_suspended_projection_candidates(&mut *tx, node, input.clone(), BINDS)
            .await?;
    assert_eq!(rows.len(), 2);
    for id in [first, second] {
        assert!(rows.iter().any(|row| row.0 == id));
    }
    let publish_prelock_query = projection_sql(&mut tx, "ORDER BY s.id").await?;
    let publish_query = projection_sql(&mut tx, "AS published_artifact_id").await?;
    tx.rollback().await?;

    let ready_sql = format!("PREPARE ready(uuid) AS {ready_query}");
    let ready_args = format!("EXECUTE ready('{}')", snapshot.as_uuid());
    let publish_prelock_sql = format!(
        "PREPARE publish_prelock(uuid, jsonb, text, text, text, text, text) AS {publish_prelock_query}"
    );
    let publish_prelock_args = format!(
        "EXECUTE publish_prelock('{}', '{input}', '{}', '{}', '{}', '{}', '{}')",
        node.as_uuid(),
        BINDS.recovery_receipt_kind.as_str(),
        BINDS.quarantine_source.as_str(),
        BINDS.exact_policy.as_str(),
        BINDS.exact_or_pre_quarantine_policy.as_str(),
        SandboxQuarantineReasonCode::ResidentResumeFailed.as_str(),
    );
    let publish_sql = format!(
        "PREPARE publish(uuid, jsonb, text, text, text, text, text, uuid[]) AS {publish_query}"
    );
    let publish_args = format!(
        "EXECUTE publish('{}', '{input}', '{}', '{}', '{}', '{}', '{}', ARRAY['{}', '{}']::uuid[])",
        node.as_uuid(),
        BINDS.recovery_receipt_kind.as_str(),
        BINDS.quarantine_source.as_str(),
        BINDS.exact_policy.as_str(),
        BINDS.exact_or_pre_quarantine_policy.as_str(),
        SandboxQuarantineReasonCode::ResidentResumeFailed.as_str(),
        first.as_uuid(),
        second.as_uuid(),
    );
    let mut plans = Vec::new();
    for mode in PLAN_CACHE_MODES {
        plans.push((
            explain_prepared(pool, &ready_sql, &ready_args, mode).await?,
            explain_prepared(pool, &publish_prelock_sql, &publish_prelock_args, mode).await?,
            explain_prepared(pool, &publish_sql, &publish_args, mode).await?,
        ));
    }
    Ok(plans)
}

#[tokio::test]
async fn suspend_projection_work_scales_with_history() -> TestResult {
    // Separate clones keep the longer history out of the shorter plan's scans.
    let mut samples = Vec::new();
    for count in [SHORT, SHORT * SCALE] {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        // Match the service session even on servers with JIT enabled by default.
        let options = db
            .pool
            .connect_options()
            .as_ref()
            .clone()
            .options([("jit", "off")]);
        let pool = PgPool::connect_with(options).await?;
        samples.push(measure(&pool, count).await?);
        pool.close().await;
    }
    let mut regressions = Vec::new();
    for (i, mode) in PLAN_CACHE_MODES.into_iter().enumerate() {
        let (ready, publish_prelock, publish) = &samples[0][i];
        let (long_ready, long_publish_prelock, long_publish) = &samples[1][i];
        for (query, small, large) in [
            ("ready", ready, long_ready),
            ("publish_prelock", publish_prelock, long_publish_prelock),
            ("publish", publish, long_publish),
        ] {
            for (metric, before, after) in [
                ("buffers", small.blocks_touched(), large.blocks_touched()),
                (
                    "repeated rows",
                    small.repeated_rows_handled(),
                    large.repeated_rows_handled(),
                ),
            ] {
                // Allow twice linear growth for plan and index depth changes.
                if before == 0.0 || after == 0.0 || after > before * f64::from(2 * SCALE) {
                    regressions.push(format!("{query} {mode}: {metric} {before} -> {after}"));
                }
            }
        }
    }
    assert!(
        regressions.is_empty(),
        "expected nonzero work and at most {}x growth for {SCALE}x history:\n{}",
        2 * SCALE,
        regressions.join("\n")
    );
    Ok(())
}
