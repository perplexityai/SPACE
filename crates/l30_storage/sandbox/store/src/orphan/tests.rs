//! [`mark_orphan_lost`] against Postgres: what it writes, each refusal, and
//! that the plan's lost columns decide the same way as its re-check.

use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::{insert_ready_worker_node, try_pg_test_db};
use pplx_space_k8s_ids::PodUid;
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

use super::*;
use crate::drain_terminate::node_references;
use crate::k8s_executions::ownership_test_fixture::{SeededExecution, insert_execution};

const STOP: &[&str] = &["failed", "quarantined", "deleted"];
const LIVE: &[&str] = &["started", "paused", "resuming", "pausing", "stopping"];
const PENDING: &[&str] = &["creating", "starting"];
const IDLE_SECS: i64 = 7 * 24 * 60 * 60;
const UID: &str = "uid-lost";
const K8S_NODE: &str = "worker-lost-a";

fn guard<'a>(name: &'a str, uid: &'a PodUid) -> OrphanGuard<'a> {
    OrphanGuard::PodName {
        name,
        uid: Some(uid),
        live_pod_required_lifecycles: LIVE,
        pending_pod_lifecycles: PENDING,
        create_age_threshold_secs: 300,
        lost_idle_secs: IDLE_SECS,
    }
}

struct LostCandidate {
    sandbox_id: SandboxId,
    node_id: NodeId,
    execution: SeededExecution,
}

/// A placed `started` row whose every activity clock, lifecycle change and
/// active execution update is eight days old, with an open, applied port
/// exposure on its node: the shape the lost outcome gives up.
async fn insert_lost_candidate(pool: &PgPool) -> TestResult<LostCandidate> {
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    insert_ready_worker_node(pool, node_id).await?;
    sqlx::query(sql!(
        "INSERT INTO sandboxes
            (id, user_id, org_id, managed_by, lifecycle, placement, active_node_id,
             target_node_id, placement_changed_at, template_id,
             network_policy_generation, lifecycle_changed_at, last_command_at,
             last_access_at, last_used_at)
         VALUES ($1, $2, $3, 'k8s', 'started', 'on_node', $4, $4,
                 NOW() - INTERVAL '8 days', 'tmpl-store-test', 1,
                 NOW() - INTERVAL '8 days', NOW() - INTERVAL '8 days',
                 NOW() - INTERVAL '8 days', NOW() - INTERVAL '8 days')"
    ))
    .bind(sandbox_id)
    .bind(pplx_space_db_test_fixtures::SEED_USER_ID)
    .bind(pplx_space_db_test_fixtures::SEED_ORG_ID)
    .bind(node_id)
    .execute(pool)
    .await?;
    let execution = insert_execution(pool, sandbox_id, 1, "running", true, Some(UID)).await?;
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET k8s_node_name = $2, updated_at = NOW() - INTERVAL '8 days'
          WHERE id = $1"
    ))
    .bind(execution.id)
    .bind(K8S_NODE)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO sandbox_port_exposures
            (sandbox_id, protocol, guest_port, visibility, source, desired_state,
             apply_state, last_applied_node_id, last_bridge_status, last_observed_at)
         VALUES ($1, 'tcp', 8080, 'private', 'api', 'open', 'applied', $2, 'direct', NOW())"
    ))
    .bind(sandbox_id)
    .bind(node_id)
    .execute(pool)
    .await?;
    Ok(LostCandidate {
        sandbox_id,
        node_id,
        execution,
    })
}

/// Run `statement` with `$1` = the sandbox id, `$2` = its active node.
async fn exec(pool: &PgPool, statement: &'static str, candidate: &LostCandidate) -> TestResult {
    sqlx::query(sqlx::AssertSqlSafe(statement))
        .bind(candidate.sandbox_id)
        .bind(candidate.node_id)
        .execute(pool)
        .await?;
    Ok(())
}

/// A full snapshot of the sandbox in `state`, taken now, with a live storage
/// location and no artifact identity, as a markerless suspend leaves one.
async fn insert_snapshot(pool: &PgPool, sandbox_id: SandboxId, state: &str) -> TestResult {
    insert_snapshot_aged(pool, sandbox_id, state, 0).await
}

/// [`insert_snapshot`], taken `age_hours` ago.
async fn insert_snapshot_aged(
    pool: &PgPool,
    sandbox_id: SandboxId,
    state: &str,
    age_hours: i64,
) -> TestResult {
    let snapshot_id = Uuid::now_v7();
    sqlx::query(sql!(
        "INSERT INTO snapshots (id, sandbox_id, type, state, timestamp)
         VALUES ($1, $2, 'full', $3, NOW() - make_interval(hours => $4::INT))"
    ))
    .bind(snapshot_id)
    .bind(sandbox_id)
    .bind(state)
    .bind(age_hours)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string)
         VALUES ($1, 's3://synthetic-bucket/snapshot')"
    ))
    .bind(snapshot_id)
    .execute(pool)
    .await?;
    Ok(())
}

#[derive(Debug, PartialEq, Eq, sqlx::FromRow)]
struct RowState {
    lifecycle: String,
    placement: String,
    active_node_id: Option<NodeId>,
    target_node_id: Option<NodeId>,
    has_placement_changed_at: bool,
}

async fn row_state(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<RowState> {
    Ok(sqlx::query_as(sql!(
        "SELECT lifecycle, placement, active_node_id, target_node_id,
                placement_changed_at IS NOT NULL AS has_placement_changed_at
           FROM sandboxes
          WHERE id = $1"
    ))
    .bind(sandbox_id)
    .fetch_one(pool)
    .await?)
}

/// The plan's verdict and the write's, in one transaction each: whether the
/// plan reads the row as lost (shape, idle and the plan's own refusals) and
/// whether the write gave it up. The write's transaction commits.
async fn plan_and_mark(pool: &PgPool, candidate: &LostCandidate) -> TestResult<(bool, bool)> {
    let uid = PodUid::parse(UID).expect("a pod UID");
    let guard = guard(&candidate.execution.pod_name, &uid);
    let mut tx = pool.begin().await?;
    lock_orphan_observation(&mut *tx, candidate.sandbox_id).await?;
    let planned = plan::lock_plan(&mut *tx, candidate.sandbox_id, STOP, &guard)
        .await?
        .is_some_and(|plan| {
            plan.lost_shape
                && plan.lost_idle
                && !plan.recoverable
                && !plan.creating_snapshot
                && !plan.node_reports_copy
        });
    let marked = mark_orphan_lost(&mut *tx, candidate.sandbox_id, STOP, &guard).await?;
    tx.commit().await?;
    if let Some(resolution) = &marked {
        assert_eq!(resolution.from_lifecycle, SandboxLifecycle::Started);
        assert_eq!(resolution.active_node_id, Some(candidate.node_id));
        assert!(!resolution.clear_marker());
    }
    Ok((planned, marked.is_some()))
}

#[tokio::test(flavor = "current_thread")]
async fn mark_orphan_lost_fails_the_row_and_releases_its_node() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let candidate = insert_lost_candidate(pool).await?;
    let before = node_references(pool, candidate.node_id, Some(K8S_NODE), 10).await?;
    assert_eq!(before.active, vec![candidate.sandbox_id]);
    assert_eq!(before.target, vec![candidate.sandbox_id]);
    assert_eq!(before.executions, vec![candidate.sandbox_id]);

    assert_eq!(plan_and_mark(pool, &candidate).await?, (true, true));

    assert_eq!(
        row_state(pool, candidate.sandbox_id).await?,
        RowState {
            lifecycle: "failed".to_string(),
            placement: "unplaced".to_string(),
            active_node_id: None,
            target_node_id: None,
            has_placement_changed_at: false,
        }
    );
    let (active, state): (bool, String) = sqlx::query_as(sql!(
        "SELECT active, state FROM sandbox_k8s_executions WHERE id = $1"
    ))
    .bind(candidate.execution.id)
    .fetch_one(pool)
    .await?;
    assert!(!active);
    assert_eq!(state, "forgotten");
    let exposure: (String, String, Option<NodeId>, Option<String>) = sqlx::query_as(sql!(
        "SELECT desired_state, apply_state, last_applied_node_id, last_bridge_status
           FROM sandbox_port_exposures
          WHERE sandbox_id = $1"
    ))
    .bind(candidate.sandbox_id)
    .fetch_one(pool)
    .await?;
    assert_eq!(
        exposure,
        ("open".to_string(), "pending".to_string(), None, None)
    );
    assert!(
        node_references(pool, candidate.node_id, Some(K8S_NODE), 10)
            .await?
            .is_empty()
    );

    // A second pass finds a terminal row and writes nothing.
    assert_eq!(plan_and_mark(pool, &candidate).await?, (false, false));
    Ok(())
}

/// Each case changes one thing the lost outcome depends on; the plan and the
/// write both refuse, and the row keeps its lifecycle and node.
#[tokio::test(flavor = "current_thread")]
async fn mark_orphan_lost_refuses_each_thing_it_re_checks() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;

    // Each row carries `(case, mutation_sql, refused_by_preempted)`.
    // `mark_orphan_preempted` bypasses only `lost_idle`, so the five idle-clock
    // cases and `started -> paused` (which is refused by `mark_orphan_lost`
    // solely via the `lifecycle_changed_at = NOW()` trigger) are not refused by
    // `mark_orphan_preempted`; every other guard must refuse both.
    let single_statement_cases: &[(&str, &'static str, bool)] = &[
        (
            "not idle: last command",
            "UPDATE sandboxes SET last_command_at = NOW() - INTERVAL '6 days' WHERE id = $1 AND $2::uuid IS NOT NULL",
            false,
        ),
        (
            "not idle: last access",
            "UPDATE sandboxes SET last_access_at = NOW() - INTERVAL '6 days' WHERE id = $1 AND $2::uuid IS NOT NULL",
            false,
        ),
        (
            "not idle: last use",
            "UPDATE sandboxes SET last_used_at = NOW() - INTERVAL '6 days' WHERE id = $1 AND $2::uuid IS NOT NULL",
            false,
        ),
        (
            "not idle: lifecycle change",
            "UPDATE sandboxes SET lifecycle_changed_at = NOW() - INTERVAL '6 days' WHERE id = $1 AND $2::uuid IS NOT NULL",
            false,
        ),
        (
            "not idle: execution update",
            "UPDATE sandbox_k8s_executions SET updated_at = NOW() - INTERVAL '6 days' WHERE sandbox_id = $1 AND active AND $2::uuid IS NOT NULL",
            false,
        ),
        (
            "node reports it",
            "INSERT INTO sandbox_observed_states (sandbox_id, node_id, status) VALUES ($1, $2, 'failed')",
            true,
        ),
        (
            "lifecycle changed to another live lifecycle",
            "UPDATE sandboxes SET lifecycle = 'paused' WHERE id = $1 AND $2::uuid IS NOT NULL",
            false,
        ),
        (
            "lifecycle changed underneath",
            "UPDATE sandboxes SET lifecycle = 'suspended' WHERE id = $1 AND $2::uuid IS NOT NULL",
            true,
        ),
        (
            "local-artifact marker",
            "UPDATE sandboxes
                SET current_local_artifact_id = gen_random_uuid(),
                    current_local_artifact_kind = 'disk',
                    current_local_artifact_origin = 'stop'
              WHERE id = $1 AND $2::uuid IS NOT NULL",
            true,
        ),
        (
            "backup pending on its node",
            "INSERT INTO node_local_backup_pending (node_id, sandbox_id, artifact_id, artifact_kind)
             VALUES ($2, $1, gen_random_uuid(), 'disk')",
            true,
        ),
        (
            // Only the `creating` clause refuses it: the restore-source check
            // lets through an upload from the active node that has gone quiet.
            "snapshot still being created on its active node",
            "INSERT INTO snapshots (id, sandbox_id, type, state, timestamp, source_node_id)
             VALUES (gen_random_uuid(), $1, 'full', 'creating', NOW() - INTERVAL '8 days', $2)",
            true,
        ),
        (
            "execution swapped",
            "WITH retired AS (
                 UPDATE sandbox_k8s_executions
                    SET active = FALSE, terminated_at = NOW() - INTERVAL '8 days'
                  WHERE sandbox_id = $1 AND active AND $2::uuid IS NOT NULL
                  RETURNING sandbox_id
             )
             INSERT INTO sandbox_k8s_executions
                 (sandbox_id, generation, pod_name, pod_namespace, pod_uid, state, active,
                  updated_at)
             SELECT sandbox_id, 2, 'sbx-swapped-' || gen_random_uuid(), 'space-sandboxes',
                    'uid-swapped', 'running', TRUE, NOW() - INTERVAL '8 days'
               FROM retired",
            true,
        ),
    ];
    for (case, statement, refused_by_preempted) in single_statement_cases {
        let candidate = insert_lost_candidate(pool).await?;
        exec(pool, statement, &candidate).await?;
        let expected_lifecycle = row_state(pool, candidate.sandbox_id).await?.lifecycle;
        assert_eq!(
            plan_and_mark(pool, &candidate).await?,
            (false, false),
            "{case}"
        );
        if *refused_by_preempted {
            assert!(
                !mark_preempted(pool, &candidate).await?,
                "mark_orphan_preempted must refuse: {case}"
            );
        }
        let after = row_state(pool, candidate.sandbox_id).await?;
        assert_eq!(after.lifecycle, expected_lifecycle, "{case}");
        assert_eq!(after.active_node_id, Some(candidate.node_id), "{case}");
    }

    // Recoverable: a ready suspend snapshot taken after every clock.
    let candidate = insert_lost_candidate(pool).await?;
    insert_snapshot(pool, candidate.sandbox_id, "ready").await?;
    assert_eq!(plan_and_mark(pool, &candidate).await?, (false, false));
    assert!(!mark_preempted(pool, &candidate).await?);
    assert_eq!(
        row_state(pool, candidate.sandbox_id).await?.lifecycle,
        "started"
    );

    // A ready snapshot that covers the activity clocks but predates the
    // lifecycle change: the row isn't recoverable, so only the restore-source
    // check refuses it.
    let candidate = insert_lost_candidate(pool).await?;
    exec(
        pool,
        "UPDATE sandboxes SET lifecycle_changed_at = NOW() - INTERVAL '7 days 12 hours'
          WHERE id = $1 AND $2::uuid IS NOT NULL",
        &candidate,
    )
    .await?;
    insert_snapshot_aged(pool, candidate.sandbox_id, "ready", 8 * 24 - 6).await?;
    let uid = PodUid::parse(UID).expect("a pod UID");
    let plan = plan::read_plan(
        pool,
        candidate.sandbox_id,
        STOP,
        &guard(&candidate.execution.pod_name, &uid),
    )
    .await?
    .expect("the row matches the guard");
    assert!(!plan.recoverable && plan.lost_idle && !plan.lost_shape);
    assert_eq!(plan_and_mark(pool, &candidate).await?, (false, false));
    assert!(!mark_preempted(pool, &candidate).await?);
    assert_eq!(
        row_state(pool, candidate.sandbox_id).await?.lifecycle,
        "started"
    );

    // A create that crashed before its pod ran: the guard admits a
    // pending-pod lifecycle whose execution is stale, so only the lost
    // shape's lifecycle refuses it. The second statement backdates the
    // lifecycle change the first one stamped.
    let candidate = insert_lost_candidate(pool).await?;
    for statement in [
        "UPDATE sandboxes SET lifecycle = 'creating' WHERE id = $1 AND $2::uuid IS NOT NULL",
        "UPDATE sandboxes SET lifecycle_changed_at = NOW() - INTERVAL '8 days'
          WHERE id = $1 AND $2::uuid IS NOT NULL",
        "UPDATE sandbox_k8s_executions SET state = 'creating'
          WHERE sandbox_id = $1 AND active AND $2::uuid IS NOT NULL",
    ] {
        exec(pool, statement, &candidate).await?;
    }
    assert_eq!(plan_and_mark(pool, &candidate).await?, (false, false));
    assert!(!mark_preempted(pool, &candidate).await?);
    assert_eq!(
        row_state(pool, candidate.sandbox_id).await?.lifecycle,
        "creating"
    );

    // A snapshot still being created.
    let candidate = insert_lost_candidate(pool).await?;
    insert_snapshot(pool, candidate.sandbox_id, "creating").await?;
    assert_eq!(plan_and_mark(pool, &candidate).await?, (false, false));
    assert!(!mark_preempted(pool, &candidate).await?);
    assert_eq!(
        row_state(pool, candidate.sandbox_id).await?.lifecycle,
        "started"
    );

    // The other guards never give a row up as lost.
    let candidate = insert_lost_candidate(pool).await?;
    let mut tx = pool.begin().await?;
    for other in [
        OrphanGuard::Forgotten {
            active_execution_required_lifecycles: LIVE,
        },
        OrphanGuard::LegacyDeleting,
    ] {
        assert!(
            mark_orphan_lost(&mut *tx, candidate.sandbox_id, STOP, &other)
                .await?
                .is_none()
        );
        assert!(
            mark_orphan_preempted(&mut *tx, candidate.sandbox_id, STOP, &other)
                .await?
                .is_none()
        );
    }
    tx.rollback().await?;
    Ok(())
}

/// A row with no active node is lost only while no node reports it at all.
#[tokio::test(flavor = "current_thread")]
async fn mark_orphan_lost_without_an_active_node_needs_no_report_from_any_node() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    for (observed, expected) in [(true, (false, false)), (false, (true, true))] {
        let candidate = insert_lost_candidate(pool).await?;
        exec(
            pool,
            "UPDATE sandboxes SET active_node_id = NULL WHERE id = $1 AND $2::uuid IS NOT NULL",
            &candidate,
        )
        .await?;
        if observed {
            exec(
                pool,
                "INSERT INTO sandbox_observed_states (sandbox_id, node_id, status)
                 VALUES ($1, $2, 'failed')",
                &candidate,
            )
            .await?;
        }
        let uid = PodUid::parse(UID).expect("a pod UID");
        let guard = guard(&candidate.execution.pod_name, &uid);
        let mut tx = pool.begin().await?;
        let planned = plan::lock_plan(&mut *tx, candidate.sandbox_id, STOP, &guard)
            .await?
            .is_some_and(|plan| plan.lost_shape && plan.lost_idle && !plan.node_reports_copy);
        let marked = mark_orphan_lost(&mut *tx, candidate.sandbox_id, STOP, &guard)
            .await?
            .is_some();
        tx.commit().await?;
        assert_eq!((planned, marked), expected, "observed: {observed}");
    }
    Ok(())
}

async fn mark_preempted(pool: &PgPool, candidate: &LostCandidate) -> TestResult<bool> {
    let uid = PodUid::parse(UID).expect("a pod UID");
    let guard = guard(&candidate.execution.pod_name, &uid);
    let mut tx = pool.begin().await?;
    let marked = mark_orphan_preempted(&mut *tx, candidate.sandbox_id, STOP, &guard)
        .await?
        .is_some();
    tx.commit().await?;
    Ok(marked)
}

/// A recently active (non-idle) row is refused by `mark_orphan_lost` but
/// marked `failed` immediately by `mark_orphan_preempted`, while all other
/// safety guards (e.g. an in-flight `creating` snapshot) still block it.
#[tokio::test(flavor = "current_thread")]
async fn mark_orphan_preempted_bypasses_only_idle_gate() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let uid = PodUid::parse(UID).expect("a pod UID");

    // Non-idle candidate: `mark_orphan_lost` refuses, `mark_orphan_preempted` succeeds.
    let candidate = insert_lost_candidate(pool).await?;
    exec(
        pool,
        "UPDATE sandboxes SET last_command_at = NOW() WHERE id = $1 AND $2::uuid IS NOT NULL",
        &candidate,
    )
    .await?;
    let g = guard(&candidate.execution.pod_name, &uid);
    let mut tx = pool.begin().await?;
    assert!(
        mark_orphan_lost(&mut *tx, candidate.sandbox_id, STOP, &g)
            .await?
            .is_none(),
        "non-idle row must still wait under mark_orphan_lost"
    );
    let resolution = mark_orphan_preempted(&mut *tx, candidate.sandbox_id, STOP, &g)
        .await?
        .expect("preempted row transitions to failed immediately");
    assert_eq!(resolution.from_lifecycle, SandboxLifecycle::Started);
    tx.commit().await?;
    assert_eq!(
        row_state(pool, candidate.sandbox_id).await?.lifecycle,
        "failed"
    );

    // An in-flight snapshot still blocks `mark_orphan_preempted`.
    let snapshotting = insert_lost_candidate(pool).await?;
    insert_snapshot(pool, snapshotting.sandbox_id, "creating").await?;
    let g = guard(&snapshotting.execution.pod_name, &uid);
    let mut tx = pool.begin().await?;
    assert!(
        mark_orphan_preempted(&mut *tx, snapshotting.sandbox_id, STOP, &g)
            .await?
            .is_none(),
        "creating snapshot must still block mark_orphan_preempted"
    );
    tx.rollback().await?;
    Ok(())
}
