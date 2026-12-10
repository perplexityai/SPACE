use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use pplx_space_accounts::NodeId;

use super::*;
use pplx_space_db_test_fixtures::{pg_test_db, pg_test_db_with_max_connections};
use sqlx::PgPool;

type TestResult<T = ()> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

async fn insert_node(
    pool: &PgPool,
    node_id: NodeId,
    role: &str,
    managed_by: &str,
    direct_endpoint: Option<&str>,
) -> TestResult {
    sqlx::query(sql!(
        "INSERT INTO nodes (id, role, managed_by, state)
         VALUES ($1, $2, $3, 'registered')"
    ))
    .bind(node_id)
    .bind(role)
    .bind(managed_by)
    .execute(pool)
    .await?;
    if let Some(endpoint) = direct_endpoint {
        sqlx::query(sql!(
            "INSERT INTO node_direct (node_id, name, node_api_endpoint)
             VALUES ($1, $2, $3)"
        ))
        .bind(node_id)
        .bind(format!("node-{node_id}"))
        .bind(endpoint)
        .execute(pool)
        .await?;
    }
    Ok(())
}

#[test]
fn normalize_trigger_reason_defaults_empty_reason() {
    assert_eq!(normalize_trigger_reason("   "), "unspecified");
}

#[test]
fn normalize_trigger_reason_truncates_long_reason() {
    let reason = "a".repeat(RECONCILE_REASON_MAX_CHARS + 8);
    assert_eq!(
        normalize_trigger_reason(&reason).len(),
        RECONCILE_REASON_MAX_CHARS
    );
}

#[tokio::test(flavor = "current_thread")]
async fn enqueue_claim_and_complete_coalesces_reasons() -> TestResult {
    let db = pg_test_db().await?;
    let node_id = NodeId::new();
    insert_node(
        &db.pool,
        node_id,
        SpaceNodeRole::Worker.as_str(),
        "space",
        Some("127.0.0.1:9800"),
    )
    .await?;

    enqueue_triggers(
        &db.pool,
        [node_id],
        ReconcileReason::SandboxDesiredStateUpdated,
    )
    .await?;
    enqueue_triggers(
        &db.pool,
        [node_id],
        ReconcileReason::SandboxNetworkPolicyUpdated,
    )
    .await?;

    let claim = claim_triggers(&db.pool, 10).await?;
    assert_eq!(claim.triggers.len(), 1);
    assert_eq!(
        claim.triggers[0].reasons,
        vec![
            ReconcileReason::SandboxNetworkPolicyUpdated,
            ReconcileReason::SandboxDesiredStateUpdated,
        ]
    );
    assert_eq!(
        claim.triggers[0].diagnostic_reason,
        "sandbox_network_policy_updated,sandbox_desired_state_updated"
    );

    complete_claim(
        &Db::from(db.pool.clone()),
        &claim.claim_token,
        &[node_id],
        &[],
    )
    .await?;
    let count: i64 = sqlx::query_scalar(sql!(
        "SELECT COUNT(*)::BIGINT FROM node_reconcile_triggers WHERE node_id = $1"
    ))
    .bind(node_id)
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(count, 0);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn enqueue_rejects_cluster_role_nodes() -> TestResult {
    let db = pg_test_db().await?;
    let worker_node_id = NodeId::new();
    let cluster_node_id = NodeId::new();
    insert_node(
        &db.pool,
        worker_node_id,
        SpaceNodeRole::Worker.as_str(),
        "space",
        Some("127.0.0.1:9800"),
    )
    .await?;
    insert_node(
        &db.pool,
        cluster_node_id,
        SpaceNodeRole::Cluster.as_str(),
        "space",
        Some("127.0.0.1:9801"),
    )
    .await?;

    let error = enqueue_triggers(
        &db.pool,
        [worker_node_id, cluster_node_id],
        ReconcileReason::ManualNodeReconcile,
    )
    .await
    .expect_err("cluster-role trigger target should be rejected");
    assert!(error.to_string().contains("worker or builder"));

    let count: i64 =
        sqlx::query_scalar(sql!("SELECT COUNT(*)::BIGINT FROM node_reconcile_triggers"))
            .fetch_one(&db.pool)
            .await?;
    assert_eq!(count, 0);
    Ok(())
}

/// Two enqueues over the same nodes lock their trigger rows in node-id order,
/// whichever plan each runs the upsert with. The settings force each plan mode;
/// on the fixture's Postgres, `nodes` never analyzed, the custom plan without
/// hash aggregation walks the sorted ids, the generic one scans `nodes`, stored
/// in descending id order. A third enqueue holds the middle row, so without the
/// ORDER BY each would hold one end and wait on the middle, then on the other:
/// a deadlock (40P01).
#[tokio::test(flavor = "current_thread")]
async fn concurrent_enqueues_on_different_plans_do_not_deadlock() -> TestResult {
    // The holder, the two enqueues, and the lock probe.
    let db = pg_test_db_with_max_connections(4).await?;
    let mut node_ids = [NodeId::new(), NodeId::new(), NodeId::new()];
    node_ids.sort();
    for &node_id in node_ids.iter().rev() {
        insert_node(
            &db.pool,
            node_id,
            SpaceNodeRole::Worker.as_str(),
            "k8s",
            None,
        )
        .await?;
    }
    let reason = ReconcileReason::TemplateDesiredStateUpdated;

    let mut holder = db.pool.begin().await?;
    enqueue_triggers_tx(&mut *holder, [node_ids[1]], reason).await?;
    let (custom_pid, custom) = spawn_enqueue(
        &db.pool,
        &[
            ("plan_cache_mode", "force_custom_plan"),
            ("enable_hashagg", "off"),
        ],
        node_ids,
        reason,
    )
    .await?;
    wait_until_waiting(&db.pool, custom_pid).await?;
    let (generic_pid, generic) = spawn_enqueue(
        &db.pool,
        &[("plan_cache_mode", "force_generic_plan")],
        node_ids,
        reason,
    )
    .await?;
    wait_until_waiting(&db.pool, generic_pid).await?;
    holder.commit().await?;

    let custom = tokio::time::timeout(Duration::from_secs(10), custom).await??;
    let generic = tokio::time::timeout(Duration::from_secs(10), generic).await??;
    assert!(
        matches!((&custom, &generic), (Ok(3), Ok(3))),
        "custom plan: {custom:?}, generic plan: {generic:?}"
    );
    Ok(())
}

/// Start an enqueue of `node_ids`, in its own transaction, on a connection
/// with `settings` applied, and return that connection's backend pid.
async fn spawn_enqueue(
    pool: &PgPool,
    settings: &[(&str, &str)],
    node_ids: [NodeId; 3],
    reason: ReconcileReason,
) -> TestResult<(i32, tokio::task::JoinHandle<Result<u64, sqlx::Error>>)> {
    let mut conn = pool.acquire().await?;
    for (name, value) in settings {
        sqlx::query(sql!("SELECT set_config($1, $2, false)"))
            .bind(name)
            .bind(value)
            .execute(&mut *conn)
            .await?;
    }
    let pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&mut *conn)
        .await?;
    let enqueue = tokio::spawn(async move {
        let mut tx = sqlx::Connection::begin(&mut *conn).await?;
        let queued = enqueue_triggers_tx(&mut *tx, node_ids, reason).await?;
        tx.commit().await?;
        Ok(queued)
    });
    Ok((pid, enqueue))
}

/// Return once backend `pid` waits on a lock another backend holds.
async fn wait_until_waiting(pool: &PgPool, pid: i32) -> TestResult {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let waiting: bool =
            sqlx::query_scalar(sql!("SELECT cardinality(pg_blocking_pids($1)) > 0"))
                .bind(pid)
                .fetch_one(pool)
                .await?;
        if waiting {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(format!("backend {pid} never waited on a lock").into());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test(flavor = "current_thread")]
async fn repeated_failures_dead_letter_trigger() -> TestResult {
    let db = pg_test_db().await?;
    let node_id = NodeId::new();
    insert_node(
        &db.pool,
        node_id,
        SpaceNodeRole::Worker.as_str(),
        "space",
        Some("127.0.0.1:9800"),
    )
    .await?;
    enqueue_triggers(&db.pool, [node_id], ReconcileReason::ManualNodeReconcile).await?;

    for attempt in 0..TRIGGER_MAX_ATTEMPTS {
        sqlx::query(sql!(
            "UPDATE node_reconcile_triggers
             SET next_attempt_at = NOW()
             WHERE node_id = $1"
        ))
        .bind(node_id)
        .execute(&db.pool)
        .await?;
        let claim = claim_triggers(&db.pool, 10).await?;
        assert_eq!(claim.triggers.len(), 1, "attempt {attempt}");
        complete_claim(
            &Db::from(db.pool.clone()),
            &claim.claim_token,
            &[],
            &[(node_id, format!("failure-{attempt}"))],
        )
        .await?;
    }

    let dead_lettered: bool = sqlx::query_scalar(sql!(
        "SELECT dead_at IS NOT NULL FROM node_reconcile_triggers WHERE node_id = $1"
    ))
    .bind(node_id)
    .fetch_one(&db.pool)
    .await?;
    assert!(dead_lettered);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn permanent_failure_dead_letters_immediately() -> TestResult {
    let db = pg_test_db().await?;
    let node_id = NodeId::new();
    insert_node(
        &db.pool,
        node_id,
        SpaceNodeRole::Worker.as_str(),
        "space",
        Some("127.0.0.1:9800"),
    )
    .await?;
    enqueue_triggers(&db.pool, [node_id], ReconcileReason::ManualNodeReconcile).await?;
    let claim = claim_triggers(&db.pool, 10).await?;
    dead_letter_claim(
        &Db::from(db.pool.clone()),
        &claim.claim_token,
        &[(node_id, "invalid endpoint".to_string())],
    )
    .await?;

    let (dead_lettered, attempts): (bool, i32) = sqlx::query_as(sql!(
        "SELECT dead_at IS NOT NULL, attempts
         FROM node_reconcile_triggers
         WHERE node_id = $1"
    ))
    .bind(node_id)
    .fetch_one(&db.pool)
    .await?;
    assert!(dead_lettered);
    assert_eq!(attempts, TRIGGER_MAX_ATTEMPTS);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn failed_trigger_can_recover_on_next_claim() -> TestResult {
    let db = pg_test_db().await?;
    let node_id = NodeId::new();
    insert_node(
        &db.pool,
        node_id,
        SpaceNodeRole::Worker.as_str(),
        "space",
        Some("127.0.0.1:9800"),
    )
    .await?;
    enqueue_triggers(&db.pool, [node_id], ReconcileReason::ManualNodeReconcile).await?;
    let claim = claim_triggers(&db.pool, 10).await?;
    complete_claim(
        &Db::from(db.pool.clone()),
        &claim.claim_token,
        &[],
        &[(node_id, "temporary failure".to_string())],
    )
    .await?;
    sqlx::query(sql!(
        "UPDATE node_reconcile_triggers SET next_attempt_at = NOW() WHERE node_id = $1"
    ))
    .bind(node_id)
    .execute(&db.pool)
    .await?;

    let retry_claim = claim_triggers(&db.pool, 10).await?;
    assert_eq!(retry_claim.triggers.len(), 1);
    complete_claim(
        &Db::from(db.pool.clone()),
        &retry_claim.claim_token,
        &[node_id],
        &[],
    )
    .await?;

    let count: i64 = sqlx::query_scalar(sql!(
        "SELECT COUNT(*)::BIGINT FROM node_reconcile_triggers WHERE node_id = $1"
    ))
    .bind(node_id)
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(count, 0);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn stale_claim_can_be_taken_over() -> TestResult {
    let db = pg_test_db().await?;
    let node_id = NodeId::new();
    insert_node(
        &db.pool,
        node_id,
        SpaceNodeRole::Worker.as_str(),
        "space",
        Some("127.0.0.1:9800"),
    )
    .await?;
    enqueue_triggers(&db.pool, [node_id], ReconcileReason::ManualNodeReconcile).await?;
    let first_claim = claim_triggers(&db.pool, 10).await?;
    assert_eq!(first_claim.triggers.len(), 1);
    sqlx::query(sql!(
        "UPDATE node_reconcile_triggers
         SET claimed_at = NOW() - INTERVAL '120 seconds'
         WHERE node_id = $1"
    ))
    .bind(node_id)
    .execute(&db.pool)
    .await?;

    let second_claim = claim_triggers(&db.pool, 10).await?;
    assert_eq!(second_claim.triggers.len(), 1);
    assert_ne!(first_claim.claim_token, second_claim.claim_token);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn sweep_dead_triggers_removes_old_dead_letters() -> TestResult {
    let db = pg_test_db().await?;
    let old_node_id = NodeId::new();
    let fresh_node_id = NodeId::new();
    insert_node(
        &db.pool,
        old_node_id,
        SpaceNodeRole::Worker.as_str(),
        "space",
        Some("127.0.0.1:9800"),
    )
    .await?;
    insert_node(
        &db.pool,
        fresh_node_id,
        SpaceNodeRole::Worker.as_str(),
        "space",
        Some("127.0.0.1:9801"),
    )
    .await?;
    enqueue_triggers(
        &db.pool,
        [old_node_id, fresh_node_id],
        ReconcileReason::ManualNodeReconcile,
    )
    .await?;
    sqlx::query(sql!(
        "UPDATE node_reconcile_triggers
         SET dead_at = CASE
             WHEN node_id = $1 THEN NOW() - INTERVAL '2 hours'
             ELSE NOW()
         END"
    ))
    .bind(old_node_id)
    .execute(&db.pool)
    .await?;

    let deleted = sweep_dead_triggers(&db.pool, 3600, 10).await?;
    assert_eq!(deleted, 1);
    let remaining: Vec<NodeId> =
        sqlx::query_scalar(sql!("SELECT node_id FROM node_reconcile_triggers"))
            .fetch_all(&db.pool)
            .await?;
    assert_eq!(remaining, vec![fresh_node_id]);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn fetch_targets_requires_live_direct_row_for_space_nodes() -> TestResult {
    let db = pg_test_db().await?;
    let direct_node_id = NodeId::new();
    let missing_direct_node_id = NodeId::new();
    let cluster_node_id = NodeId::new();
    insert_node(
        &db.pool,
        direct_node_id,
        SpaceNodeRole::Worker.as_str(),
        "space",
        Some("127.0.0.1:9800"),
    )
    .await?;
    insert_node(
        &db.pool,
        missing_direct_node_id,
        SpaceNodeRole::Worker.as_str(),
        "space",
        None,
    )
    .await?;
    insert_node(
        &db.pool,
        cluster_node_id,
        SpaceNodeRole::Cluster.as_str(),
        "space",
        Some("127.0.0.1:9801"),
    )
    .await?;

    // A populated live node inventory never lists Space nodes, so it must not
    // dead-letter the live Direct worker either.
    let live_node_names = HashSet::from(["worker-a".to_string()]);
    for live_node_names in [None, Some(&live_node_names)] {
        let targets = fetch_trigger_targets(
            &db.pool,
            &[direct_node_id, missing_direct_node_id, cluster_node_id],
            live_node_names,
        )
        .await?;
        assert_eq!(targets.triggerable.len(), 1, "{live_node_names:?}");
        assert_eq!(targets.triggerable[0].id, direct_node_id);
        assert!(
            targets.permanently_unavailable.is_empty(),
            "{live_node_names:?}"
        );
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn fetch_targets_treats_empty_live_snapshot_as_unknown_membership() -> TestResult {
    let db = pg_test_db().await?;
    let node_id = NodeId::new();
    insert_node(
        &db.pool,
        node_id,
        SpaceNodeRole::Worker.as_str(),
        "k8s",
        None,
    )
    .await?;
    sqlx::query(sql!(
        "INSERT INTO node_k8s (node_id, k8s_node_name) VALUES ($1, 'worker-a')"
    ))
    .bind(node_id)
    .execute(&db.pool)
    .await?;

    let targets = fetch_trigger_targets(&db.pool, &[node_id], Some(&HashSet::new())).await?;

    assert_eq!(
        targets
            .triggerable
            .iter()
            .map(|target| target.id)
            .collect::<Vec<_>>(),
        vec![node_id]
    );
    assert!(targets.permanently_unavailable.is_empty());
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn queued_triggers_reports_each_node_until_its_trigger_drains() -> TestResult {
    let db = pg_test_db().await?;
    let queued_node = NodeId::new();
    let idle_node = NodeId::new();
    for node_id in [queued_node, idle_node] {
        insert_node(
            &db.pool,
            node_id,
            SpaceNodeRole::Worker.as_str(),
            "space",
            None,
        )
        .await?;
    }
    let nodes = [queued_node, idle_node];
    assert!(queued_triggers(&db.pool, &nodes).await?.is_empty());

    enqueue_triggers(&db.pool, [queued_node], ReconcileReason::NodeRegistered).await?;
    enqueue_triggers(
        &db.pool,
        [queued_node],
        ReconcileReason::ManualNodeReconcile,
    )
    .await?;
    let [queued] = queued_triggers(&db.pool, &nodes).await?.try_into().unwrap();
    assert_eq!(queued.node_id, queued_node);
    assert_eq!(
        queued.reasons,
        vec!["manual_node_reconcile", "node_registered"]
    );
    assert_eq!(
        (
            queued.attempts,
            queued.claimed_at,
            queued.dead_at,
            queued.last_error
        ),
        (0, None, None, None)
    );

    let claim = claim_triggers(&db.pool, 10).await?;
    let [claimed] = queued_triggers(&db.pool, &nodes).await?.try_into().unwrap();
    assert!(claimed.claimed_at.is_some());

    complete_claim(
        &Db::from(db.pool.clone()),
        &claim.claim_token,
        &[],
        &[(queued_node, "node unreachable".to_string())],
    )
    .await?;
    let [failed] = queued_triggers(&db.pool, &nodes).await?.try_into().unwrap();
    assert_eq!(failed.attempts, 1);
    assert_eq!(failed.claimed_at, None);
    assert_eq!(failed.last_error.as_deref(), Some("node unreachable"));
    assert!(failed.next_attempt_at > failed.requested_at);

    sqlx::query(sql!(
        "UPDATE node_reconcile_triggers SET next_attempt_at = NOW() WHERE node_id = $1"
    ))
    .bind(queued_node)
    .execute(&db.pool)
    .await?;
    let claim = claim_triggers(&db.pool, 10).await?;
    complete_claim(
        &Db::from(db.pool.clone()),
        &claim.claim_token,
        &[queued_node],
        &[],
    )
    .await?;
    assert!(queued_triggers(&db.pool, &nodes).await?.is_empty());

    // Dead-lettered at once, as for a node whose Kubernetes Node is gone.
    enqueue_triggers(&db.pool, [queued_node], ReconcileReason::NodeUpdated).await?;
    let claim = claim_triggers(&db.pool, 10).await?;
    dead_letter_claim(
        &Db::from(db.pool.clone()),
        &claim.claim_token,
        &[(queued_node, "node is gone".to_string())],
    )
    .await?;
    let [dead] = queued_triggers(&db.pool, &nodes).await?.try_into().unwrap();
    assert_eq!(
        (
            dead.attempts,
            dead.claimed_at,
            dead.dead_at.is_some(),
            dead.dead_reason.as_deref(),
            dead.last_error.as_deref(),
        ),
        (
            TRIGGER_MAX_ATTEMPTS,
            None,
            true,
            Some("node is gone"),
            Some("node is gone")
        )
    );
    assert_eq!(queued.dead_reason, None);
    Ok(())
}

/// A row written before the `reasons` array reads its reasons from the
/// comma-joined text the way a claim does: each known reason once, dropping
/// the fragment truncation leaves at the end.
#[tokio::test(flavor = "current_thread")]
async fn queued_triggers_reads_a_legacy_row_as_a_claim_does() -> TestResult {
    let db = pg_test_db().await?;
    let node_id = NodeId::new();
    insert_node(
        &db.pool,
        node_id,
        SpaceNodeRole::Worker.as_str(),
        "space",
        None,
    )
    .await?;
    sqlx::query(sql!(
        "INSERT INTO node_reconcile_triggers (node_id, reason)
         VALUES ($1, 'node_updated,manual_node_reconcile, node_updated,manual_node_rec')"
    ))
    .bind(node_id)
    .execute(&db.pool)
    .await?;

    let [queued] = queued_triggers(&db.pool, &[node_id])
        .await?
        .try_into()
        .unwrap();
    assert_eq!(
        queued.reasons,
        vec!["node_updated", "manual_node_reconcile"]
    );
    let [claimed] = claim_triggers(&db.pool, 10)
        .await?
        .triggers
        .try_into()
        .unwrap();
    assert_eq!(
        claimed.reasons,
        vec![
            ReconcileReason::NodeUpdated,
            ReconcileReason::ManualNodeReconcile
        ]
    );
    Ok(())
}

/// A reason a newer build added to the enum neither fails the claim nor
/// strands the row: the claim returns every picked row with the reasons this
/// build knows, and completing or failing the claim settles the row as usual.
#[tokio::test(flavor = "current_thread")]
async fn a_claim_skips_reasons_this_build_does_not_know() -> TestResult {
    let db = pg_test_db().await?;
    // Committed on its own: Postgres refuses a value added in the same
    // transaction that uses it.
    sqlx::query(sql!(
        "ALTER TYPE state_reconciliation_reason ADD VALUE 'reason_from_a_newer_build'"
    ))
    .execute(&db.pool)
    .await?;
    let mixed = NodeId::new();
    let unknown_only = NodeId::new();
    let firewall_rules_beside_unknown = NodeId::new();
    let known = NodeId::new();
    for node_id in [mixed, unknown_only, firewall_rules_beside_unknown, known] {
        insert_node(
            &db.pool,
            node_id,
            SpaceNodeRole::Worker.as_str(),
            "k8s",
            None,
        )
        .await?;
    }
    // The mixed row's diagnostic text names only the unknown reason, so its
    // known reason can come only from the array, not from the fallback that
    // parses the text when the array yields nothing. It repeats that reason,
    // which the claim reports once.
    for (node_id, diagnostic, reasons) in [
        (
            mixed,
            "reason_from_a_newer_build",
            "{reason_from_a_newer_build,node_updated,node_updated}",
        ),
        (
            unknown_only,
            "reason_from_a_newer_build",
            "{reason_from_a_newer_build}",
        ),
        (
            firewall_rules_beside_unknown,
            "reason_from_a_newer_build",
            "{reason_from_a_newer_build,firewall_rules_changed}",
        ),
    ] {
        sqlx::query(sql!(
            "INSERT INTO node_reconcile_triggers (node_id, reason, reasons)
             VALUES ($1, $2, $3::state_reconciliation_reason[])"
        ))
        .bind(node_id)
        .bind(diagnostic)
        .bind(reasons)
        .execute(&db.pool)
        .await?;
    }
    enqueue_triggers(&db.pool, [known], ReconcileReason::NodeRegistered).await?;

    let claim = claim_triggers(&db.pool, 10).await?;
    let claimed = claim
        .triggers
        .iter()
        .map(|trigger| {
            (
                trigger.node_id,
                (trigger.reasons.clone(), trigger.diagnostic_reason.as_str()),
            )
        })
        .collect::<BTreeMap<_, _>>();
    let expected = BTreeMap::from([
        (
            mixed,
            (
                vec![ReconcileReason::NodeUpdated],
                "reason_from_a_newer_build",
            ),
        ),
        // Nothing known is left, so the trigger fires on its diagnostic text.
        (unknown_only, (vec![], "reason_from_a_newer_build")),
        (
            firewall_rules_beside_unknown,
            (
                vec![ReconcileReason::FirewallRulesChanged],
                "reason_from_a_newer_build",
            ),
        ),
        (
            known,
            (vec![ReconcileReason::NodeRegistered], "node_registered"),
        ),
    ]);
    assert_eq!(claimed, expected);

    // A failure is recorded against the row, so it backs off and
    // dead-letters like any other instead of being claimed again unchanged.
    complete_claim(
        &Db::from(db.pool.clone()),
        &claim.claim_token,
        &[mixed, firewall_rules_beside_unknown, known],
        &[(unknown_only, "node unreachable".to_string())],
    )
    .await?;
    let [failed] = queued_triggers(
        &db.pool,
        &[mixed, unknown_only, firewall_rules_beside_unknown, known],
    )
    .await?
    .try_into()
    .unwrap();
    assert_eq!(failed.node_id, unknown_only);
    assert_eq!(failed.attempts, 1);
    assert_eq!(failed.claimed_at, None);
    assert_eq!(failed.last_error.as_deref(), Some("node unreachable"));
    Ok(())
}

/// The firewall rules reason binds through the real enqueue cast and claims
/// back typed. Newer than `NodeUpdated`, it comes first, against
/// [`ReconcileReason::ALL`]'s order, and stays first when `NodeUpdated` is
/// enqueued again behind it: a reason already stored anywhere in the array is
/// stored once, not only deduplicated by the claim. A node that received only
/// it claims only it.
#[tokio::test(flavor = "current_thread")]
async fn the_firewall_rules_reason_enqueues_and_claims() -> TestResult {
    use ReconcileReason::{FirewallRulesChanged as Firewall, NodeUpdated as Updated};

    let db = pg_test_db().await?;
    let mixed = NodeId::new();
    let firewall_only = NodeId::new();
    for node_id in [mixed, firewall_only] {
        insert_node(
            &db.pool,
            node_id,
            SpaceNodeRole::Worker.as_str(),
            "space",
            None,
        )
        .await?;
    }
    enqueue_triggers(&db.pool, [mixed], Updated).await?;
    enqueue_triggers(&db.pool, [mixed, firewall_only], Firewall).await?;
    enqueue_triggers(&db.pool, [mixed], Updated).await?;

    let stored = test_support::all_node_triggers(&db.pool)
        .await?
        .into_iter()
        .find(|trigger| trigger.node_id == mixed)
        .map(|trigger| trigger.reasons);
    assert_eq!(
        stored,
        Some(vec![
            "firewall_rules_changed".to_owned(),
            "node_updated".to_owned()
        ])
    );

    let claimed = claim_triggers(&db.pool, 10)
        .await?
        .triggers
        .into_iter()
        .map(|trigger| {
            (
                trigger.node_id,
                (trigger.reasons, trigger.diagnostic_reason),
            )
        })
        .collect::<BTreeMap<_, _>>();
    assert_eq!(
        claimed,
        BTreeMap::from([
            (
                mixed,
                (
                    vec![Firewall, Updated],
                    "node_updated,firewall_rules_changed,node_updated".to_owned(),
                ),
            ),
            (
                firewall_only,
                (vec![Firewall], "firewall_rules_changed".to_owned()),
            ),
        ])
    );
    Ok(())
}

/// Every [`ReconcileReason`] has a `state_reconciliation_reason` label, spelled
/// the same whichever way the reason crosses: the sqlx encoding the enqueue
/// binds, the decoding, and the text a claim parses. A Rust
/// reason without a label would fail its enqueue with 22P02. A label without a
/// Rust reason is not checked: a new label ships in a migration of its own
/// before the build that adds its reason, and a claim skips it until then.
/// An array of every reason binds as `state_reconciliation_reason[]` and
/// decodes back; that is the type postgres-pool's per-connection warm-up
/// decodes.
#[tokio::test(flavor = "current_thread")]
async fn every_rust_reason_has_a_postgres_label() -> TestResult {
    let db = pg_test_db().await?;
    let labels: Vec<String> = sqlx::query_scalar(sql!(
        "SELECT UNNEST(enum_range(NULL::state_reconciliation_reason))::TEXT"
    ))
    .fetch_all(&db.pool)
    .await?;
    let labels = labels.iter().map(String::as_str).collect::<BTreeSet<_>>();
    let spellings = ReconcileReason::ALL
        .iter()
        .map(|reason| reason.as_str())
        .collect::<BTreeSet<_>>();
    assert!(
        spellings.is_subset(&labels),
        "reasons without a label: {:?}",
        spellings.difference(&labels).collect::<Vec<_>>()
    );
    for &reason in ReconcileReason::ALL {
        assert_eq!(ReconcileReason::parse(reason.as_str()), Some(reason));
        let encoded: String =
            sqlx::query_scalar(sql!("SELECT ($1::state_reconciliation_reason)::TEXT"))
                .bind(reason)
                .fetch_one(&db.pool)
                .await?;
        assert_eq!(encoded, reason.as_str());
        let decoded: ReconcileReason =
            sqlx::query_scalar(sql!("SELECT $1::TEXT::state_reconciliation_reason"))
                .bind(reason.as_str())
                .fetch_one(&db.pool)
                .await?;
        assert_eq!(decoded, reason);
    }

    let reasons = ReconcileReason::ALL.to_vec();
    let (decoded, labels, pg_type): (Vec<ReconcileReason>, Vec<String>, String) =
        sqlx::query_as(sql!("SELECT $1, $1::TEXT[], pg_typeof($1)::TEXT"))
            .bind(&reasons)
            .fetch_one(&db.pool)
            .await?;
    assert_eq!(decoded, reasons);
    assert_eq!(
        labels,
        reasons
            .iter()
            .map(|reason| reason.as_str())
            .collect::<Vec<_>>()
    );
    assert_eq!(pg_type, "state_reconciliation_reason[]");
    Ok(())
}

/// [`wakeup_held_tx`] in a transaction of its own.
async fn held(pool: &PgPool, node_id: NodeId) -> TestResult<bool> {
    let mut tx = pool.begin().await?;
    let held = wakeup_held_tx(&mut *tx, node_id).await?;
    tx.commit().await?;
    Ok(held)
}

/// Catches a held check that misses a dead or backing-off trigger, claimed or
/// not, which would let a fresh wakeup revive it or reset its backoff; and one
/// that holds a queued or merely claimed trigger, or fails on a node with
/// none, which would stop a wakeup that's due.
#[tokio::test(flavor = "current_thread")]
async fn a_wakeup_is_held_while_its_trigger_backs_off_or_is_dead() -> TestResult {
    let db = pg_test_db().await?;
    let pool = Db::from(db.pool.clone());
    let node_id = NodeId::new();
    insert_node(
        &db.pool,
        node_id,
        SpaceNodeRole::Worker.as_str(),
        "space",
        Some("127.0.0.1:9800"),
    )
    .await?;
    assert!(!held(&db.pool, node_id).await?, "no trigger");
    enqueue_triggers(&db.pool, [node_id], ReconcileReason::ManualNodeReconcile).await?;
    assert!(!held(&db.pool, node_id).await?, "queued");
    let claim = claim_triggers(&db.pool, 10).await?;
    assert!(!held(&db.pool, node_id).await?, "claimed");
    complete_claim(
        &pool,
        &claim.claim_token,
        &[],
        &[(node_id, "failed".into())],
    )
    .await?;
    assert!(held(&db.pool, node_id).await?, "backing off");

    sqlx::query(sql!(
        "UPDATE node_reconcile_triggers SET next_attempt_at = NOW() WHERE node_id = $1"
    ))
    .bind(node_id)
    .execute(&db.pool)
    .await?;
    let retry = claim_triggers(&db.pool, 10).await?;
    assert_eq!(retry.triggers.len(), 1);
    assert!(held(&db.pool, node_id).await?, "claimed after a failure");
    dead_letter_claim(&pool, &retry.claim_token, &[(node_id, "dead".into())]).await?;
    assert!(held(&db.pool, node_id).await?, "dead");
    Ok(())
}

/// Catches an enqueue that revives a dead trigger, or resets a claimed one's
/// backoff or bumps its generation, which voids that claim's failure; and one
/// that counts a held node as queued, or a queued one as held.
#[tokio::test(flavor = "current_thread")]
async fn an_enqueue_unless_held_leaves_held_triggers_as_they_are() -> TestResult {
    let db = pg_test_db().await?;
    let pool = Db::from(db.pool.clone());
    let (unheld, dead, backing_off) = (NodeId::new(), NodeId::new(), NodeId::new());
    for node_id in [unheld, dead, backing_off] {
        insert_node(
            &db.pool,
            node_id,
            SpaceNodeRole::Worker.as_str(),
            "space",
            None,
        )
        .await?;
    }
    enqueue_triggers(&db.pool, [dead], ReconcileReason::ManualNodeReconcile).await?;
    let claim = claim_triggers(&db.pool, 10).await?;
    dead_letter_claim(&pool, &claim.claim_token, &[(dead, "dead".into())]).await?;
    enqueue_triggers(
        &db.pool,
        [backing_off],
        ReconcileReason::ManualNodeReconcile,
    )
    .await?;
    let claim = claim_triggers(&db.pool, 10).await?;
    complete_claim(
        &pool,
        &claim.claim_token,
        &[],
        &[(backing_off, "failed".into())],
    )
    .await?;
    sqlx::query(sql!(
        "UPDATE node_reconcile_triggers SET next_attempt_at = NOW() WHERE node_id = $1"
    ))
    .bind(backing_off)
    .execute(&db.pool)
    .await?;
    assert_eq!(claim_triggers(&db.pool, 10).await?.triggers.len(), 1);
    let rows = || {
        sqlx::query_scalar::<_, String>(sql!(
            "SELECT to_jsonb(t)::TEXT FROM node_reconcile_triggers t
             WHERE node_id = ANY($1) ORDER BY node_id"
        ))
        .bind([dead, backing_off])
        .fetch_all(&db.pool)
    };
    let held_rows = rows().await?;

    let mut tx = db.pool.begin().await?;
    let enqueued = enqueue_unless_held_tx(
        &mut *tx,
        [unheld, dead, backing_off],
        ReconcileReason::FirewallRulesChanged,
    )
    .await?;
    tx.commit().await?;
    assert_eq!(enqueued, Enqueued { queued: 1, held: 2 });
    assert_eq!(rows().await?, held_rows);
    Ok(())
}

/// Catches a held check that doesn't lock its row until its transaction ends,
/// or locks it shared: an enqueue could then reset the trigger between the
/// check and the wakeup that follows it, or two checks deadlock upgrading for
/// their wakeups.
#[tokio::test(flavor = "current_thread")]
async fn a_held_check_locks_its_trigger_until_commit() -> TestResult {
    // The holder, the probe, and the lock check.
    let db = pg_test_db_with_max_connections(3).await?;
    let node_id = NodeId::new();
    insert_node(
        &db.pool,
        node_id,
        SpaceNodeRole::Worker.as_str(),
        "space",
        Some("127.0.0.1:9800"),
    )
    .await?;
    enqueue_triggers(&db.pool, [node_id], ReconcileReason::ManualNodeReconcile).await?;
    let mut holder = db.pool.begin().await?;
    assert!(!wakeup_held_tx(&mut *holder, node_id).await?);

    let mut conn = db.pool.acquire().await?;
    let pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&mut *conn)
        .await?;
    let probe = tokio::spawn(async move {
        let mut tx = sqlx::Connection::begin(&mut *conn).await?;
        let held = wakeup_held_tx(&mut *tx, node_id).await?;
        tx.commit().await?;
        TestResult::Ok(held)
    });
    wait_until_waiting(&db.pool, pid).await?;
    holder.commit().await?;
    assert!(!tokio::time::timeout(Duration::from_secs(10), probe).await???);
    Ok(())
}
