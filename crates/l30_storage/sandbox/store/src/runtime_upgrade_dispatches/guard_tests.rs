//! Regression, concurrency, and EXPLAIN-plan proofs for the unsettled
//! `sandbox_runtime_upgrade_dispatches` existence guard.

use std::time::Duration;

use pplx_space_accounts::{NodeId, OrgId};
use pplx_space_db_test_fixtures::{
    SEED_ORG_ID, SEED_USER_ID, try_pg_test_db, try_pg_test_db_with_max_connections,
};
use pplx_space_durations::PositiveDuration;
use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_node_model::SubstrateKind;
use pplx_space_node_test_fixtures::insert_ready_worker_node;
use pplx_space_sandbox_model::{
    ExecutionGeneration, SandboxId, SandboxLifecycle as Life, SandboxTransitionReceiptKind,
    SandboxTransitionTargetState as TargetLc,
};
use pplx_space_snapshot_model::SnapshotId;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use serde_json::{Value, json};
use sqlx::{Connection as _, PgPool, Postgres, Transaction};
use tokio::sync::oneshot;
use uuid::Uuid;

use super::{
    NewRuntimeUpgradeDispatch as NewDispatch, RuntimeUpgradeAttemptId as AttemptId,
    RuntimeUpgradeDispatchTargetState as TargetState, SettlementFence::KeepEpochIfSandboxUnchanged,
    record_attempt_id, record_dispatch, settle,
};
use crate::k8s_executions::quarantine_rollback as qr;
use crate::{
    direct, ingest, published_quarantine_candidates as pqc, quarantine as q,
    restore_dispatch_fence as rdf, restore_lease as rl, sweeper as sw,
};

const MODES: [&str; 2] = ["force_custom_plan", "force_generic_plan"];

fn env(ch: char) -> EnvironmentReference {
    format!("sha256:{}", ch.to_string().repeat(64))
        .parse()
        .unwrap()
}

async fn insert_sbx(
    pool: &PgPool,
    id: SandboxId,
    sub: SubstrateKind,
    lc: &str,
    pl: &str,
    node: Option<NodeId>,
) -> TestResult {
    sqlx::query(sql!(
        "INSERT INTO sandboxes (
             id, user_id, org_id, managed_by, lifecycle, placement, active_node_id,
             placement_changed_at, lifecycle_changed_at, network_policy_generation
         ) VALUES (
             $1, $2, $3, $4, $5, $6, $7,
             NOW() - INTERVAL '2 hours', NOW() - INTERVAL '2 hours', 1
         )"
    ))
    .bind(id)
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .bind(sub)
    .bind(lc)
    .bind(pl)
    .bind(node)
    .execute(pool)
    .await?;
    Ok(())
}

async fn seed_k8s(pool: &PgPool, lc: &str, node: Option<NodeId>) -> TestResult<SandboxId> {
    let id = SandboxId::new();
    let pl = if node.is_some() {
        "on_node"
    } else {
        "unplaced"
    };
    insert_sbx(pool, id, SubstrateKind::Kubernetes, lc, pl, node).await?;
    Ok(id)
}

async fn set_lease(pool: &PgPool, id: SandboxId, tok: Uuid, off: &str) -> TestResult {
    let s = format!(
        "UPDATE sandboxes SET restore_lease_token=$2, restore_lease_expires_at=NOW() {off} WHERE id=$1"
    );
    sqlx::query(sqlx::AssertSqlSafe(s))
        .bind(id)
        .bind(tok)
        .execute(pool)
        .await?;
    Ok(())
}

async fn set_fence(pool: &PgPool, id: SandboxId, tok: Uuid, off: &str) -> TestResult {
    let s = format!(
        "UPDATE sandbox_k8s_executions
            SET restore_dispatch_fence_token=$2, restore_dispatch_fence_expires_at=NOW() {off}
          WHERE sandbox_id=$1 AND active"
    );
    sqlx::query(sqlx::AssertSqlSafe(s))
        .bind(id)
        .bind(tok)
        .execute(pool)
        .await?;
    Ok(())
}

async fn add_snap(pool: &PgPool, sbx: SandboxId) -> TestResult {
    sqlx::query(sql!(
        "WITH ins AS (
             INSERT INTO snapshots (
                 id, sandbox_id, type, state, timestamp, local_artifact_id,
                 artifact_kind, artifact_origin, generation, org_id
             ) VALUES (
                 $1, $2, 'full', 'ready', NOW() - INTERVAL '3 hours', $3,
                 'full', 'suspend', 1, $4
             ) RETURNING id, org_id
         )
         INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string, org_id)
         SELECT id, 's3://test-bucket/snap/' || id::text, org_id FROM ins"
    ))
    .bind(SnapshotId::new())
    .bind(sbx)
    .bind(Uuid::now_v7())
    .bind(SEED_ORG_ID)
    .execute(pool)
    .await?;
    Ok(())
}

async fn add_exec(
    pool: &PgPool,
    sbx: SandboxId,
    state: &str,
    ip: Option<&str>,
    att: Option<Uuid>,
    route: Option<Uuid>,
) -> TestResult {
    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions (
             sandbox_id, generation, active, pod_name, pod_namespace, pod_uid, pod_ip, state,
             activation_attempt_id, activation_attempt_expires_at,
             activation_attempt_target_state, route_activation_id, created_at, updated_at
         ) VALUES (
             $1, 1, TRUE, $2, 'space-sandboxes', $3, $4::inet, $5, $6,
             CASE WHEN $6 IS NULL THEN NULL ELSE NOW() + INTERVAL '5 minutes' END,
             CASE WHEN $6 IS NULL THEN NULL ELSE 'started' END,
             $7, NOW() - INTERVAL '1 hour', NOW() - INTERVAL '1 hour'
         )"
    ))
    .bind(sbx)
    .bind(format!("sbx-{sbx}-g1"))
    .bind(format!("uid-{sbx}-g1"))
    .bind(ip)
    .bind(state)
    .bind(att)
    .bind(route)
    .execute(pool)
    .await?;
    Ok(())
}

async fn add_dispatch(
    pool: &PgPool,
    sbx: SandboxId,
    node: NodeId,
    tag: &str,
) -> TestResult<(Uuid, AttemptId)> {
    let op = Uuid::now_v7();
    let pre = AttemptId::pre_create(Uuid::now_v7());
    let uid = AttemptId::new(tag)?;
    let d = NewDispatch::pod(
        (sbx, op, pre.clone()),
        (node, Some(ExecutionGeneration::new(1)?)),
        (TargetState::Started, env('a'), Some(SnapshotId::new())),
        0,
    );
    let mut tx = pool.begin().await?;
    assert!(record_dispatch(&mut *tx, &d).await?.is_some());
    assert!(record_attempt_id(&mut *tx, sbx, op, &pre, &uid).await?);
    tx.commit().await?;
    Ok((op, uid))
}

async fn settle_one(pool: &PgPool, sbx: SandboxId, op: Uuid, uid: &AttemptId) -> TestResult {
    let row = crate::get(pool, sbx).await?.unwrap();
    let mut tx = pool.begin().await?;
    let fence = KeepEpochIfSandboxUnchanged {
        attempt_id: uid,
        lifecycle: row.lifecycle.parse()?,
        sandbox_updated_at: row.updated_at,
    };
    assert_eq!(settle(&mut *tx, sbx, op, fence).await?, Some(0));
    tx.commit().await?;
    Ok(())
}

async fn p1(pool: &PgPool, sbx: SandboxId) -> TestResult<bool> {
    let r = rl::claim_user_restore_checked(pool, sbx, 60, Uuid::now_v7(), 60, None).await?;
    Ok(r.is_some())
}

async fn p2(pool: &PgPool, sbx: SandboxId) -> TestResult<bool> {
    let r = rl::claim_markerless_restoring_lease(pool, sbx, 60, Uuid::now_v7(), 60).await?;
    Ok(r.is_some())
}

fn rb_row(sbx: SandboxId, att: Uuid) -> Value {
    json!({
        "sandbox_id": sbx.as_uuid(), "published_lifecycle": "suspended",
        "transition_receipt_id": Uuid::now_v7(), "transition_receipt_kind": "activation_rollback",
        "transition_receipt_target_state": "suspended",
        "transition_receipt_execution_generation": 1, "transition_receipt_reason_code": "restore_failed",
        "transition_receipt_recovery_policy": "rollback_to_target",
        "transition_receipt_activation_attempt_id": att, "failure_reason": "test rollback",
        "current_local_artifact_id": null, "current_local_artifact_kind": null,
        "current_local_artifact_origin": null, "execution_generation": 1,
        "pod_uid": format!("uid-{sbx}-g1")
    })
}

fn comp_row(sbx: SandboxId, att: Uuid) -> Value {
    json!({
        "sandbox_id": sbx.as_uuid(), "published_lifecycle": "started",
        "transition_receipt_kind": "activation_completed",
        "transition_receipt_execution_generation": 1,
        "transition_receipt_activation_attempt_id": att,
        "transition_receipt_target_state": "started"
    })
}

#[tokio::test]
async fn restore_claims_and_takeovers_skip_unsettled_and_preserve_absent_and_settled() -> TestResult
{
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = NodeId::new();
    insert_ready_worker_node(pool, node).await?;

    // 1. P1 on suspended: absent -> ok; unsettled -> blocked; settled -> ok.
    let sbx = seed_k8s(pool, "suspended", None).await?;
    assert!(p1(pool, sbx).await?);

    let sbx = seed_k8s(pool, "suspended", None).await?;
    let (op, uid) = add_dispatch(pool, sbx, node, "p1-uid").await?;
    assert!(!p1(pool, sbx).await?);
    settle_one(pool, sbx, op, &uid).await?;
    assert!(p1(pool, sbx).await?);

    // 2. P1 + P2 on expired-lease restoring row.
    let sbx = seed_k8s(pool, "restoring", None).await?;
    set_lease(pool, sbx, Uuid::now_v7(), "- INTERVAL '5 minutes'").await?;
    let (op, uid) = add_dispatch(pool, sbx, node, "p2-uid").await?;
    assert!(!p1(pool, sbx).await? && !p2(pool, sbx).await?);
    settle_one(pool, sbx, op, &uid).await?;
    assert!(p2(pool, sbx).await?);

    // 3. Evacuation restore claim + Direct restore claim.
    let sbx = seed_k8s(pool, "suspended", None).await?;
    let eq = sql!("UPDATE sandboxes SET evacuation_restore_target='started' WHERE id=$1");
    sqlx::query(eq).bind(sbx).execute(pool).await?;
    let (op, uid) = add_dispatch(pool, sbx, node, "evac-uid").await?;
    let r = rl::claim_evacuation_restore_checked(pool, sbx, 60, 60, Some(Life::Started)).await?;
    assert!(r.is_none());
    settle_one(pool, sbx, op, &uid).await?;
    let r = rl::claim_evacuation_restore_checked(pool, sbx, 60, 60, Some(Life::Started)).await?;
    assert!(r.is_some());

    let sbx = SandboxId::new();
    insert_sbx(
        pool,
        sbx,
        SubstrateKind::Space,
        "suspended",
        "unplaced",
        None,
    )
    .await?;
    let (op, uid) = add_dispatch(pool, sbx, node, "dir-uid").await?;
    let r = direct::claim_restore_lease_checked(pool, sbx, 60, Uuid::now_v7()).await?;
    assert!(r.is_none());
    settle_one(pool, sbx, op, &uid).await?;
    let r = direct::claim_restore_lease_checked(pool, sbx, 60, Uuid::now_v7()).await?;
    assert!(r.is_some());

    // 4. restore_dispatch_fence::take_over_unsent_user_restore & take_over_reverted_user_restore.
    let sbx = seed_k8s(pool, "restoring", Some(node)).await?;
    let tok = Uuid::now_v7();
    set_lease(pool, sbx, tok, "+ INTERVAL '5 minutes'").await?;
    add_exec(pool, sbx, "creating", None, Some(Uuid::now_v7()), None).await?;
    set_fence(pool, sbx, tok, "- INTERVAL '1 minute'").await?;
    let (op, uid) = add_dispatch(pool, sbx, node, "unsent-uid").await?;
    let mut tx = pool.begin().await?;
    let r = rdf::take_over_unsent_user_restore(&mut *tx, sbx, 60, Uuid::now_v7()).await?;
    assert!(r.is_none());
    tx.commit().await?;
    settle_one(pool, sbx, op, &uid).await?;
    let mut tx = pool.begin().await?;
    let r = rdf::take_over_unsent_user_restore(&mut *tx, sbx, 60, Uuid::now_v7()).await?;
    assert!(r.is_some());
    tx.commit().await?;

    let sbx = seed_k8s(pool, "suspended", Some(node)).await?;
    add_exec(pool, sbx, "creating", None, Some(Uuid::now_v7()), None).await?;
    set_fence(pool, sbx, Uuid::now_v7(), "- INTERVAL '30 minutes'").await?;
    let (op, uid) = add_dispatch(pool, sbx, node, "rev-uid").await?;
    let mut tx = pool.begin().await?;
    let r = rdf::take_over_reverted_user_restore(&mut *tx, sbx, 60, Uuid::now_v7(), 60).await?;
    assert!(r.is_none());
    tx.commit().await?;
    settle_one(pool, sbx, op, &uid).await?;
    let mut tx = pool.begin().await?;
    let r = rdf::take_over_reverted_user_restore(&mut *tx, sbx, 60, Uuid::now_v7(), 60).await?;
    assert!(r.is_some());
    tx.commit().await?;
    Ok(())
}

#[tokio::test]
async fn sweeper_skips_unsettled_across_overdue_expiry_revert_fail_converge_and_unrestorable()
-> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = NodeId::new();
    insert_ready_worker_node(pool, node).await?;

    let age = PositiveDuration::new(Duration::from_secs(60)).unwrap();
    let dl = Some(PositiveDuration::new(Duration::from_secs(120)).unwrap());
    let k8s = SubstrateKind::Kubernetes.as_str();
    let org = OrgId::from_uuid(SEED_ORG_ID);
    let fg = sw::FailGuard::Aged;

    // Overdue (live lease + snapshot), unowned, absent sibling, routable, unrestorable, starting.
    let s_ov = seed_k8s(pool, "restoring", None).await?;
    add_snap(pool, s_ov).await?;
    set_lease(pool, s_ov, Uuid::now_v7(), "+ INTERVAL '30 minutes'").await?;
    let d_ov = add_dispatch(pool, s_ov, node, "ov-uid").await?;

    let s_un = seed_k8s(pool, "restoring", None).await?;
    add_snap(pool, s_un).await?;
    let d_un = add_dispatch(pool, s_un, node, "un-uid").await?;
    let s_sib = seed_k8s(pool, "restoring", None).await?;
    add_snap(pool, s_sib).await?;

    let s_cv = seed_k8s(pool, "restoring", Some(node)).await?;
    add_exec(pool, s_cv, "running", Some("10.0.0.9"), None, None).await?;
    let d_cv = add_dispatch(pool, s_cv, node, "cv-uid").await?;
    let s_ur = seed_k8s(pool, "restoring", None).await?;
    let d_ur = add_dispatch(pool, s_ur, node, "ur-uid").await?;
    let s_st = seed_k8s(pool, "starting", None).await?;
    let d_st = add_dispatch(pool, s_st, node, "st-uid").await?;

    let ids = |v: Vec<sw::AgedTransientRow>| v.into_iter().map(|r| r.id).collect::<Vec<_>>();
    let aged = ids(sw::list_aged_transient(pool, k8s, Life::Restoring, age, 50, dl).await?);
    assert!(aged.contains(&s_sib) && !aged.contains(&s_ov) && !aged.contains(&s_un));
    assert!(!aged.contains(&s_cv));
    let aged_s = ids(sw::list_aged_transient(pool, k8s, Life::Starting, age, 50, None).await?);
    assert!(!aged_s.contains(&s_st));

    for sbx in [s_ov, s_un] {
        let mut tx = pool.begin().await?;
        let r1 = sw::revert_to_suspended(&mut *tx, sbx, k8s, Life::Restoring, age, dl).await?;
        let r2 =
            sw::revert_to_suspended_lifecycle_only(&mut *tx, sbx, k8s, Life::Restoring, age, dl)
                .await?;
        assert!(r1.is_none() && r2.is_none());
        tx.commit().await?;
    }
    assert!(
        sw::fail_aged_candidate(pool, s_un, k8s, Life::Restoring, age, fg)
            .await?
            .is_none()
    );
    assert!(
        sw::fail_aged_candidate(pool, s_st, k8s, Life::Starting, age, fg)
            .await?
            .is_none()
    );
    let mut tx = pool.begin().await?;
    assert!(!sw::converge_restoring(&mut *tx, s_cv, k8s, Life::Started, age).await?);
    tx.commit().await?;

    let ulist: Vec<SandboxId> = sw::list_unrestorable_restoring(pool, k8s, age, 50)
        .await?
        .into_iter()
        .map(|r| r.id)
        .collect();
    assert!(!ulist.contains(&s_ur));
    assert!(!sw::restoring_unrestorable(pool, org, s_ur, age).await?);
    assert!(!sw::fail_unrestorable_restoring(pool, s_ur, k8s, age).await?);

    for (sbx, (op, uid)) in [
        (s_ov, d_ov),
        (s_un, d_un),
        (s_cv, d_cv),
        (s_ur, d_ur),
        (s_st, d_st),
    ] {
        settle_one(pool, sbx, op, &uid).await?;
    }
    let after = ids(sw::list_aged_transient(pool, k8s, Life::Restoring, age, 50, dl).await?);
    assert!(after.contains(&s_ov) && after.contains(&s_un));
    let mut tx = pool.begin().await?;
    let r1 = sw::revert_to_suspended(&mut *tx, s_ov, k8s, Life::Restoring, age, dl).await?;
    let r2 = sw::revert_to_suspended_lifecycle_only(&mut *tx, s_un, k8s, Life::Restoring, age, dl)
        .await?;
    assert!(r1.is_some() && r2.is_some());
    assert!(sw::converge_restoring(&mut *tx, s_cv, k8s, Life::Started, age).await?);
    tx.commit().await?;
    assert!(
        sw::fail_aged_candidate(pool, s_st, k8s, Life::Starting, age, fg)
            .await?
            .is_some()
    );
    assert!(sw::restoring_unrestorable(pool, org, s_ur, age).await?);
    assert!(sw::fail_unrestorable_restoring(pool, s_ur, k8s, age).await?);
    Ok(())
}

#[tokio::test]
async fn rollback_and_published_completions_skip_unsettled_while_quarantine_stays_open()
-> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = NodeId::new();
    insert_ready_worker_node(pool, node).await?;

    let s_u = seed_k8s(pool, "restoring", Some(node)).await?;
    let s_ok = seed_k8s(pool, "restoring", Some(node)).await?;
    add_snap(pool, s_u).await?;
    add_snap(pool, s_ok).await?;
    let (att_u, att_ok) = (Uuid::now_v7(), Uuid::now_v7());
    add_exec(
        pool,
        s_u,
        "running",
        Some("10.0.0.10"),
        Some(att_u),
        Some(Uuid::now_v7()),
    )
    .await?;
    add_exec(
        pool,
        s_ok,
        "running",
        Some("10.0.0.11"),
        Some(att_ok),
        Some(Uuid::now_v7()),
    )
    .await?;
    let (op_u, uid_u) = add_dispatch(pool, s_u, node, "rb-uid").await?;

    // 1. Batch rollback lock omits s_u without poisoning sibling s_ok.
    let rb = json!([rb_row(s_u, att_u), rb_row(s_ok, att_ok)]);
    let kind = SandboxTransitionReceiptKind::ActivationRollback;
    let mut tx = pool.begin().await?;
    let locked =
        qr::lock_activation_rollback_candidates(&mut *tx, node, rb.clone(), kind, "stopped")
            .await?;
    assert_eq!(locked.len(), 1);
    assert_eq!(locked[0].sandbox_id, s_ok);
    tx.rollback().await?;

    // 2. Direct converge_activation_rollback skips unsettled for Suspended & Stopped targets.
    for target in [TargetLc::Suspended, TargetLc::Stopped] {
        let mut tx = pool.begin().await?;
        assert!(!q::converge_activation_rollback(&mut *tx, node, s_u, target, true).await?);
        tx.rollback().await?;
    }

    // 3. PublishNodeState completion projections skip s_u while converging s_ok.
    let comp = json!([comp_row(s_u, att_u), comp_row(s_ok, att_ok)]);
    let mut tx = pool.begin().await?;
    assert_eq!(
        ingest::release_completed_activations(&mut *tx, node, comp).await?,
        vec![s_ok]
    );
    tx.rollback().await?;

    let st = json!([
        {"sandbox_id": s_u.as_uuid(), "published_lifecycle": "started"},
        {"sandbox_id": s_ok.as_uuid(), "published_lifecycle": "started"}
    ]);
    let mut tx = pool.begin().await?;
    let out = ingest::converge_published_restoring_to_started(&mut *tx, node, st).await?;
    assert_eq!(out, vec![s_ok]);
    tx.rollback().await?;

    let sp = json!([
        {"sandbox_id": s_u.as_uuid(), "published_lifecycle": "stopped"},
        {"sandbox_id": s_ok.as_uuid(), "published_lifecycle": "stopped"}
    ]);
    let mut tx = pool.begin().await?;
    assert_eq!(
        ingest::converge_published_stopped(&mut *tx, node, sp).await?,
        vec![s_ok]
    );
    tx.rollback().await?;

    // 4. published_quarantine admission remains open so worker quarantine holds still land.
    let q_rows = json!([{
        "sandbox_id": s_u.as_uuid(), "failure_reason": "upgrade failed", "source": "worker",
        "reason_code": "restore_upgrade_failed", "quarantine_id": Uuid::now_v7(),
        "history_id": Uuid::now_v7(), "execution_generation": 1, "pod_uid": format!("uid-{s_u}-g1")
    }]);
    let qc = pqc::list(pool, node, q_rows).await?;
    assert_eq!(qc.len(), 1);
    assert_eq!(qc[0].id, s_u.as_uuid());
    let claim = json!([{
        "sandbox_id": s_u.as_uuid(), "from_lifecycle": "restoring",
        "execution_generation": 1, "pod_uid": format!("uid-{s_u}-g1")
    }]);
    let mut tx = pool.begin().await?;
    assert_eq!(
        ingest::mark_published_quarantined(&mut *tx, node, claim).await?,
        vec![s_u]
    );
    tx.rollback().await?;

    // 5. Settling s_u immediately restores rollback & batch locking.
    settle_one(pool, s_u, op_u, &uid_u).await?;
    let mut tx = pool.begin().await?;
    let locked =
        qr::lock_activation_rollback_candidates(&mut *tx, node, rb, kind, "stopped").await?;
    assert_eq!(locked.len(), 2);
    assert!(q::converge_activation_rollback(&mut *tx, node, s_u, TargetLc::Suspended, true).await?);
    tx.rollback().await?;
    Ok(())
}

async fn lock_and_record(
    tx: &mut Transaction<'_, Postgres>,
    sbx: SandboxId,
    node: NodeId,
    ch: char,
) -> TestResult {
    let _: SandboxId = sqlx::query_scalar(sql!("SELECT id FROM sandboxes WHERE id=$1 FOR UPDATE"))
        .bind(sbx)
        .fetch_one(&mut **tx)
        .await?;
    let d = NewDispatch::pod(
        (sbx, Uuid::now_v7(), AttemptId::pre_create(Uuid::now_v7())),
        (node, Some(ExecutionGeneration::new(1)?)),
        (TargetState::Started, env(ch), Some(SnapshotId::new())),
        0,
    );
    assert!(record_dispatch(&mut **tx, &d).await?.is_some());
    Ok(())
}

#[tokio::test]
async fn concurrent_dispatch_insert_and_settle_atomicity_and_lock_order() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(8).await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = NodeId::new();
    insert_ready_worker_node(pool, node).await?;
    let age = PositiveDuration::new(Duration::from_secs(60)).unwrap();
    let dl = Some(PositiveDuration::new(Duration::from_secs(120)).unwrap());
    let k8s = SubstrateKind::Kubernetes.as_str();

    // Race 1: Concurrent producer locks sandboxes FOR UPDATE, sets restoring + live lease, and
    // records dispatch while P1 waits (EPQ refuses; post-expiry NOT EXISTS refuses P1 & P2).
    {
        let sbx = seed_k8s(pool, "suspended", None).await?;
        let mut t1 = pool.begin().await?;
        lock_and_record(&mut t1, sbx, node, 'b').await?;
        sqlx::query(sql!(
            "UPDATE sandboxes SET lifecycle='restoring', restore_lease_token=$2,
                    restore_lease_expires_at=NOW()+INTERVAL '60 seconds' WHERE id=$1"
        ))
        .bind(sbx)
        .bind(Uuid::now_v7())
        .execute(&mut *t1)
        .await?;
        let (tx_go, rx_go) = oneshot::channel();
        let pool2 = pool.clone();
        let t2 = tokio::spawn(async move {
            let _ = tx_go.send(());
            rl::claim_user_restore_checked(&pool2, sbx, 60, Uuid::now_v7(), 60, None).await
        });
        rx_go.await?;
        wait_blocked(pool, "sandboxes").await?;
        t1.commit().await?;
        assert!(t2.await??.is_none());
        set_lease(pool, sbx, Uuid::now_v7(), "- INTERVAL '1 minute'").await?;
        assert!(!p1(pool, sbx).await? && !p2(pool, sbx).await?);
    }

    // Race 2: Concurrent dispatch insert (no sandboxes UPDATE) vs prior-locked sweeper revert.
    {
        let sbx = seed_k8s(pool, "restoring", None).await?;
        add_snap(pool, sbx).await?;
        let mut t1 = pool.begin().await?;
        lock_and_record(&mut t1, sbx, node, 'c').await?;
        let (tx_go, rx_go) = oneshot::channel();
        let pool2 = pool.clone();
        let t2 = tokio::spawn(async move {
            let mut tx = pool2.begin().await?;
            let _ = tx_go.send(());
            let _ = sw::lock_placement_changed_at(&mut *tx, sbx, k8s).await?;
            let r = sw::revert_to_suspended(&mut *tx, sbx, k8s, Life::Restoring, age, dl).await?;
            tx.commit().await?;
            Ok::<_, pplx_space_postgres_pool::DbError>(r)
        });
        rx_go.await?;
        wait_blocked(pool, "sandboxes").await?;
        t1.commit().await?;
        assert!(t2.await??.is_none());
    }

    // Race 3: Concurrent dispatch insert (under sandboxes FOR UPDATE) vs converge_activation_rollback.
    {
        let sbx = seed_k8s(pool, "restoring", Some(node)).await?;
        add_snap(pool, sbx).await?;
        let mut t1 = pool.begin().await?;
        lock_and_record(&mut t1, sbx, node, 'd').await?;
        let (tx_go, rx_go) = oneshot::channel();
        let pool2 = pool.clone();
        let t2 = tokio::spawn(async move {
            let mut tx = pool2.begin().await?;
            let _ = tx_go.send(());
            let ok =
                q::converge_activation_rollback(&mut *tx, node, sbx, TargetLc::Suspended, true)
                    .await?;
            tx.commit().await?;
            Ok::<_, pplx_space_postgres_pool::DbError>(ok)
        });
        rx_go.await?;
        wait_blocked(pool, "sandboxes").await?;
        t1.commit().await?;
        assert!(!t2.await??);
    }

    // Race 4: Concurrent settle (locks sandboxes FOR NO KEY UPDATE then updates dispatch) vs P1.
    {
        let sbx = seed_k8s(pool, "suspended", None).await?;
        let updated_at = crate::get(pool, sbx).await?.unwrap().updated_at;
        let (op, uid) = add_dispatch(pool, sbx, node, "settle-race").await?;
        let mut t1 = pool.begin().await?;
        let fence = KeepEpochIfSandboxUnchanged {
            attempt_id: &uid,
            lifecycle: Life::Suspended,
            sandbox_updated_at: updated_at,
        };
        assert_eq!(settle(&mut *t1, sbx, op, fence).await?, Some(0));
        assert!(!p1(pool, sbx).await?);
        t1.commit().await?;
        assert!(p1(pool, sbx).await?);
    }
    Ok(())
}

async fn wait_blocked(pool: &PgPool, table_hint: &str) -> TestResult {
    let q = sql!(
        "SELECT EXISTS (SELECT 1 FROM pg_stat_activity
          WHERE datname=current_database() AND pid<>pg_backend_pid()
            AND wait_event_type='Lock' AND query ILIKE $1)"
    );
    for _ in 0..80 {
        let hit: bool = sqlx::query_scalar(q)
            .bind(format!("%{table_hint}%"))
            .fetch_one(pool)
            .await?;
        if hit {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    Err("timed out waiting for concurrent session to block on row lock".into())
}

fn collect_scans(v: &Value, out: &mut Vec<(String, Option<String>, f64, f64)>) {
    if v.get("Relation Name").and_then(Value::as_str) == Some("sandbox_runtime_upgrade_dispatches")
    {
        let f = |k| v.get(k).and_then(Value::as_f64).unwrap_or(0.0);
        let nt = v["Node Type"].as_str().unwrap_or_default().to_owned();
        let idx = v
            .get("Index Name")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let rows =
            f("Actual Rows") + f("Rows Removed by Filter") + f("Rows Removed by Index Recheck");
        out.push((nt, idx, rows, f("Actual Loops")));
    }
    if let Some(arr) = v.get("Plans").and_then(Value::as_array) {
        for c in arr {
            collect_scans(c, out);
        }
    }
}

async fn explain(pool: &PgPool, sig: &str, q: &str, args: &str, mode: &str) -> TestResult<Value> {
    let mut conn = pool.acquire().await?.detach();
    let prep = format!("PREPARE p({sig}) AS {q}");
    let set = format!("SET plan_cache_mode = {mode}");
    let exp = format!("EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, FORMAT JSON) EXECUTE p({args})");
    sqlx::query(sqlx::AssertSqlSafe(prep))
        .execute(&mut conn)
        .await?;
    sqlx::query(sqlx::AssertSqlSafe(set))
        .execute(&mut conn)
        .await?;
    sqlx::query("BEGIN").execute(&mut conn).await?;
    let raw: Value = sqlx::query_scalar(sqlx::AssertSqlSafe(exp))
        .fetch_one(&mut conn)
        .await?;
    sqlx::query("ROLLBACK").execute(&mut conn).await?;
    conn.close().await?;
    Ok(raw[0]["Plan"].clone())
}

#[tokio::test]
async fn explain_plans_use_dispatch_pk_probe_per_candidate_for_every_guarded_query() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = NodeId::new();
    insert_ready_worker_node(pool, node).await?;

    let ts = seed_k8s(pool, "suspended", Some(node)).await?;
    let tr = seed_k8s(pool, "restoring", Some(node)).await?;
    let td = SandboxId::new();
    insert_sbx(
        pool,
        td,
        SubstrateKind::Space,
        "suspended",
        "unplaced",
        None,
    )
    .await?;
    add_snap(pool, ts).await?;
    add_snap(pool, tr).await?;
    let att = Uuid::now_v7();
    add_exec(
        pool,
        tr,
        "running",
        Some("10.0.0.42"),
        Some(att),
        Some(Uuid::now_v7()),
    )
    .await?;
    add_exec(pool, ts, "creating", None, Some(Uuid::now_v7()), None).await?;

    sqlx::query(sql!(
        "WITH gen AS (SELECT gen_random_uuid() AS id, g FROM generate_series(1, 4000) AS g),
         ins_sbx AS (
             INSERT INTO sandboxes (id, user_id, org_id, managed_by, lifecycle, placement,
                                    active_node_id, placement_changed_at, network_policy_generation)
             SELECT id, $1, $2, $3,
                    CASE WHEN g<=4 THEN 'restoring' WHEN g<=1000 THEN 'started'
                         WHEN g<=2000 THEN 'suspended' WHEN g<=3000 THEN 'stopped'
                         ELSE 'deleted' END,
                    'unplaced', NULL, NOW() - INTERVAL '2 hours', 1 FROM gen RETURNING id
         )
         INSERT INTO sandbox_runtime_upgrade_dispatches (
             sandbox_id, operation_id, attempt_id, node_id, target_state,
             target_environment_ref, dispatched_at, settled_at, fence_epoch
         )
         SELECT id, gen_random_uuid(), 'uid-' || id::text, $4, 'started', $5,
                NOW() - INTERVAL '1 hour',
                CASE WHEN (row_number() OVER ()) <= 50 THEN NULL ELSE NOW() END, 0 FROM ins_sbx"
    ))
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .bind(SubstrateKind::Kubernetes)
    .bind(node)
    .bind(env('e').to_string())
    .execute(pool)
    .await?;
    let tbls = [
        "sandboxes",
        "sandbox_k8s_executions",
        "snapshots",
        "sandbox_runtime_upgrade_dispatches",
    ];
    for tbl in tbls {
        sqlx::query(sqlx::AssertSqlSafe(format!("ANALYZE {tbl}")))
            .execute(pool)
            .await?;
    }

    let (k8s, tok) = (SubstrateKind::Kubernetes.as_str(), Uuid::now_v7());
    let rb = json!([rb_row(tr, att)]).to_string();
    let st = json!([{"sandbox_id": tr.as_uuid(), "published_lifecycle": "started"}]).to_string();
    let sp = json!([{"sandbox_id": tr.as_uuid(), "published_lifecycle": "stopped"}]).to_string();
    let cp = json!([comp_row(tr, att)]).to_string();

    let q_list_aged = sw::list_aged_transient_query(Life::Restoring);
    let q_fail_aged = sw::fail_candidate_query(Life::Restoring, sw::FailGuard::Aged);
    let q_rev = sw::revert_to_suspended_query();
    let q_rev_lc = sw::revert_to_suspended_lifecycle_only_query();
    let q_conv = sw::converge_restoring_query();
    let q_list_ur = sw::list_unrestorable_restoring_query();
    let q_fail_ur = sw::fail_unrestorable_restoring_query();
    let q_obs_ur = sw::restoring_unrestorable_query();
    let q_pub_st = ingest::converge_published_restoring_to_started_query();
    let q_rel_cp = ingest::release_completed_activations_query();

    let cases: [(&str, &str, &str, String); 20] = [
        (
            "P1 claim_user_restore",
            "UUID,BIGINT,UUID,BIGINT,TEXT",
            rl::CLAIM_USER_RESTORE_QUERY,
            format!("'{ts}',60,'{tok}',60,NULL"),
        ),
        (
            "P2 claim_markerless",
            "UUID,BIGINT,UUID,BIGINT",
            rl::CLAIM_MARKERLESS_RESTORING_LEASE_QUERY,
            format!("'{tr}',60,'{tok}',60"),
        ),
        (
            "claim_evacuation_restore",
            "UUID,BIGINT,UUID,BIGINT,TEXT",
            rl::CLAIM_EVACUATION_RESTORE_QUERY,
            format!("'{ts}',60,'{tok}',60,'started'"),
        ),
        (
            "direct::claim_restore",
            "UUID,BIGINT,UUID",
            direct::CLAIM_RESTORE_LEASE_QUERY,
            format!("'{td}',60,'{tok}'"),
        ),
        (
            "take_over_unsent",
            "UUID",
            rdf::TAKE_OVER_UNSENT_USER_RESTORE_FENCE_QUERY,
            format!("'{tr}'"),
        ),
        (
            "take_over_reverted",
            "UUID,UUID,DOUBLE PRECISION",
            rdf::TAKE_OVER_REVERTED_USER_RESTORE_FENCE_QUERY,
            format!("'{ts}','{tok}',60.0"),
        ),
        (
            "sweeper::list_aged_transient",
            "TEXT,TEXT,BIGINT,BIGINT,TEXT,BIGINT",
            &q_list_aged,
            format!("'{k8s}','restoring',60,50,'{k8s}',120"),
        ),
        (
            "sweeper::fail_aged_candidate",
            "TEXT,TEXT,BIGINT,UUID",
            &q_fail_aged,
            format!("'{k8s}','restoring',60,'{tr}'"),
        ),
        (
            "sweeper::revert_to_suspended",
            "TEXT,TEXT,BIGINT,UUID,BIGINT,TEXT",
            &q_rev,
            format!("'{k8s}','restoring',60,'{tr}',120,'{k8s}'"),
        ),
        (
            "sweeper::revert_lifecycle_only",
            "TEXT,TEXT,BIGINT,UUID,BIGINT,TEXT",
            &q_rev_lc,
            format!("'{k8s}','restoring',60,'{tr}',120,'{k8s}'"),
        ),
        (
            "sweeper::converge_restoring",
            "TEXT,BIGINT,UUID,TEXT,TEXT",
            &q_conv,
            format!("'{k8s}',60,'{tr}','started','{k8s}'"),
        ),
        (
            "sweeper::list_unrestorable",
            "TEXT,BIGINT,BIGINT,TEXT",
            &q_list_ur,
            format!("'{k8s}',60,50,'{k8s}'"),
        ),
        (
            "sweeper::fail_unrestorable",
            "TEXT,BIGINT,UUID,TEXT",
            &q_fail_ur,
            format!("'{k8s}',60,'{tr}','{k8s}'"),
        ),
        (
            "sweeper::restoring_unrestorable",
            "UUID,BIGINT,UUID,TEXT",
            &q_obs_ur,
            format!("'{tr}',60,'{SEED_ORG_ID}','{k8s}'"),
        ),
        (
            "lock_rollback_candidates",
            "UUID,JSONB,TEXT,TEXT",
            qr::LOCK_ACTIVATION_ROLLBACK_CANDIDATES,
            format!("'{node}','{rb}'::jsonb,'activation_rollback','stopped'"),
        ),
        (
            "converge_rollback(lock)",
            "UUID,UUID",
            q::CONVERGE_ACTIVATION_ROLLBACK_LOCK_QUERY,
            format!("'{tr}','{node}'"),
        ),
        (
            "converge_rollback(update)",
            "UUID,UUID,TEXT,BOOLEAN,BOOLEAN",
            q::CONVERGE_ACTIVATION_ROLLBACK_UPDATE_QUERY,
            format!("'{tr}','{node}','suspended',true,false"),
        ),
        (
            "ingest::converge_started",
            "UUID,JSONB,TEXT,TEXT",
            &q_pub_st,
            format!("'{node}','{st}'::jsonb,'activation_completed','{k8s}'"),
        ),
        (
            "ingest::converge_stopped",
            "UUID,JSONB",
            ingest::CONVERGE_PUBLISHED_STOPPED_QUERY,
            format!("'{node}','{sp}'::jsonb"),
        ),
        (
            "ingest::release_completed",
            "UUID,JSONB,TEXT",
            &q_rel_cp,
            format!("'{node}','{cp}'::jsonb,'activation_completed'"),
        ),
    ];

    let mut fails = Vec::new();
    for (label, sig, q_sql, args) in cases {
        for mode in MODES {
            let plan = explain(pool, sig, q_sql, &args, mode).await?;
            let mut scans = Vec::new();
            collect_scans(&plan, &mut scans);
            eprintln!("EXPLAIN [{label}] ({mode}) => {scans:?}");
            if scans.is_empty() {
                fails.push(format!("{label} ({mode}): missing dispatch probe"));
            }
            for (nt, idx, rows, loops) in scans {
                let is_idx = nt == "Index Scan" || nt == "Index Only Scan";
                let is_pk = idx.as_deref() == Some("sandbox_runtime_upgrade_dispatches_pkey");
                let is_unsettled = idx.as_deref()
                    == Some("sandbox_runtime_upgrade_dispatches_settled_dispatched_idx");
                if !is_idx {
                    fails.push(format!(
                        "{label} ({mode}): {nt} idx={idx:?} rows={rows} loops={loops}"
                    ));
                } else if is_pk && rows > 1.0 {
                    fails.push(format!("{label} ({mode}): PK probe rows/loop={rows} > 1"));
                } else if is_unsettled && label.starts_with("sweeper::list_") {
                    if rows > 50.0 {
                        fails.push(format!("{label} ({mode}): unsettled idx rows={rows} > 50"));
                    }
                } else if !is_pk {
                    fails.push(format!("{label} ({mode}): unexpected index {idx:?}"));
                }
            }
        }
    }
    assert!(fails.is_empty(), "EXPLAIN failures:\n{}", fails.join("\n"));
    Ok(())
}
