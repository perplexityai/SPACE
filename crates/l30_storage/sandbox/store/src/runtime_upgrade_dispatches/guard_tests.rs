//! Regression, concurrency, and EXPLAIN plan tests for the R1 unsettled
//! `sandbox_runtime_upgrade_dispatches` guard across restore claims, sweeps,
//! drain/rollback, action stamps, suspended projection, and published/wake
//! completion paths.

use std::time::Duration;

use pplx_space_accounts::{NodeId, OrgId};
use pplx_space_db_test_fixtures::{
    SEED_ORG_ID, SEED_USER_ID,
    plan::{PLAN_CACHE_MODES, PlanNode},
    try_pg_test_db, try_pg_test_db_with_max_connections,
};
use pplx_space_durations::PositiveDuration;
use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_k8s_ids::PodUid;
use pplx_space_node_model::SubstrateKind as Sub;
use pplx_space_node_test_fixtures::insert_ready_worker_node;
use pplx_space_sandbox_model::{
    ExecutionGeneration, SandboxActivationAttemptId, SandboxId, SandboxLifecycle as Life,
    SandboxQuarantineRecoveryPolicy, SandboxQuarantineSource, SandboxTransitionReceiptKind,
    SandboxTransitionTargetState as TargetLc,
};
use pplx_space_snapshot_model::{ArtifactKind, ArtifactOrigin, LocalArtifactId, SnapshotId};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use serde_json::{Value, json};
use sqlx::{Connection as _, PgConnection, PgPool};
use uuid::Uuid;

use super::{
    NewRuntimeUpgradeDispatch as NewDispatch, RuntimeUpgradeAttemptId as AttemptId,
    RuntimeUpgradeDispatchTargetState as TargetState, SettlementFence::KeepEpochIfSandboxUnchanged,
    record_attempt_id, record_dispatch, settle,
};
use crate::{
    action_stamp::{self as stamp, ActionStamp, StartSubstrate},
    direct, drain, evacuation_restores as er,
    ingest::{
        self, PublishedExecutionIdentity, PublishedSuspendArtifact,
        SuspendedCaptureFinalizationCandidate,
    },
    k8s_executions::quarantine_rollback as qr,
    pod_tracking, published_quarantine_candidates as pqc, quarantine as q,
    quarantine_publication::{SuspendedProjectionBinds, lock_suspended_projection_candidates},
    ready_suspend_projection as rsp, restore_dispatch_fence as rdf, restore_lease as rl,
    sweeper::{self as sw, FailGuard},
    wake,
};

const LOCK_WAIT: Duration = Duration::from_secs(5);
const K8S: &str = "k8s";
const NODE_UID: &str = "uid-gone-node";
const PROJ_BINDS: SuspendedProjectionBinds = SuspendedProjectionBinds {
    recovery_receipt_kind: SandboxTransitionReceiptKind::QuarantineRecovery,
    quarantine_source: SandboxQuarantineSource::SbxManager,
    exact_policy: SandboxQuarantineRecoveryPolicy::ExactSuspendArtifact,
    exact_or_pre_quarantine_policy:
        SandboxQuarantineRecoveryPolicy::ExactOrPreQuarantineSuspendArtifact,
};

#[derive(Clone, Copy)]
enum Disp {
    Absent,
    Unsettled,
    Settled,
}

impl Disp {
    const ALL: [Self; 3] = [Self::Absent, Self::Unsettled, Self::Settled];
    fn allows(self) -> bool {
        !matches!(self, Self::Unsettled)
    }
}

fn env_ref(ch: char) -> EnvironmentReference {
    format!("sha256:{}", ch.to_string().repeat(64))
        .parse()
        .unwrap()
}

fn new_disp(id: SandboxId, node: NodeId, gen_num: i64) -> (Uuid, AttemptId, NewDispatch) {
    let (op, pre) = (Uuid::now_v7(), AttemptId::pre_create(Uuid::now_v7()));
    let d = NewDispatch::pod(
        (id, op, pre.clone()),
        (node, Some(ExecutionGeneration::new(gen_num).unwrap())),
        (TargetState::Started, env_ref('a'), Some(SnapshotId::new())),
        0,
    );
    (op, pre, d)
}

async fn apply_disp(p: &PgPool, id: SandboxId, node: NodeId, st: Disp) -> TestResult {
    if matches!(st, Disp::Absent) {
        return Ok(());
    }
    let (op, pre, d) = new_disp(id, node, 1);
    let aid = AttemptId::new(format!("att-{}", id.as_uuid()))?;
    assert!(record_dispatch(p, &d).await?.is_some());
    assert!(record_attempt_id(p, id, op, &pre, &aid).await?);
    if matches!(st, Disp::Settled) {
        let row = crate::get(p, id).await?.unwrap();
        let fence = KeepEpochIfSandboxUnchanged {
            attempt_id: &aid,
            lifecycle: row.lifecycle.parse()?,
            sandbox_updated_at: row.updated_at,
        };
        assert_eq!(settle(p, id, op, fence).await?, Some(0));
    }
    Ok(())
}

async fn seed_draining_node(p: &PgPool) -> TestResult<NodeId> {
    let node = NodeId::new();
    insert_ready_worker_node(p, node).await?;
    sqlx::query(sql!(
        "UPDATE nodes SET drain_phase = 'draining', drain_engine = NULL WHERE id = $1"
    ))
    .bind(node)
    .execute(p)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO node_k8s (node_id, k8s_node_name, k8s_node_uid) VALUES ($1, $2, $3)
         ON CONFLICT (node_id) DO UPDATE SET k8s_node_uid = EXCLUDED.k8s_node_uid"
    ))
    .bind(node)
    .bind(format!("worker-{}", node.as_uuid()))
    .bind(NODE_UID)
    .execute(p)
    .await?;
    Ok(node)
}

async fn seed_sbx(p: &PgPool, sub: Sub, lc: &str, node: Option<NodeId>) -> TestResult<SandboxId> {
    let id = SandboxId::new();
    let pl = if node.is_some() {
        "on_node"
    } else {
        "unplaced"
    };
    sqlx::query(sql!(
        "INSERT INTO sandboxes (id, user_id, org_id, managed_by, lifecycle, placement,
         active_node_id, target_node_id, placement_changed_at, lifecycle_changed_at, network_policy_generation)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $7, NOW() - INTERVAL '2 hours', NOW() - INTERVAL '2 hours', 1)"
    ))
    .bind(id).bind(SEED_USER_ID).bind(SEED_ORG_ID).bind(sub).bind(lc).bind(pl).bind(node).execute(p).await?;
    Ok(id)
}

async fn set_age(
    p: &PgPool,
    id: SandboxId,
    lc_age: i64,
    lease_off: Option<i64>,
    evac: Option<&str>,
) -> TestResult {
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle_changed_at = NOW() - make_interval(secs => $2::BIGINT),
         restore_lease_token = CASE WHEN $3::BIGINT IS NULL THEN NULL ELSE COALESCE(restore_lease_token, gen_random_uuid()) END,
         restore_lease_expires_at = CASE WHEN $3::BIGINT IS NULL THEN NULL ELSE NOW() + make_interval(secs => $3::BIGINT) END,
         evacuation_restore_target = $4 WHERE id = $1"
    ))
    .bind(id).bind(lc_age).bind(lease_off).bind(evac).execute(p).await?;
    Ok(())
}

async fn seed_k8s(
    p: &PgPool,
    lc: &str,
    placed: Option<NodeId>,
    node: NodeId,
    st: Disp,
) -> TestResult<SandboxId> {
    let id = seed_sbx(p, Sub::Kubernetes, lc, placed).await?;
    apply_disp(p, id, node, st).await?;
    Ok(id)
}

async fn seed_snap(
    p: &PgPool,
    id: SandboxId,
    node: NodeId,
    kind: &str,
    origin: &str,
    age: i64,
) -> TestResult<(SnapshotId, LocalArtifactId)> {
    let (snap, art) = (SnapshotId::new(), LocalArtifactId::new());
    sqlx::query(sql!(
        "INSERT INTO snapshots (id, sandbox_id, org_id, type, state, timestamp, source_node_id,
         local_artifact_id, artifact_kind, artifact_origin, generation)
         VALUES ($1, $2, $3, $4, 'ready', NOW() - make_interval(secs => $7::BIGINT), $8, $5, $4, $6, 1)"
    ))
    .bind(snap).bind(id).bind(SEED_ORG_ID).bind(kind).bind(art).bind(origin).bind(age).bind(node).execute(p).await?;
    sqlx::query(sql!(
        "INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string, org_id) VALUES ($1, $2, $3)"
    ))
    .bind(snap).bind(format!("s3://test-bucket/{}", snap.as_uuid())).bind(SEED_ORG_ID).execute(p).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET current_local_artifact_id = $2, current_local_artifact_kind = $3,
         current_local_artifact_origin = $4 WHERE id = $1"
    ))
    .bind(id)
    .bind(art)
    .bind(kind)
    .bind(origin)
    .execute(p)
    .await?;
    Ok((snap, art))
}

async fn seed_exec(
    p: &PgPool,
    id: SandboxId,
    state: &str,
    ip: Option<&str>,
    att: Option<(SandboxActivationAttemptId, bool)>,
) -> TestResult {
    let (a, tgt, secs) = match att {
        Some((x, live)) => (
            Some(x),
            Some("started"),
            Some(if live { 300_i64 } else { -3600 }),
        ),
        None => (None, None, None),
    };
    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions (sandbox_id, generation, pod_name, pod_namespace, pod_uid,
         active, state, pod_ip, route_activation_id, activation_attempt_id, activation_attempt_target_state,
         activation_attempt_expires_at, updated_at)
         VALUES ($1, 1, $8, 'ns', 'uid-1', TRUE, $2, $3::inet, $4, $5, $6,
         CASE WHEN $7::BIGINT IS NULL THEN NULL ELSE NOW() + make_interval(secs => $7::BIGINT) END, NOW() - INTERVAL '1 hour')"
    ))
    .bind(id).bind(state).bind(ip).bind(a.map(|_| Uuid::now_v7())).bind(a).bind(tgt).bind(secs)
    .bind(format!("pod-{}", id.as_uuid())).execute(p).await?;
    Ok(())
}

async fn seed_fence(p: &PgPool, id: SandboxId, lease_tok: Option<Uuid>, mins: i32) -> TestResult {
    let f_tok = lease_tok.unwrap_or_else(Uuid::now_v7);
    if let Some(tok) = lease_tok {
        sqlx::query(sql!("UPDATE sandboxes SET restore_lease_token = $2, restore_lease_expires_at = NOW() + INTERVAL '5 minutes' WHERE id = $1"))
            .bind(id).bind(tok).execute(p).await?;
    }
    seed_exec(p, id, "creating", None, None).await?;
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions SET restore_dispatch_fence_token = $2,
         restore_dispatch_fence_expires_at = NOW() - make_interval(mins => $3::INT) WHERE sandbox_id = $1 AND active"
    ))
    .bind(id).bind(f_tok).bind(mins).execute(p).await?;
    Ok(())
}

async fn seed_unrelated(p: &PgPool, node: NodeId, count: i32) -> TestResult {
    sqlx::query(sql!(
        "WITH ins AS (
             INSERT INTO sandboxes (id, user_id, org_id, managed_by, lifecycle, placement, active_node_id,
             target_node_id, network_policy_generation, lifecycle_changed_at, placement_changed_at)
             SELECT gen_random_uuid(), $1, $2, 'k8s', 'started', 'on_node',
                    $3, $3, 1, NOW() - INTERVAL '2 hours', NOW() - INTERVAL '2 hours'
               FROM generate_series(1, $5) RETURNING id
         )
         INSERT INTO sandbox_runtime_upgrade_dispatches (
             sandbox_id, operation_id, attempt_id, node_id, execution_generation, target_state,
             target_environment_ref, checkpoint_id, disk_backup_owed, fence_epoch, dispatched_at, settled_at
         )
         SELECT id, gen_random_uuid(), 'att-' || id::text, $3, 1,
                'started', $4, gen_random_uuid(), FALSE, 0, clock_timestamp(), NULL FROM ins"
    ))
    .bind(SEED_USER_ID).bind(SEED_ORG_ID).bind(node).bind(env_ref('a').to_string()).bind(count).execute(p).await?;
    sqlx::query(sql!(
        "VACUUM ANALYZE sandboxes, sandbox_runtime_upgrade_dispatches, sandbox_k8s_executions, snapshots, snapshot_storage_locations"
    ))
    .execute(p).await?;
    Ok(())
}

fn rb_row(id: SandboxId, att: SandboxActivationAttemptId) -> Value {
    json!({
        "sandbox_id": id.as_uuid(), "published_lifecycle": "suspended",
        "transition_receipt_id": Uuid::now_v7(), "transition_receipt_kind": "activation_rollback",
        "transition_receipt_target_state": "suspended", "transition_receipt_execution_generation": 1,
        "transition_receipt_reason_code": "restore_failed", "transition_receipt_activation_attempt_id": att.as_uuid(),
    })
}

fn sp_row(id: SandboxId, art: LocalArtifactId) -> Value {
    json!({
        "sandbox_id": id.as_uuid(), "published_lifecycle": "suspended",
        "current_local_artifact_id": art.as_uuid(), "current_local_artifact_kind": "full",
        "current_local_artifact_origin": "suspend", "execution_generation": 1,
        "pod_uid": "uid-1", "pod_uid_was_missing": false,
    })
}

fn rel_row(id: SandboxId, att: SandboxActivationAttemptId) -> Value {
    json!({
        "sandbox_id": id.as_uuid(), "published_lifecycle": "started",
        "transition_receipt_kind": "activation_completed", "transition_receipt_target_state": "started",
        "transition_receipt_execution_generation": 1, "transition_receipt_activation_attempt_id": att.as_uuid(),
    })
}

fn suspend_cand(id: SandboxId, art: LocalArtifactId) -> SuspendedCaptureFinalizationCandidate {
    SuspendedCaptureFinalizationCandidate {
        sandbox_id: id,
        clear_marker: false,
        published_artifact: Some(PublishedSuspendArtifact {
            id: art,
            kind: ArtifactKind::Full,
            origin: ArtifactOrigin::Suspend,
        }),
        published_execution_identity: Some(PublishedExecutionIdentity {
            generation: ExecutionGeneration::new(1).unwrap(),
            pod_uid: PodUid::parse("uid-1").unwrap(),
            pod_uid_was_missing: false,
        }),
        captured_artifact: Some(art),
    }
}

async fn wait_blocked(p: &PgPool, pid: i32, frag: &str) -> TestResult {
    let deadline = tokio::time::Instant::now() + LOCK_WAIT;
    loop {
        let ok: bool = sqlx::query_scalar(sql!(
            "SELECT EXISTS (SELECT 1 FROM pg_stat_activity
              WHERE state = 'active' AND $1 = ANY(pg_blocking_pids(pid)) AND strpos(query, $2) > 0)"
        ))
        .bind(pid)
        .bind(frag)
        .fetch_one(p)
        .await?;
        if ok {
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            let act: Vec<String> = sqlx::query_scalar(sql!(
                "SELECT format('%s %s %s %s %s', pid, state, wait_event,
                               pg_blocking_pids(pid), left(query, 120))
                   FROM pg_stat_activity WHERE datname = current_database()"
            ))
            .fetch_all(p)
            .await?;
            panic!("timeout waiting on pid {pid} for {frag:?}; activity={act:?}");
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn restore_claims_evacuation_stamps_direct_and_fences_respect_unsettled_dispatch()
-> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (pool, node) = (&db.pool, NodeId::new());
    insert_ready_worker_node(pool, node).await?;

    for st in Disp::ALL {
        let allow = st.allows();
        for lc in ["suspended", "restoring"] {
            let id = seed_k8s(pool, lc, None, node, st).await?;
            set_age(pool, id, 600, Some(-120), None).await?;
            let got =
                rl::claim_user_restore_checked(pool, id, 60, Uuid::now_v7(), 30, None).await?;
            assert_eq!(got.is_some(), allow);
        }

        let p2 = seed_k8s(pool, "restoring", None, node, st).await?;
        set_age(pool, p2, 600, Some(-120), None).await?;
        let got = rl::claim_markerless_restoring_lease(pool, p2, 60, Uuid::now_v7(), 30).await?;
        assert_eq!(got.is_some(), allow);

        for (lc, kind, origin, tgt) in [
            ("suspended", "full", "suspend", Life::Started),
            ("stopped", "disk", "stop", Life::Stopped),
        ] {
            let ev = seed_k8s(pool, lc, None, node, st).await?;
            set_age(pool, ev, 600, None, Some(tgt.as_str())).await?;
            seed_snap(pool, ev, node, kind, origin, 900).await?;
            let pend = er::pending(pool, tgt == Life::Started).await?;
            assert_eq!(pend.iter().any(|r| r.id == ev), allow);
            assert_eq!(er::restore_eligible(pool, ev, tgt).await?, Some(allow));
            let cl = rl::claim_evacuation_restore_checked(pool, ev, 60, 30, Some(tgt)).await?;
            assert_eq!(cl.is_some(), allow);
        }

        let fin = seed_k8s(pool, "restoring", Some(node), node, st).await?;
        assert_eq!(
            drain::finalize_evacuation_restore(pool, fin, Life::Started).await?,
            allow
        );

        let lk = seed_k8s(pool, "restoring", Some(node), node, st).await?;
        let mut tx = pool.begin().await?;
        assert_eq!(rl::lock_restore_claim(&mut *tx, lk, None).await?, allow);
        tx.commit().await?;

        for act in [
            ActionStamp::Start(StartSubstrate::ClaimsRestoring),
            ActionStamp::Stop,
        ] {
            let s = seed_k8s(pool, "restoring", Some(node), node, st).await?;
            assert_eq!(stamp::stamp_action_lifecycle(pool, s, act).await?, allow);
        }
        let ss = seed_k8s(pool, "restoring", Some(node), node, st).await?;
        let ok =
            stamp::stamp_started_after_start(pool, ss, StartSubstrate::ClaimsRestoring).await?;
        assert_eq!(ok, allow);

        let dc = seed_sbx(pool, Sub::Space, "restoring", None).await?;
        set_age(pool, dc, 600, Some(-120), None).await?;
        apply_disp(pool, dc, node, st).await?;
        let got = direct::claim_restore_lease_checked(pool, dc, 60, Uuid::now_v7()).await?;
        assert_eq!(got.is_some(), allow);

        let da = seed_sbx(pool, Sub::Space, "restoring", None).await?;
        apply_disp(pool, da, node, st).await?;
        let mut tx = pool.begin().await?;
        assert_eq!(
            direct::adopt_live_execution(&mut *tx, da, node, Life::Restoring, true, true).await?,
            allow
        );
        tx.commit().await?;

        let f_un = seed_k8s(pool, "restoring", Some(node), node, st).await?;
        seed_fence(pool, f_un, Some(Uuid::now_v7()), 5).await?;
        let mut tx = pool.begin().await?;
        let got = rdf::take_over_unsent_user_restore(&mut *tx, f_un, 60, Uuid::now_v7()).await?;
        assert_eq!(got.is_some(), allow);
        tx.commit().await?;

        let f_rev = seed_k8s(pool, "suspended", None, node, st).await?;
        set_age(pool, f_rev, 600, Some(-120), None).await?;
        seed_fence(pool, f_rev, None, 2).await?;
        let mut tx = pool.begin().await?;
        let got =
            rdf::take_over_reverted_user_restore(&mut *tx, f_rev, 60, Uuid::now_v7(), 60).await?;
        assert_eq!(got.is_some(), allow);
        tx.commit().await?;
    }
    Ok(())
}

#[tokio::test]
async fn sweeper_drain_and_pod_cleanup_respect_unsettled_dispatch() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (pool, node) = (&db.pool, seed_draining_node(&db.pool).await?);
    let age = PositiveDuration::new_panic(Duration::from_secs(60));
    let ep = PositiveDuration::new_panic(Duration::from_secs(120));
    let org = OrgId::from_uuid(SEED_ORG_ID);

    for st in Disp::ALL {
        let allow = st.allows();

        let ov = seed_k8s(pool, "restoring", Some(node), node, st).await?;
        set_age(pool, ov, 600, Some(300), None).await?;
        seed_snap(pool, ov, node, "full", "suspend", 900).await?;
        let list = sw::list_aged_transient(pool, K8S, Life::Restoring, age, 100, Some(ep)).await?;
        assert_eq!(list.iter().any(|r| r.id == ov), allow);

        let aged_r = seed_k8s(pool, "restoring", Some(node), node, st).await?;
        set_age(pool, aged_r, 600, Some(-600), None).await?;
        let mut tx = pool.begin().await?;
        let got =
            sw::fail_aged_candidate(&mut *tx, aged_r, K8S, Life::Restoring, age, FailGuard::Aged)
                .await?;
        assert_eq!(got.is_some(), allow);
        tx.commit().await?;

        for (lc_s, lc, fg) in [
            ("starting", Life::Starting, FailGuard::Aged),
            ("suspending", Life::Suspending, FailGuard::NoPendingReceipt),
        ] {
            let id = seed_k8s(pool, lc_s, Some(node), node, st).await?;
            set_age(pool, id, 600, None, None).await?;
            let list = sw::list_aged_transient(pool, K8S, lc, age, 100, None).await?;
            assert_eq!(list.iter().any(|r| r.id == id), allow);
            let mut tx = pool.begin().await?;
            let got = sw::fail_aged_candidate(&mut *tx, id, K8S, lc, age, fg).await?;
            assert_eq!(got.is_some(), allow);
            tx.commit().await?;
        }

        for lc_only in [false, true] {
            let rev = seed_k8s(pool, "restoring", Some(node), node, st).await?;
            set_age(pool, rev, 600, Some(300), None).await?;
            seed_snap(pool, rev, node, "full", "suspend", 900).await?;
            let mut tx = pool.begin().await?;
            let got = if lc_only {
                sw::revert_to_suspended_lifecycle_only(
                    &mut *tx,
                    rev,
                    K8S,
                    Life::Restoring,
                    age,
                    Some(ep),
                )
                .await?
            } else {
                sw::revert_to_suspended(&mut *tx, rev, K8S, Life::Restoring, age, Some(ep)).await?
            };
            tx.commit().await?;
            assert_eq!(got.is_some(), allow);
        }

        let conv = seed_k8s(pool, "restoring", Some(node), node, st).await?;
        set_age(pool, conv, 600, Some(-600), None).await?;
        seed_exec(pool, conv, "running", Some("10.0.0.5"), None).await?;
        let mut tx = pool.begin().await?;
        assert_eq!(
            sw::converge_restoring(&mut *tx, conv, K8S, Life::Started, age).await?,
            allow
        );
        tx.commit().await?;

        let unr = seed_k8s(pool, "restoring", None, node, st).await?;
        set_age(pool, unr, 600, None, None).await?;
        let list = sw::list_unrestorable_restoring(pool, K8S, age, 100).await?;
        assert_eq!(list.iter().any(|r| r.id == unr), allow);
        assert_eq!(
            sw::restoring_unrestorable(pool, org, unr, age).await?,
            allow
        );
        assert_eq!(
            sw::fail_unrestorable_restoring(pool, unr, K8S, age).await?,
            allow
        );

        let dr = seed_k8s(pool, "restoring", Some(node), node, st).await?;
        set_age(pool, dr, 600, None, None).await?;
        let ab = drain::abandon_stale_resident_sandboxes(pool, node, age, &["restoring"]).await?;
        assert_eq!(ab.iter().any(|(id, _)| *id == dr), allow);

        let gone = seed_k8s(pool, "restoring", Some(node), node, st).await?;
        let mut tx = pool.begin().await?;
        let lk =
            drain::lock_failable_residents_on_gone_node(&mut *tx, node, &["restoring"]).await?;
        assert_eq!(lk.contains(&gone), allow);
        let failed = drain::fail_resident_sandboxes_on_gone_node(
            &mut *tx,
            node,
            "draining",
            &["restoring"],
            Some(NODE_UID),
            &[gone],
            Duration::from_secs(60),
        )
        .await?;
        assert_eq!(failed.iter().any(|(id, _)| *id == gone), allow);
        tx.commit().await?;

        let pod = seed_k8s(pool, "restoring", Some(node), node, st).await?;
        set_age(pool, pod, 600, Some(-120), None).await?;
        seed_snap(pool, pod, node, "full", "suspend", 900).await?;
        let mut tx = pool.begin().await?;
        pod_tracking::recover_markerless_restoring_after_execution_cleanup(&mut *tx, pod).await?;
        tx.commit().await?;
        let lc: String = sqlx::query_scalar(sql!("SELECT lifecycle FROM sandboxes WHERE id = $1"))
            .bind(pod)
            .fetch_one(pool)
            .await?;
        assert_eq!(lc, if allow { "suspended" } else { "restoring" });
    }
    Ok(())
}

#[tokio::test]
async fn rollback_projection_quarantine_and_completions_respect_unsettled_dispatch() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (pool, node) = (&db.pool, NodeId::new());
    insert_ready_worker_node(pool, node).await?;

    for st in Disp::ALL {
        let allow = st.allows();
        for target in [TargetLc::Suspended, TargetLc::Stopped] {
            let rb = seed_k8s(pool, "restoring", Some(node), node, st).await?;
            let att = SandboxActivationAttemptId::new();
            seed_exec(pool, rb, "running", Some("10.0.0.6"), Some((att, true))).await?;
            let mut tx = pool.begin().await?;
            let locked = qr::lock_activation_rollback_candidates(
                &mut *tx,
                node,
                json!([rb_row(rb, att)]),
                SandboxTransitionReceiptKind::ActivationRollback,
                "stopped",
            )
            .await?;
            assert_eq!(locked.len() == 1, allow);
            assert_eq!(
                qr::retire_rolled_back_execution(&mut *tx, rb, 1, "suspended", att).await?,
                allow
            );
            assert_eq!(
                q::converge_activation_rollback(&mut *tx, node, rb, target, true).await?,
                allow
            );
            tx.commit().await?;
        }

        let sp = seed_k8s(pool, "restoring", Some(node), node, st).await?;
        let (snap_id, art_id) = seed_snap(pool, sp, node, "full", "suspend", 0).await?;
        seed_exec(pool, sp, "running", Some("10.0.0.7"), None).await?;
        let mut tx = pool.begin().await?;
        let lp = lock_suspended_projection_candidates(
            &mut *tx,
            node,
            json!([sp_row(sp, art_id)]),
            PROJ_BINDS,
        )
        .await?;
        assert_eq!(lp.iter().any(|r| r.0 == sp), allow);
        let rp = rsp::lock_candidates(&mut *tx, snap_id).await?;
        assert_eq!(rp.iter().any(|r| r.sandbox_id == sp), allow);
        let fin =
            ingest::finalize_suspended_with_captures(&mut *tx, &[suspend_cand(sp, art_id)]).await?;
        assert_eq!(fin.iter().any(|(id, _)| *id == sp), allow);
        tx.commit().await?;

        let cs = seed_k8s(pool, "restoring", Some(node), node, st).await?;
        seed_exec(pool, cs, "running", Some("10.0.0.8"), None).await?;
        let j = json!([{"sandbox_id": cs.as_uuid(), "published_lifecycle": "started"}]);
        assert_eq!(
            ingest::converge_published_restoring_to_started(pool, node, j).await? == vec![cs],
            allow
        );

        let cstop = seed_k8s(pool, "restoring", Some(node), node, st).await?;
        let j = json!([{"sandbox_id": cstop.as_uuid(), "published_lifecycle": "stopped"}]);
        assert_eq!(
            ingest::converge_published_stopped(pool, node, j).await? == vec![cstop],
            allow
        );

        let rel = seed_k8s(pool, "restoring", Some(node), node, st).await?;
        let rel_att = SandboxActivationAttemptId::new();
        seed_exec(
            pool,
            rel,
            "running",
            Some("10.0.0.9"),
            Some((rel_att, true)),
        )
        .await?;
        let got = ingest::release_completed_activations(pool, node, json!([rel_row(rel, rel_att)]))
            .await?;
        assert_eq!(got == vec![rel], allow);
        let rem: Option<Uuid> = sqlx::query_scalar(sql!(
            "SELECT activation_attempt_id FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active"
        )).bind(rel).fetch_one(pool).await?;
        assert_eq!(rem.is_none(), allow);

        let pf = seed_k8s(pool, "restoring", Some(node), node, st).await?;
        let j = json!([{"sandbox_id": pf.as_uuid(), "published_lifecycle": "failed"}]);
        let got = ingest::mark_published_failed(pool, node, j).await?;
        assert_eq!(got.iter().any(|(id, _)| *id == pf), allow);

        let w1 = seed_k8s(pool, "restoring", Some(node), node, st).await?;
        assert_eq!(wake::complete_wake(pool, w1, true).await?, allow);

        let w2 = seed_k8s(pool, "restoring", Some(node), node, st).await?;
        set_age(pool, w2, 600, Some(-120), None).await?;
        seed_exec(pool, w2, "running", Some("10.0.0.10"), None).await?;
        assert_eq!(wake::complete_redriven_wake(pool, w2).await?, allow);
    }

    // Protective quarantine admission & recovery stay open with an unsettled dispatch
    let qid = seed_k8s(pool, "restoring", Some(node), node, Disp::Unsettled).await?;
    let (_, qart) = seed_snap(pool, qid, node, "full", "suspend", 0).await?;
    seed_exec(pool, qid, "running", Some("10.0.0.11"), None).await?;
    let qrec = Uuid::now_v7();
    let mut tx = pool.begin().await?;
    let q_list = json!([{
        "sandbox_id": qid.as_uuid(), "failure_reason": "runtime_upgrade_failed",
        "source": "sbx_manager", "reason_code": "runtime_upgrade_failed", "next_action": "recover",
        "quarantine_id": qrec, "history_id": Uuid::now_v7(), "execution_generation": 1,
        "pod_uid": "uid-1", "pod_uid_was_missing": false,
    }]);
    assert_eq!(pqc::list(&mut *tx, node, q_list).await?.len(), 1);
    let q_mark = json!([{"sandbox_id": qid.as_uuid(), "from_lifecycle": "restoring", "execution_generation": 1, "pod_uid": "uid-1"}]);
    assert_eq!(
        ingest::mark_published_quarantined(&mut *tx, node, q_mark).await?,
        vec![qid]
    );
    sqlx::query(sql!(
        "INSERT INTO sandbox_quarantine_state (sandbox_id, quarantine_id, entered_from_lifecycle, source, reason_code, next_action)
         VALUES ($1, $2, 'restoring', 'sbx_manager', 'runtime_upgrade_failed', 'recover')"
    )).bind(qid).bind(qrec).execute(&mut *tx).await?;
    let q_rec = json!([{
        "sandbox_id": qid.as_uuid(), "published_lifecycle": "suspended",
        "current_local_artifact_id": qart.as_uuid(), "current_local_artifact_kind": "full",
        "current_local_artifact_origin": "suspend", "transition_receipt_id": qrec,
        "transition_receipt_kind": "quarantine_recovery", "transition_receipt_target_state": "suspended",
        "transition_receipt_reason_code": "runtime_upgrade_failed", "transition_receipt_recovery_policy": "exact_suspend_artifact",
        "transition_receipt_execution_generation": 1, "execution_generation": 1, "pod_uid": "uid-1", "pod_uid_was_missing": false,
    }]);
    assert_eq!(
        lock_suspended_projection_candidates(&mut *tx, node, q_rec, PROJ_BINDS)
            .await?
            .len(),
        1
    );
    assert_eq!(
        ingest::finalize_suspended_with_captures(&mut *tx, &[suspend_cand(qid, qart)])
            .await?
            .len(),
        1
    );
    tx.commit().await?;
    Ok(())
}

/// Synthetic concurrent producer race helper under PostgreSQL READ COMMITTED.
///
/// Holds `sandboxes FOR UPDATE`, optionally updates `sandboxes` to a realistic
/// R2 restoring+live-lease state (`update_sbx`), records an unsettled dispatch,
/// waits until `reader` blocks on the row lock, then commits and returns whether
/// `reader` proceeded (`true` = bypass).
///
/// R2 producer activation checks verified by the callers below:
/// 1. Producer MUST lock `sandboxes FOR UPDATE` before `record_dispatch` in the
///    same tx so every reader's lock-then-recheck acquires a post-commit snapshot.
/// 2. Producer SHOULD also write `lifecycle = 'restoring'` + a live
///    `restore_lease_expires_at` in that tx as defense in depth (`P-B`), though
///    R1 readers do not rely on it (`P-A` lock-only also gives 0 bypasses).
/// 3. Settle MUST hold `sandboxes FOR UPDATE` in the same tx so waiting claims
///    serialize cleanly across commit vs rollback.
async fn race_concurrent_producer<F, Fut>(
    pool: &PgPool,
    node: NodeId,
    id: SandboxId,
    update_sbx: bool,
    gen_num: i64,
    reader: F,
) -> TestResult<bool>
where
    F: FnOnce(PgPool, SandboxId) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = TestResult<bool>> + Send,
{
    let mut t1 = pool.begin().await?;
    let pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&mut *t1)
        .await?;
    sqlx::query(sql!("SELECT id FROM sandboxes WHERE id = $1 FOR UPDATE"))
        .bind(id)
        .fetch_one(&mut *t1)
        .await?;
    if update_sbx {
        sqlx::query(sql!(
            "UPDATE sandboxes SET lifecycle = 'restoring',
             restore_lease_token = $2,
             restore_lease_expires_at = NOW() + INTERVAL '300 seconds'
             WHERE id = $1"
        ))
        .bind(id)
        .bind(Uuid::now_v7())
        .execute(&mut *t1)
        .await?;
    }
    let (_, _, d) = new_disp(id, node, gen_num);
    assert!(record_dispatch(&mut *t1, &d).await?.is_some());
    let p2 = pool.clone();
    let h = tokio::spawn(async move { reader(p2, id).await });
    wait_blocked(pool, pid, "pplx_space_sandbox_store").await?;
    t1.commit().await?;
    tokio::time::timeout(LOCK_WAIT, h).await??
}

#[tokio::test]
async fn rollback_floor_epq_races_and_r2_producer_activation_checks() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(8).await? else {
        return Ok(());
    };
    let (pool, node) = (&db.pool, NodeId::new());
    insert_ready_worker_node(pool, node).await?;
    let age = PositiveDuration::new(Duration::from_secs(60)).unwrap();

    // 1. Every single-statement class + locking reads against P-A (lock-only, no
    //    `UPDATE sandboxes`) and P-B (lock + realistic `restoring` + live lease).
    //    Without reader-side lock-then-recheck, PostgreSQL READ COMMITTED EPQ does
    //    not refresh correlated child-table subqueries and lets waiting readers
    //    bypass on their stale snapshot. With lock-then-recheck, 0/all bypass.
    for (mode, upd) in [("P-A(lock-only)", false), ("P-B(lock+lease)", true)] {
        macro_rules! assert_blocked {
            ($name:expr, $id:expr, $gen:expr, |$p:ident, $sid:ident| $body:expr) => {{
                let bypassed = race_concurrent_producer(
                    pool,
                    node,
                    $id,
                    upd,
                    $gen,
                    move |$p, $sid| async move { $body },
                )
                .await?;
                assert!(
                    !bypassed,
                    "{mode}: {} bypassed unsettled dispatch under EPQ",
                    $name
                );
            }};
        }

        // Lease-checked claims (including both Absent -> Unsettled and Settled -> Unsettled reopen)
        for (st, g) in [(Disp::Absent, 1), (Disp::Settled, 2)] {
            let id = seed_k8s(pool, "restoring", None, node, st).await?;
            set_age(pool, id, 600, Some(-120), None).await?;
            assert_blocked!("claim_user_restore_checked", id, g, |p, id| {
                Ok(
                    rl::claim_user_restore_checked(&p, id, 60, Uuid::now_v7(), 30, None)
                        .await?
                        .is_some(),
                )
            });
        }
        let id = seed_sbx(pool, Sub::Kubernetes, "restoring", None).await?;
        assert_blocked!("claim_markerless_restoring_lease", id, 1, |p, id| {
            Ok(
                rl::claim_markerless_restoring_lease(&p, id, 60, Uuid::now_v7(), 300)
                    .await?
                    .is_some(),
            )
        });
        let id = seed_sbx(pool, Sub::Kubernetes, "suspended", None).await?;
        set_age(pool, id, 600, None, Some("started")).await?;
        assert_blocked!("claim_evacuation_restore_checked", id, 1, |p, id| {
            Ok(
                rl::claim_evacuation_restore_checked(&p, id, 60, 300, Some(Life::Started))
                    .await?
                    .is_some(),
            )
        });
        let id = seed_sbx(pool, Sub::Space, "suspended", None).await?;
        assert_blocked!("direct::claim_restore_lease_checked", id, 1, |p, id| {
            Ok(
                direct::claim_restore_lease_checked(&p, id, 60, Uuid::now_v7())
                    .await?
                    .is_some(),
            )
        });
        let id = seed_sbx(pool, Sub::Space, "restoring", None).await?;
        assert_blocked!("direct::adopt_live_execution", id, 1, |p, id| {
            let mut tx = p.begin().await?;
            let ok = direct::adopt_live_execution(&mut *tx, id, node, Life::Restoring, true, true)
                .await?;
            tx.commit().await?;
            Ok(ok)
        });

        // Sweeps
        let id = seed_sbx(pool, Sub::Kubernetes, "restoring", None).await?;
        assert_blocked!("sweeper::fail_unrestorable_restoring", id, 1, |p, id| {
            Ok(sw::fail_unrestorable_restoring(&p, id, K8S, age).await?)
        });
        let id = seed_sbx(pool, Sub::Kubernetes, "restoring", None).await?;
        set_age(pool, id, 600, Some(-120), None).await?;
        assert_blocked!("sweeper::fail_aged_candidate", id, 1, |p, id| {
            Ok(
                sw::fail_aged_candidate(&p, id, K8S, Life::Restoring, age, FailGuard::Aged)
                    .await?
                    .is_some(),
            )
        });

        // Wake completions
        let id = seed_sbx(pool, Sub::Kubernetes, "restoring", Some(node)).await?;
        assert_blocked!("wake::complete_wake", id, 1, |p, id| {
            Ok(wake::complete_wake(&p, id, true).await?)
        });
        let id = seed_sbx(pool, Sub::Kubernetes, "restoring", Some(node)).await?;
        seed_exec(pool, id, "running", Some("10.0.0.41"), None).await?;
        assert_blocked!("wake::complete_redriven_wake", id, 1, |p, id| {
            Ok(wake::complete_redriven_wake(&p, id).await?)
        });

        // Ingest projections
        let id = seed_sbx(pool, Sub::Kubernetes, "restoring", Some(node)).await?;
        seed_exec(pool, id, "running", Some("10.0.0.42"), None).await?;
        assert_blocked!(
            "ingest::converge_published_restoring_to_started",
            id,
            1,
            |p, id| {
                let mut tx = p.begin().await?;
                let r = ingest::converge_published_restoring_to_started(
                    &mut *tx,
                    node,
                    json!([{"sandbox_id": id.as_uuid(), "published_lifecycle": "started"}]),
                )
                .await?;
                tx.commit().await?;
                Ok(!r.is_empty())
            }
        );
        let id = seed_sbx(pool, Sub::Kubernetes, "restoring", Some(node)).await?;
        assert_blocked!("ingest::converge_published_stopped", id, 1, |p, id| {
            let mut tx = p.begin().await?;
            let r = ingest::converge_published_stopped(
                &mut *tx,
                node,
                json!([{"sandbox_id": id.as_uuid(), "published_lifecycle": "stopped"}]),
            )
            .await?;
            tx.commit().await?;
            Ok(!r.is_empty())
        });
        let id = seed_sbx(pool, Sub::Kubernetes, "restoring", Some(node)).await?;
        let att = SandboxActivationAttemptId::new();
        seed_exec(pool, id, "running", Some("10.0.0.43"), Some((att, true))).await?;
        assert_blocked!("ingest::release_completed_activations", id, 1, |p, id| {
            let mut tx = p.begin().await?;
            let r =
                ingest::release_completed_activations(&mut *tx, node, json!([rel_row(id, att)]))
                    .await?;
            tx.commit().await?;
            Ok(!r.is_empty())
        });
        let id = seed_sbx(pool, Sub::Kubernetes, "restoring", Some(node)).await?;
        assert_blocked!("ingest::mark_published_failed", id, 1, |p, id| {
            let mut tx = p.begin().await?;
            let r = ingest::mark_published_failed(
                &mut *tx,
                node,
                json!([{"sandbox_id": id.as_uuid(), "published_lifecycle": "failed"}]),
            )
            .await?;
            tx.commit().await?;
            Ok(!r.is_empty())
        });

        // Action stamps & drain finalize
        let id = seed_sbx(pool, Sub::Kubernetes, "restoring", Some(node)).await?;
        assert_blocked!("action_stamp::stamp_action_lifecycle", id, 1, |p, id| {
            Ok(stamp::stamp_action_lifecycle(
                &p,
                id,
                ActionStamp::Start(StartSubstrate::ClaimsRestoring),
            )
            .await?)
        });
        let id = seed_sbx(pool, Sub::Kubernetes, "restoring", Some(node)).await?;
        assert_blocked!("action_stamp::stamp_started_after_start", id, 1, |p, id| {
            Ok(stamp::stamp_started_after_start(&p, id, StartSubstrate::ClaimsRestoring).await?)
        });
        let id = seed_sbx(pool, Sub::Kubernetes, "restoring", Some(node)).await?;
        assert_blocked!("drain::finalize_evacuation_restore", id, 1, |p, id| {
            Ok(drain::finalize_evacuation_restore(&p, id, Life::Started).await?)
        });

        // Locking reads & rollback retire
        let id = seed_sbx(pool, Sub::Kubernetes, "restoring", Some(node)).await?;
        assert_blocked!("restore_lease::lock_restore_claim", id, 1, |p, id| {
            let mut tx = p.begin().await?;
            let ok = rl::lock_restore_claim(&mut *tx, id, None).await?;
            tx.rollback().await?;
            Ok(ok)
        });
        let id = seed_sbx(pool, Sub::Kubernetes, "restoring", Some(node)).await?;
        let (_, art) = seed_snap(pool, id, node, "full", "suspend", 10).await?;
        seed_exec(pool, id, "running", Some("10.0.0.44"), None).await?;
        assert_blocked!("lock_suspended_projection_candidates", id, 1, |p, id| {
            let mut tx = p.begin().await?;
            let r = lock_suspended_projection_candidates(
                &mut *tx,
                node,
                json!([sp_row(id, art)]),
                PROJ_BINDS,
            )
            .await?;
            tx.rollback().await?;
            Ok(!r.is_empty())
        });
        let id = seed_sbx(pool, Sub::Kubernetes, "restoring", Some(node)).await?;
        let att = SandboxActivationAttemptId::new();
        seed_exec(pool, id, "running", Some("10.0.0.45"), Some((att, true))).await?;
        assert_blocked!("retire_rolled_back_execution", id, 1, |p, id| {
            Ok(qr::retire_rolled_back_execution(&p, id, 1, "suspended", att).await?)
        });
    }

    // 2. Multi-row locking rollback (raced + sibling) under P-A: sibling still proceeds, raced is excluded.
    let raced = seed_sbx(pool, Sub::Kubernetes, "restoring", Some(node)).await?;
    let sib = seed_sbx(pool, Sub::Kubernetes, "restoring", Some(node)).await?;
    let (a1, a2) = (
        SandboxActivationAttemptId::new(),
        SandboxActivationAttemptId::new(),
    );
    seed_exec(pool, raced, "running", Some("10.0.0.21"), Some((a1, true))).await?;
    seed_exec(pool, sib, "running", Some("10.0.0.22"), Some((a2, true))).await?;
    let mut t1 = pool.begin().await?;
    let pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&mut *t1)
        .await?;
    sqlx::query(sql!("SELECT id FROM sandboxes WHERE id = $1 FOR UPDATE"))
        .bind(raced)
        .fetch_one(&mut *t1)
        .await?;
    let (_, _, d) = new_disp(raced, node, 1);
    assert!(record_dispatch(&mut *t1, &d).await?.is_some());
    let pool2 = pool.clone();
    let waiter = tokio::spawn(async move {
        let mut tx = pool2.begin().await?;
        let locked = qr::lock_activation_rollback_candidates(
            &mut *tx,
            node,
            json!([rb_row(raced, a1), rb_row(sib, a2)]),
            SandboxTransitionReceiptKind::ActivationRollback,
            "stopped",
        )
        .await?;
        let ids: Vec<_> = locked.iter().map(|c| c.sandbox_id).collect();
        tx.rollback().await?;
        Ok::<_, pplx_space_postgres_pool::DbError>(ids)
    });
    wait_blocked(pool, pid, "jsonb_to_recordset").await?;
    t1.commit().await?;
    assert_eq!(tokio::time::timeout(LOCK_WAIT, waiter).await???, vec![sib]);

    // 3. SKIP LOCKED drain queries skip the producer-locked row without blocking and exclude it after commit.
    let dn = seed_draining_node(pool).await?;
    let skip_id = seed_sbx(pool, Sub::Kubernetes, "restoring", Some(dn)).await?;
    let mut t1 = pool.begin().await?;
    sqlx::query(sql!("SELECT id FROM sandboxes WHERE id = $1 FOR UPDATE"))
        .bind(skip_id)
        .fetch_one(&mut *t1)
        .await?;
    let (_, _, d) = new_disp(skip_id, dn, 1);
    assert!(record_dispatch(&mut *t1, &d).await?.is_some());
    assert!(
        tokio::time::timeout(
            LOCK_WAIT,
            drain::abandon_stale_resident_sandboxes(pool, dn, age, &["restoring"])
        )
        .await??
        .is_empty()
    );
    let mut tx_skip = pool.begin().await?;
    assert!(
        tokio::time::timeout(
            LOCK_WAIT,
            drain::lock_failable_residents_on_gone_node(&mut *tx_skip, dn, &["restoring"])
        )
        .await??
        .is_empty()
    );
    tx_skip.rollback().await?;
    t1.commit().await?;
    assert!(
        drain::abandon_stale_resident_sandboxes(pool, dn, age, &["restoring"])
            .await?
            .is_empty()
    );

    // 4. R2 activation check — Settle serialization: holding `sandboxes FOR UPDATE` during `settle`
    //    makes waiting claims defer on rollback and succeed immediately once commit finishes.
    for commit_settle in [false, true] {
        let sid = seed_sbx(pool, Sub::Kubernetes, "restoring", None).await?;
        set_age(pool, sid, 600, Some(-120), None).await?;
        let (op, pre, d) = new_disp(sid, node, 1);
        assert!(record_dispatch(pool, &d).await?.is_some());
        let aid = AttemptId::new(format!("att-{}", sid.as_uuid()))?;
        assert!(record_attempt_id(pool, sid, op, &pre, &aid).await?);
        let row = crate::get(pool, sid).await?.unwrap();
        let mut t1 = pool.begin().await?;
        let pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
            .fetch_one(&mut *t1)
            .await?;
        sqlx::query(sql!("SELECT id FROM sandboxes WHERE id = $1 FOR UPDATE"))
            .bind(sid)
            .fetch_one(&mut *t1)
            .await?;
        let fence = KeepEpochIfSandboxUnchanged {
            attempt_id: &aid,
            lifecycle: row.lifecycle.parse()?,
            sandbox_updated_at: row.updated_at,
        };
        assert_eq!(settle(&mut *t1, sid, op, fence).await?, Some(0));
        let p2 = pool.clone();
        let h = tokio::spawn(async move {
            rl::claim_markerless_restoring_lease(&p2, sid, 60, Uuid::now_v7(), 30).await
        });
        wait_blocked(pool, pid, "pplx_space_sandbox_store").await?;
        if commit_settle {
            t1.commit().await?;
        } else {
            t1.rollback().await?;
        }
        assert_eq!(
            tokio::time::timeout(LOCK_WAIT, h).await???.is_some(),
            commit_settle
        );
    }

    // 5. Mixed-batch lock scoping: rows that become eligible while prelock waits on
    //    another row in the same batch must not be touched by statement 2 (even with
    //    or without an unsettled dispatch), and non-recovering quarantined rows are
    //    not locked by `lock_suspended_projection_candidates`.
    let row_a = seed_sbx(pool, Sub::Kubernetes, "restoring", Some(node)).await?;
    let row_b = seed_sbx(pool, Sub::Kubernetes, "failed", Some(node)).await?;
    let row_c = seed_sbx(pool, Sub::Kubernetes, "failed", Some(node)).await?;
    let mut t_a = pool.begin().await?;
    let pid_a: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&mut *t_a)
        .await?;
    sqlx::query(sql!("SELECT id FROM sandboxes WHERE id = $1 FOR UPDATE"))
        .bind(row_a)
        .fetch_one(&mut *t_a)
        .await?;
    let batch_j = json!([
        {"sandbox_id": row_a.as_uuid(), "published_lifecycle": "stopped"},
        {"sandbox_id": row_b.as_uuid(), "published_lifecycle": "stopped"},
        {"sandbox_id": row_c.as_uuid(), "published_lifecycle": "stopped"},
    ]);
    let p_batch = pool.clone();
    let h_batch = tokio::spawn(async move {
        let mut tx = p_batch.begin().await?;
        let r = ingest::converge_published_stopped(&mut *tx, node, batch_j).await?;
        tx.commit().await?;
        Ok::<_, pplx_space_postgres_pool::DbError>(r)
    });
    wait_blocked(pool, pid_a, "jsonb_to_recordset").await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle = 'started' WHERE id = ANY($1)"
    ))
    .bind(vec![row_b.as_uuid(), row_c.as_uuid()])
    .execute(pool)
    .await?;
    let (_, _, d_c) = new_disp(row_c, node, 1);
    assert!(record_dispatch(pool, &d_c).await?.is_some());
    t_a.commit().await?;
    assert_eq!(
        tokio::time::timeout(LOCK_WAIT, h_batch).await???,
        vec![row_a]
    );
    for untouched in [row_b, row_c] {
        let lc: String = sqlx::query_scalar(sql!("SELECT lifecycle FROM sandboxes WHERE id = $1"))
            .bind(untouched)
            .fetch_one(pool)
            .await?;
        assert_eq!(lc, "started", "row not prelocked in batch was mutated");
    }
    let q_plain = seed_sbx(pool, Sub::Kubernetes, "quarantined", Some(node)).await?;
    let mut tx_q = pool.begin().await?;
    let q_locked = lock_suspended_projection_candidates(
        &mut *tx_q,
        node,
        json!([{"sandbox_id": q_plain.as_uuid(), "published_lifecycle": "suspended"}]),
        PROJ_BINDS,
    )
    .await?;
    assert!(q_locked.is_empty());
    let nowait: Option<i32> = sqlx::query_scalar(sql!(
        "SELECT 1 FROM sandboxes WHERE id = $1 FOR UPDATE NOWAIT"
    ))
    .bind(q_plain)
    .fetch_optional(pool)
    .await?;
    assert_eq!(
        nowait,
        Some(1),
        "non-recovering quarantined row was over-locked"
    );
    tx_q.rollback().await?;

    // 6. CAS preservation (no admission widening): an ineligible committed `suspended`
    //    row with an uncommitted concurrent `suspended -> restoring` claim must make
    //    stale `complete_wake(true)` and `stamp_started_after_start(ClaimsRestoring)`
    //    return `false` immediately without blocking on or overwriting the newer claim.
    let cas_id = seed_sbx(pool, Sub::Kubernetes, "suspended", Some(node)).await?;
    let claim_tok = Uuid::now_v7();
    let mut t_claim = pool.begin().await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle = 'restoring',
         restore_lease_token = $2,
         restore_lease_expires_at = NOW() + INTERVAL '300 seconds'
         WHERE id = $1"
    ))
    .bind(cas_id)
    .bind(claim_tok)
    .execute(&mut *t_claim)
    .await?;
    assert!(
        !tokio::time::timeout(LOCK_WAIT, wake::complete_wake(pool, cas_id, true)).await??,
        "complete_wake(true) must not block on or admit committed suspended row"
    );
    assert!(
        !tokio::time::timeout(
            LOCK_WAIT,
            stamp::stamp_started_after_start(pool, cas_id, StartSubstrate::ClaimsRestoring),
        )
        .await??,
        "stamp_started_after_start must not block on or admit committed suspended row"
    );
    t_claim.commit().await?;
    let (lc_after, tok_after): (String, Option<Uuid>) = sqlx::query_as(sql!(
        "SELECT lifecycle, restore_lease_token FROM sandboxes WHERE id = $1"
    ))
    .bind(cas_id)
    .fetch_one(pool)
    .await?;
    assert_eq!(lc_after, "restoring");
    assert_eq!(tok_after, Some(claim_tok));

    // 7. Mid-scan SKIP LOCKED commit race: pause statement 1 AFTER it takes its
    //    MVCC snapshot and BEFORE LockRows reaches the target row, run a complete
    //    P-A producer commit (lock -> record_dispatch -> commit & unlock), then
    //    resume. Both `abandon_stale_resident_sandboxes` and
    //    `lock_failable_residents_on_gone_node` must see the dispatch (0 bypasses).
    let rls_role = format!("rls_midscan_{}", Uuid::now_v7().simple());
    sqlx::query(sqlx::AssertSqlSafe(sql!(format!(
        "CREATE ROLE {rls_role} NOSUPERUSER NOBYPASSRLS"
    ))))
    .execute(pool)
    .await?;
    let rls_res: TestResult<()> = async {
        sqlx::query(sqlx::AssertSqlSafe(sql!(format!(
            "GRANT SELECT ON public.sandboxes, public.sandbox_runtime_upgrade_dispatches,
                    public.snapshots, public.snapshot_storage_locations,
                    public.sandbox_k8s_executions, public.nodes, public.node_k8s TO {rls_role}"
        ))))
        .execute(pool)
        .await?;
        sqlx::query(sqlx::AssertSqlSafe(sql!(format!(
            "GRANT UPDATE ON public.sandboxes TO {rls_role}"
        ))))
        .execute(pool)
        .await?;
        sqlx::query(sql!(
            "CREATE OR REPLACE FUNCTION rls_midscan_gate(sid uuid, target uuid, gate_key bigint)
             RETURNS boolean LANGUAGE plpgsql VOLATILE AS $$
             BEGIN
                 IF sid = target THEN
                     PERFORM pg_advisory_xact_lock(gate_key);
                 END IF;
                 RETURN TRUE;
             END; $$"
        ))
        .execute(pool)
        .await?;
        sqlx::query(sql!("ALTER TABLE sandboxes ENABLE ROW LEVEL SECURITY"))
            .execute(pool)
            .await?;

        for run_abandon in [true, false] {
            let target = seed_sbx(pool, Sub::Kubernetes, "restoring", Some(dn)).await?;
            set_age(pool, target, 600, None, None).await?;
            let gate_key = (Uuid::now_v7().as_u128() & 0x7FFF_FFFF_FFFF) as i64;
            sqlx::query(sql!("DROP POLICY IF EXISTS midscan_gate ON sandboxes"))
                .execute(pool)
                .await?;
            sqlx::query(sqlx::AssertSqlSafe(sql!(format!(
                "CREATE POLICY midscan_gate ON sandboxes FOR ALL TO {rls_role}
                 USING (rls_midscan_gate(id, '{}'::uuid, {gate_key})) WITH CHECK (true)",
                target.as_uuid()
            ))))
            .execute(pool)
            .await?;
            let mut gate = pool.begin().await?;
            let gate_pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
                .fetch_one(&mut *gate)
                .await?;
            sqlx::query(sql!("SELECT pg_advisory_xact_lock($1)"))
                .bind(gate_key)
                .execute(&mut *gate)
                .await?;
            let p_mid = pool.clone();
            let role_mid = rls_role.clone();
            let h_mid = tokio::spawn(async move {
                let mut tx = p_mid.begin().await?;
                sqlx::query(sqlx::AssertSqlSafe(sql!(format!(
                    "SET LOCAL ROLE {role_mid}"
                ))))
                .execute(&mut *tx)
                .await?;
                let hit = if run_abandon {
                    drain::abandon_stale_resident_sandboxes(&mut *tx, dn, age, &["restoring"])
                        .await?
                        .iter()
                        .any(|(id, _)| *id == target)
                } else {
                    drain::lock_failable_residents_on_gone_node(&mut *tx, dn, &["restoring"])
                        .await?
                        .contains(&target)
                };
                tx.commit().await?;
                Ok::<_, pplx_space_postgres_pool::DbError>(hit)
            });
            wait_blocked(pool, gate_pid, "sandboxes").await?;
            // Complete P-A producer tx while SKIP LOCKED scan is paused mid-scan.
            let mut t_prod = pool.begin().await?;
            sqlx::query(sql!("SELECT id FROM sandboxes WHERE id = $1 FOR UPDATE"))
                .bind(target)
                .fetch_one(&mut *t_prod)
                .await?;
            let (_, _, d_mid) = new_disp(target, dn, 1);
            assert!(record_dispatch(&mut *t_prod, &d_mid).await?.is_some());
            t_prod.commit().await?;
            gate.rollback().await?;
            assert!(
                !tokio::time::timeout(LOCK_WAIT, h_mid).await???,
                "SKIP LOCKED mid-scan commit bypassed dispatch guard (abandon={run_abandon})"
            );
        }
        Ok(())
    }
    .await;
    let mut cleanup_err = None;
    for stmt in [
        "DROP POLICY IF EXISTS midscan_gate ON sandboxes".to_owned(),
        "ALTER TABLE sandboxes DISABLE ROW LEVEL SECURITY".to_owned(),
        "DROP FUNCTION IF EXISTS rls_midscan_gate(uuid, uuid, bigint)".to_owned(),
        format!("DROP OWNED BY {rls_role}"),
        format!("DROP ROLE IF EXISTS {rls_role}"),
    ] {
        if let Err(err) = sqlx::query(sqlx::AssertSqlSafe(sql!(stmt.as_str())))
            .execute(pool)
            .await
            && cleanup_err.is_none()
        {
            cleanup_err = Some(err);
        }
    }
    rls_res?;
    if let Some(err) = cleanup_err {
        return Err(err.into());
    }
    Ok(())
}

fn collect_scans<'a>(node: &'a Value, out: &mut Vec<&'a Value>) {
    if node.get("Relation Name").and_then(Value::as_str)
        == Some("sandbox_runtime_upgrade_dispatches")
    {
        out.push(node);
    }
    if let Some(plans) = node.get("Plans").and_then(Value::as_array) {
        plans.iter().for_each(|c| collect_scans(c, out));
    }
}

async fn capture_guarded(
    conn: &mut PgConnection,
    label: &str,
) -> TestResult<Vec<(String, Vec<String>)>> {
    let rows: Vec<(String, Vec<String>)> = sqlx::query_as(sql!(
        "SELECT statement, parameter_types::text[] FROM pg_prepared_statements
          WHERE NOT from_sql AND strpos(statement, 'sandbox_runtime_upgrade_dispatches') > 0
            AND strpos(statement, 'pg_prepared_statements') = 0 ORDER BY prepare_time ASC"
    ))
    .persistent(false)
    .fetch_all(conn)
    .await?;
    if rows.is_empty() {
        return Err(format!("no guarded statement for {label}").into());
    }
    Ok(rows)
}

async fn verify_pk_plan(
    pool: &PgPool,
    label: &str,
    stmt: &str,
    types: &[String],
    args: &str,
    max_loops: f64,
) -> TestResult<f64> {
    let prep = if types.is_empty() {
        format!("PREPARE q AS {stmt}")
    } else {
        format!("PREPARE q({}) AS {stmt}", types.join(", "))
    };
    let exec = if args.is_empty() {
        "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) EXECUTE q".into()
    } else {
        format!("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) EXECUTE q({args})")
    };
    let mut max_blocks = 0.0_f64;
    for mode in PLAN_CACHE_MODES {
        let mut conn = pool.acquire().await?;
        let mut tx = conn.begin().await?;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "SET LOCAL plan_cache_mode = {mode}"
        )))
        .execute(&mut *tx)
        .await?;
        sqlx::query(sqlx::AssertSqlSafe(prep.as_str()))
            .execute(&mut *tx)
            .await?;
        let raw: Value = sqlx::query_scalar(sqlx::AssertSqlSafe(exec.as_str()))
            .fetch_one(&mut *tx)
            .await?;
        sqlx::query(sql!("DEALLOCATE q")).execute(&mut *tx).await?;
        tx.rollback().await?;

        let root = &raw[0]["Plan"];
        let plan_node: PlanNode = serde_json::from_value(root.clone())?;
        max_blocks = max_blocks.max(plan_node.blocks_touched());
        let mut scans = Vec::new();
        collect_scans(root, &mut scans);
        assert!(
            !scans.is_empty(),
            "{label} ({mode}): missing dispatch scan:{}",
            plan_node.outline()
        );
        for scan in scans {
            let (ntype, idx, cond) = (
                scan["Node Type"].as_str().unwrap_or(""),
                scan["Index Name"].as_str().unwrap_or(""),
                scan["Index Cond"].as_str().unwrap_or(""),
            );
            let loops = scan["Actual Loops"].as_f64().unwrap_or(0.0);
            let rows = scan["Actual Rows"].as_f64().unwrap_or(0.0)
                + scan["Rows Removed by Filter"].as_f64().unwrap_or(0.0);
            assert!(
                matches!(ntype, "Index Scan" | "Index Only Scan")
                    && idx == "sandbox_runtime_upgrade_dispatches_pkey"
                    && cond.contains("sandbox_id"),
                "{label} ({mode}): expected PK probe, got {ntype}/{idx} ({cond}):{}",
                plan_node.outline()
            );
            assert!(
                loops >= 1.0 && loops <= max_loops,
                "{label} ({mode}): expected 1..={max_loops} loops, got {loops}:{}",
                plan_node.outline()
            );
            assert!(
                rows <= 1.0,
                "{label} ({mode}): expected <=1 row/probe, got {rows}"
            );
        }
    }
    Ok(max_blocks)
}

#[tokio::test]
async fn explain_plans_use_pk_probe_per_candidate_in_both_cache_modes() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (pool, node, org) = (
        &db.pool,
        seed_draining_node(&db.pool).await?,
        OrgId::from_uuid(SEED_ORG_ID),
    );

    let p1 = seed_k8s(pool, "suspended", None, node, Disp::Settled).await?;
    set_age(pool, p1, 600, Some(-120), None).await?;
    let p2 = seed_sbx(pool, Sub::Kubernetes, "restoring", Some(node)).await?;
    set_age(pool, p2, 600, Some(-600), None).await?;
    let (p2_snap, p2_art) = seed_snap(pool, p2, node, "full", "suspend", 0).await?;
    let p2_att = SandboxActivationAttemptId::new();
    seed_exec(
        pool,
        p2,
        "running",
        Some("10.0.0.50"),
        Some((p2_att, false)),
    )
    .await?;
    let evac = seed_sbx(pool, Sub::Kubernetes, "suspended", None).await?;
    set_age(pool, evac, 600, None, Some("started")).await?;
    seed_snap(pool, evac, node, "full", "suspend", 900).await?;
    let evac_d = seed_sbx(pool, Sub::Kubernetes, "stopped", None).await?;
    set_age(pool, evac_d, 600, None, Some("stopped")).await?;
    seed_snap(pool, evac_d, node, "disk", "stop", 900).await?;
    let dir = seed_sbx(pool, Sub::Space, "restoring", None).await?;
    set_age(pool, dir, 600, Some(-120), None).await?;
    let f_un = seed_sbx(pool, Sub::Kubernetes, "restoring", Some(node)).await?;
    seed_fence(pool, f_un, Some(Uuid::now_v7()), 5).await?;
    let f_rev = seed_sbx(pool, Sub::Kubernetes, "suspended", None).await?;
    set_age(pool, f_rev, 600, Some(-120), None).await?;
    seed_fence(pool, f_rev, None, 2).await?;
    let rev = seed_sbx(pool, Sub::Kubernetes, "restoring", Some(node)).await?;
    set_age(pool, rev, 600, Some(300), None).await?;
    seed_snap(pool, rev, node, "full", "suspend", 900).await?;
    let unr = seed_sbx(pool, Sub::Kubernetes, "restoring", None).await?;
    set_age(pool, unr, 600, None, None).await?;
    let start_s = seed_sbx(pool, Sub::Kubernetes, "starting", Some(node)).await?;
    set_age(pool, start_s, 600, None, None).await?;
    let susp = seed_sbx(pool, Sub::Kubernetes, "suspending", Some(node)).await?;
    set_age(pool, susp, 600, None, None).await?;
    let pod = seed_sbx(pool, Sub::Kubernetes, "restoring", Some(node)).await?;
    set_age(pool, pod, 600, Some(-120), None).await?;
    seed_snap(pool, pod, node, "full", "suspend", 900).await?;

    let (age, ep, tok) = (
        PositiveDuration::new_panic(Duration::from_secs(60)),
        PositiveDuration::new_panic(Duration::from_secs(120)),
        Uuid::now_v7(),
    );
    let mut cap = pool.acquire().await?;

    // 4x fixture scaling check (400 -> 1,600 unrelated dispatches)
    seed_unrelated(pool, node, 400).await?;
    let (u_p1, u_p2, u_ev, u_ed, u_dir) = (
        p1.as_uuid(),
        p2.as_uuid(),
        evac.as_uuid(),
        evac_d.as_uuid(),
        dir.as_uuid(),
    );
    let (u_fun, u_frev, u_rev, u_unr, u_st, u_susp, u_pod, u_nd) = (
        f_un.as_uuid(),
        f_rev.as_uuid(),
        rev.as_uuid(),
        unr.as_uuid(),
        start_s.as_uuid(),
        susp.as_uuid(),
        pod.as_uuid(),
        node.as_uuid(),
    );
    let p1_args = format!("'{u_p1}', 60, '{tok}', 30, NULL");
    cap.clear_cached_statements().await?;
    let mut tx0 = cap.begin().await?;
    assert!(
        rl::claim_user_restore_checked(&mut tx0, p1, 60, tok, 30, None)
            .await?
            .is_some()
    );
    let (p1_stmt, p1_tys) = capture_guarded(&mut tx0, "p1_small").await?.pop().unwrap();
    tx0.rollback().await?;
    let p1_small = verify_pk_plan(pool, "p1_small", &p1_stmt, &p1_tys, &p1_args, 1.0).await?;
    seed_unrelated(pool, node, 1200).await?;
    let p1_large = verify_pk_plan(pool, "p1_large", &p1_stmt, &p1_tys, &p1_args, 1.0).await?;
    assert!(
        p1_large <= p1_small * 2.0 + 16.0,
        "buffer work grew: 400={p1_small}, 1600={p1_large}"
    );

    macro_rules! check {
        ($lbl:expr; $max:expr; $args:expr; $tx:ident => $ok:expr) => {{
            cap.clear_cached_statements().await?;
            let mut $tx = cap.begin().await?;
            assert!($ok, "{} returned no candidate", $lbl);
            let (s, t) = capture_guarded(&mut $tx, $lbl)
                .await?
                .into_iter()
                .last()
                .unwrap();
            $tx.rollback().await?;
            verify_pk_plan(pool, $lbl, &s, &t, $args, $max).await?;
        }};
    }

    let (rb_j, sp_j) = (json!([rb_row(p2, p2_att)]), json!([sp_row(p2, p2_art)]));
    let st_j = json!([{"sandbox_id": u_p2, "published_lifecycle": "started"}]);
    let so_j = json!([{"sandbox_id": u_p2, "published_lifecycle": "stopped"}]);
    let (rl_j, fl_j) = (
        json!([rel_row(p2, p2_att)]),
        json!([{"sandbox_id": u_p2, "published_lifecycle": "failed"}]),
    );
    let sp_args = format!(
        "'{u_nd}', '{sp_j}', '{}', '{}', '{}', '{}', ARRAY['{u_p2}']::uuid[]",
        PROJ_BINDS.recovery_receipt_kind.as_str(),
        PROJ_BINDS.quarantine_source.as_str(),
        PROJ_BINDS.exact_policy.as_str(),
        PROJ_BINDS.exact_or_pre_quarantine_policy.as_str(),
    );
    let fin_args = format!(
        "ARRAY['{u_p2}']::uuid[], ARRAY[FALSE], ARRAY['{}']::uuid[], ARRAY['full'], ARRAY['suspend'], ARRAY[1]::bigint[], ARRAY['uid-1'], ARRAY[FALSE], ARRAY['{}']::uuid[]",
        p2_art.as_uuid(),
        p2_art.as_uuid(),
    );

    check!("claim_user_restore_checked"; 1.0; &p1_args; tx => rl::claim_user_restore_checked(&mut tx, p1, 60, tok, 30, None).await?.is_some());
    check!("claim_markerless_restoring_lease"; 1.0; &format!("'{u_p2}', 60, '{tok}', 30"); tx => rl::claim_markerless_restoring_lease(&mut *tx, p2, 60, tok, 30).await?.is_some());
    check!("claim_evacuation_restore_checked"; 1.0; &format!("'{u_ev}', 60, NULL, 30, 'started'"); tx => rl::claim_evacuation_restore_checked(&mut tx, evac, 60, 30, Some(Life::Started)).await?.is_some());
    check!("lock_restore_claim"; 1.0; &format!("'{u_p2}'"); tx => rl::lock_restore_claim(&mut *tx, p2, None).await?);
    check!("evacuation_restores::pending(true)"; 16.0; ""; tx => !er::pending(&mut *tx, true).await?.is_empty());
    check!("evacuation_restores::pending(false)"; 16.0; ""; tx => !er::pending(&mut *tx, false).await?.is_empty());
    check!("evacuation_restores::restore_eligible(snap)"; 1.0; &format!("'{u_ev}'"); tx => er::restore_eligible(&mut *tx, evac, Life::Started).await? == Some(true));
    check!("evacuation_restores::restore_eligible(disk)"; 1.0; &format!("'{u_ed}'"); tx => er::restore_eligible(&mut *tx, evac_d, Life::Stopped).await? == Some(true));
    check!("action_stamp::stamp_action_lifecycle"; 1.0; &format!("'started', '{u_p2}', ARRAY['restoring']::text[]"); tx => stamp::stamp_action_lifecycle(&mut *tx, p2, ActionStamp::Start(StartSubstrate::ClaimsRestoring)).await?);
    check!("action_stamp::stamp_started_after_start"; 1.0; &format!("'{u_p2}', ARRAY['restoring']::text[]"); tx => stamp::stamp_started_after_start(&mut *tx, p2, StartSubstrate::ClaimsRestoring).await?);
    check!("direct::claim_restore_lease_checked"; 1.0; &format!("'{u_dir}', 60, '{tok}'"); tx => direct::claim_restore_lease_checked(&mut tx, dir, 60, tok).await?.is_some());
    check!("direct::adopt_live_execution"; 1.0; &format!("'{u_dir}', '{u_nd}', 'restoring', TRUE, TRUE, 'space'"); tx => direct::adopt_live_execution(&mut *tx, dir, node, Life::Restoring, true, true).await?);
    check!("take_over_unsent_user_restore"; 1.0; &format!("'{u_fun}'"); tx => rdf::take_over_unsent_user_restore(&mut *tx, f_un, 60, tok).await?.is_some());
    check!("take_over_reverted_user_restore"; 1.0; &format!("'{u_frev}', '{tok}', 60.0"); tx => rdf::take_over_reverted_user_restore(&mut *tx, f_rev, 60, tok, 60).await?.is_some());
    check!("sweeper::list_aged_transient(restoring+overdue)"; 16.0; &format!("'{K8S}', 'restoring', 60, 100, '{K8S}', 120"); tx => !sw::list_aged_transient(&mut *tx, K8S, Life::Restoring, age, 100, Some(ep)).await?.is_empty());
    check!("sweeper::list_aged_transient(starting)"; 16.0; &format!("'{K8S}', 'starting', 60, 100, '{K8S}', NULL"); tx => !sw::list_aged_transient(&mut *tx, K8S, Life::Starting, age, 100, None).await?.is_empty());
    check!("sweeper::list_aged_transient(suspending)"; 16.0; &format!("'{K8S}', 'suspending', 60, 100, '{K8S}', NULL"); tx => !sw::list_aged_transient(&mut *tx, K8S, Life::Suspending, age, 100, None).await?.is_empty());
    check!("sweeper::fail_aged_candidate(restoring)"; 1.0; &format!("'{K8S}', 'restoring', 60, '{u_p2}'"); tx => sw::fail_aged_candidate(&mut *tx, p2, K8S, Life::Restoring, age, FailGuard::Aged).await?.is_some());
    check!("sweeper::fail_aged_candidate(starting)"; 1.0; &format!("'{K8S}', 'starting', 60, '{u_st}'"); tx => sw::fail_aged_candidate(&mut *tx, start_s, K8S, Life::Starting, age, FailGuard::Aged).await?.is_some());
    check!("sweeper::fail_aged_candidate(suspending)"; 1.0; &format!("'{K8S}', 'suspending', 60, '{u_susp}'"); tx => sw::fail_aged_candidate(&mut *tx, susp, K8S, Life::Suspending, age, FailGuard::NoPendingReceipt).await?.is_some());
    check!("sweeper::revert_to_suspended"; 1.0; &format!("'{K8S}', 'restoring', 60, '{u_rev}', 120, '{K8S}'"); tx => sw::revert_to_suspended(&mut *tx, rev, K8S, Life::Restoring, age, Some(ep)).await?.is_some());
    check!("sweeper::revert_to_suspended_lifecycle_only"; 1.0; &format!("'{K8S}', 'restoring', 60, '{u_rev}', 120, '{K8S}'"); tx => sw::revert_to_suspended_lifecycle_only(&mut *tx, rev, K8S, Life::Restoring, age, Some(ep)).await?.is_some());
    check!("sweeper::converge_restoring"; 1.0; &format!("'{K8S}', 60, '{u_p2}', 'started', '{K8S}'"); tx => sw::converge_restoring(&mut *tx, p2, K8S, Life::Started, age).await?);
    check!("sweeper::list_unrestorable_restoring"; 16.0; &format!("'{K8S}', 60, 100, '{K8S}'"); tx => !sw::list_unrestorable_restoring(&mut *tx, K8S, age, 100).await?.is_empty());
    check!("sweeper::fail_unrestorable_restoring"; 1.0; &format!("'{K8S}', 60, '{u_unr}', '{K8S}'"); tx => sw::fail_unrestorable_restoring(&mut *tx, unr, K8S, age).await?);
    check!("sweeper::restoring_unrestorable"; 1.0; &format!("'{u_unr}', 60, '{SEED_ORG_ID}', '{K8S}'"); tx => sw::restoring_unrestorable(&mut *tx, org, unr, age).await?);
    check!("drain::finalize_evacuation_restore"; 1.0; &format!("'{u_p2}', 'started'"); tx => drain::finalize_evacuation_restore(&mut *tx, p2, Life::Started).await?);
    check!("drain::abandon_stale_resident_sandboxes"; 1.0; &format!("'{u_nd}', 60, ARRAY['restoring']::text[], ARRAY['{u_p2}']::uuid[]"); tx => !drain::abandon_stale_resident_sandboxes(&mut *tx, node, age, &["restoring"]).await?.is_empty());
    check!("drain::lock_failable_residents_on_gone_node"; 1.0; &format!("'{u_nd}', ARRAY['restoring']::text[], '{K8S}', ARRAY['{u_p2}']::uuid[]"); tx => !drain::lock_failable_residents_on_gone_node(&mut *tx, node, &["restoring"]).await?.is_empty());
    check!("drain::fail_resident_sandboxes_on_gone_node"; 1.0; &format!("'{u_nd}', ARRAY['restoring']::text[], '{NODE_UID}', ARRAY['{u_rev}']::uuid[], 60, 'draining', '{K8S}', ARRAY[]::uuid[]"); tx => !drain::fail_resident_sandboxes_on_gone_node(&mut *tx, node, "draining", &["restoring"], Some(NODE_UID), &[rev], Duration::from_secs(60)).await?.is_empty());
    check!("pod_tracking::recover_markerless"; 1.0; &format!("'{u_pod}'"); tx => { pod_tracking::recover_markerless_restoring_after_execution_cleanup(&mut *tx, pod).await?; true });
    check!("lock_activation_rollback_candidates"; 1.0; &format!("'{u_nd}', '{rb_j}', 'activation_rollback', 'stopped', ARRAY['{u_p2}']::uuid[]"); tx => !qr::lock_activation_rollback_candidates(&mut *tx, node, rb_j.clone(), SandboxTransitionReceiptKind::ActivationRollback, "stopped").await?.is_empty());
    check!("retire_rolled_back_execution"; 1.0; &format!("'{u_p2}', 1, 'suspended', '{}'", p2_att.as_uuid()); tx => qr::retire_rolled_back_execution(&mut *tx, p2, 1, "suspended", p2_att).await?);

    // Both guarded statements of converge_activation_rollback(Suspended): locking read + UPDATE
    cap.clear_cached_statements().await?;
    let mut tx_rb = cap.begin().await?;
    assert!(
        q::converge_activation_rollback(&mut *tx_rb, node, p2, TargetLc::Suspended, true).await?
    );
    let rb_stmts = capture_guarded(&mut tx_rb, "converge_activation_rollback(Suspended)").await?;
    tx_rb.rollback().await?;
    assert_eq!(rb_stmts.len(), 2, "expected locking read + UPDATE");
    verify_pk_plan(
        pool,
        "converge_activation_rollback(lock)",
        &rb_stmts[0].0,
        &rb_stmts[0].1,
        &format!("'{u_p2}', '{u_nd}'"),
        1.0,
    )
    .await?;
    verify_pk_plan(
        pool,
        "converge_activation_rollback(update)",
        &rb_stmts[1].0,
        &rb_stmts[1].1,
        &format!("'{u_p2}', '{u_nd}', 'suspended', TRUE, FALSE"),
        1.0,
    )
    .await?;

    check!("lock_suspended_projection_candidates"; 1.0; &sp_args; tx => !lock_suspended_projection_candidates(&mut *tx, node, sp_j.clone(), PROJ_BINDS).await?.is_empty());
    check!("ready_suspend_projection::lock_candidates"; 1.0; &format!("'{}'", p2_snap.as_uuid()); tx => !rsp::lock_candidates(&mut *tx, p2_snap).await?.is_empty());
    check!("ingest::finalize_suspended_with_captures"; 1.0; &fin_args; tx => !ingest::finalize_suspended_with_captures(&mut *tx, &[suspend_cand(p2, p2_art)]).await?.is_empty());
    check!("ingest::converge_published_restoring_to_started"; 1.0; &format!("'{u_nd}', '{st_j}', 'activation_completed', '{K8S}', ARRAY['{u_p2}']::uuid[]"); tx => !ingest::converge_published_restoring_to_started(&mut *tx, node, st_j.clone()).await?.is_empty());
    check!("ingest::converge_published_stopped"; 1.0; &format!("'{u_nd}', '{so_j}', ARRAY['{u_p2}']::uuid[]"); tx => !ingest::converge_published_stopped(&mut *tx, node, so_j.clone()).await?.is_empty());
    check!("ingest::release_completed_activations"; 1.0; &format!("'{u_nd}', '{rl_j}', 'activation_completed', ARRAY['{u_p2}']::uuid[]"); tx => !ingest::release_completed_activations(&mut *tx, node, rl_j.clone()).await?.is_empty());
    check!("ingest::mark_published_failed"; 1.0; &format!("'{u_nd}', '{fl_j}', '{K8S}', ARRAY['{u_p2}']::uuid[]"); tx => !ingest::mark_published_failed(&mut *tx, node, fl_j.clone()).await?.is_empty());
    check!("wake::complete_wake"; 1.0; &format!("'{u_p2}', TRUE"); tx => wake::complete_wake(&mut *tx, p2, true).await?);
    check!("wake::complete_redriven_wake"; 1.0; &format!("'{u_p2}', '{K8S}'"); tx => wake::complete_redriven_wake(&mut *tx, p2).await?);
    Ok(())
}
