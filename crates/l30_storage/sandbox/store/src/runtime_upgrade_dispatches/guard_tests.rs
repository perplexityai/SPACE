//! Regression, concurrency, and EXPLAIN plan tests for the R1 unsettled
//! `sandbox_runtime_upgrade_dispatches` guard across restore claims, sweeps,
//! rollback, suspended projection, and published/wake completion paths.

use std::time::Duration;

use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::{
    SEED_ORG_ID, SEED_USER_ID,
    plan::{PLAN_CACHE_MODES, PlanNode},
    try_pg_test_db, try_pg_test_db_with_max_connections,
};
use pplx_space_durations::PositiveDuration;
use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_k8s_ids::PodUid;
use pplx_space_node_model::SubstrateKind;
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
    direct, drain, evacuation_restores,
    ingest::{
        self, PublishedExecutionIdentity, PublishedSuspendArtifact,
        SuspendedCaptureFinalizationCandidate,
    },
    k8s_executions::quarantine_rollback as qr,
    pod_tracking, published_quarantine_candidates as pqc, quarantine as q,
    quarantine_publication::{SuspendedProjectionBinds, lock_suspended_projection_candidates},
    ready_suspend_projection, restore_dispatch_fence as rdf, restore_lease as rl,
    sweeper::{self as sw, FailGuard},
    wake,
};

const LOCK_WAIT_TIMEOUT: Duration = Duration::from_secs(5);
const K8S: &str = "k8s";
const PROJECTION_BINDS: SuspendedProjectionBinds = SuspendedProjectionBinds {
    recovery_receipt_kind: SandboxTransitionReceiptKind::QuarantineRecovery,
    quarantine_source: SandboxQuarantineSource::SbxManager,
    exact_policy: SandboxQuarantineRecoveryPolicy::ExactSuspendArtifact,
    exact_or_pre_quarantine_policy:
        SandboxQuarantineRecoveryPolicy::ExactOrPreQuarantineSuspendArtifact,
};

#[derive(Clone, Copy)]
enum DispatchState {
    Absent,
    Unsettled,
    Settled,
}

impl DispatchState {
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

fn new_dispatch(id: SandboxId, node: NodeId, gen_num: i64) -> (Uuid, AttemptId, NewDispatch) {
    let (op, pre) = (Uuid::now_v7(), AttemptId::pre_create(Uuid::now_v7()));
    let d = NewDispatch::pod(
        (id, op, pre.clone()),
        (node, Some(ExecutionGeneration::new(gen_num).unwrap())),
        (TargetState::Started, env_ref('a'), Some(SnapshotId::new())),
        0,
    );
    (op, pre, d)
}

async fn apply_dispatch(
    pool: &PgPool,
    id: SandboxId,
    node: NodeId,
    st: DispatchState,
) -> TestResult {
    if matches!(st, DispatchState::Absent) {
        return Ok(());
    }
    let (op, pre, d) = new_dispatch(id, node, 1);
    let aid = AttemptId::new(format!("att-{}", id.as_uuid()))?;
    assert!(record_dispatch(pool, &d).await?.is_some());
    assert!(record_attempt_id(pool, id, op, &pre, &aid).await?);
    if matches!(st, DispatchState::Settled) {
        let row = crate::get(pool, id).await?.unwrap();
        let fence = KeepEpochIfSandboxUnchanged {
            attempt_id: &aid,
            lifecycle: row.lifecycle.parse()?,
            sandbox_updated_at: row.updated_at,
        };
        assert_eq!(settle(pool, id, op, fence).await?, Some(0));
    }
    Ok(())
}

async fn seed_sbx(
    pool: &PgPool,
    sub: SubstrateKind,
    lc: &str,
    node: Option<NodeId>,
) -> TestResult<SandboxId> {
    let id = SandboxId::new();
    let pl = if node.is_some() {
        "on_node"
    } else {
        "unplaced"
    };
    sqlx::query(sql!(
        "INSERT INTO sandboxes (
             id, user_id, org_id, managed_by, lifecycle, placement, active_node_id, target_node_id,
             placement_changed_at, lifecycle_changed_at, network_policy_generation
         ) VALUES ($1, $2, $3, $4, $5, $6, $7, $7, NOW() - INTERVAL '2 hours', NOW() - INTERVAL '2 hours', 1)"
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
    Ok(id)
}

async fn set_age(
    pool: &PgPool,
    id: SandboxId,
    lc_age: i64,
    lease_off: Option<i64>,
    evac: Option<&str>,
) -> TestResult {
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET lifecycle_changed_at = NOW() - make_interval(secs => $2::BIGINT),
                restore_lease_token = CASE WHEN $3::BIGINT IS NULL THEN NULL ELSE COALESCE(restore_lease_token, gen_random_uuid()) END,
                restore_lease_expires_at = CASE WHEN $3::BIGINT IS NULL THEN NULL ELSE NOW() + make_interval(secs => $3::BIGINT) END,
                evacuation_restore_target = $4
          WHERE id = $1"
    ))
    .bind(id)
    .bind(lc_age)
    .bind(lease_off)
    .bind(evac)
    .execute(pool)
    .await?;
    Ok(())
}

async fn seed_snap(
    pool: &PgPool,
    id: SandboxId,
    node: NodeId,
    kind: &str,
    origin: &str,
    age_secs: i64,
) -> TestResult<(SnapshotId, LocalArtifactId)> {
    let (snap, art) = (SnapshotId::new(), LocalArtifactId::new());
    sqlx::query(sql!(
        "INSERT INTO snapshots (
             id, sandbox_id, org_id, type, state, timestamp, source_node_id,
             local_artifact_id, artifact_kind, artifact_origin, generation
         ) VALUES ($1, $2, $3, $4, 'ready', NOW() - make_interval(secs => $7::BIGINT), $8, $5, $4, $6, 1)"
    ))
    .bind(snap)
    .bind(id)
    .bind(SEED_ORG_ID)
    .bind(kind)
    .bind(art)
    .bind(origin)
    .bind(age_secs)
    .bind(node)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string, org_id) VALUES ($1, $2, $3)"
    ))
    .bind(snap)
    .bind(format!("s3://test-bucket/{}", snap.as_uuid()))
    .bind(SEED_ORG_ID)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET current_local_artifact_id = $2, current_local_artifact_kind = $3, current_local_artifact_origin = $4 WHERE id = $1"
    ))
    .bind(id)
    .bind(art)
    .bind(kind)
    .bind(origin)
    .execute(pool)
    .await?;
    Ok((snap, art))
}

async fn seed_exec(
    pool: &PgPool,
    id: SandboxId,
    state: &str,
    ip: Option<&str>,
    attempt: Option<(SandboxActivationAttemptId, bool)>,
) -> TestResult {
    let (att, target, att_secs) = match attempt {
        Some((a, live)) => (
            Some(a),
            Some("started"),
            Some(if live { 300_i64 } else { -3600 }),
        ),
        None => (None, None, None),
    };
    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions (
             sandbox_id, generation, pod_name, pod_namespace, pod_uid, active, state, pod_ip,
             route_activation_id, activation_attempt_id, activation_attempt_target_state,
             activation_attempt_expires_at, updated_at
         ) VALUES (
             $1, 1, $8, 'ns', 'uid-1', TRUE, $2, $3::inet, $4, $5, $6,
             CASE WHEN $7::BIGINT IS NULL THEN NULL ELSE NOW() + make_interval(secs => $7::BIGINT) END,
             NOW() - INTERVAL '1 hour'
         )"
    ))
    .bind(id)
    .bind(state)
    .bind(ip)
    .bind(att.map(|_| Uuid::now_v7()))
    .bind(att)
    .bind(target)
    .bind(att_secs)
    .bind(format!("pod-{}", id.as_uuid()))
    .execute(pool)
    .await?;
    Ok(())
}

async fn seed_fence(
    pool: &PgPool,
    id: SandboxId,
    lease_tok: Option<Uuid>,
    mins: i64,
) -> TestResult {
    let f_tok = lease_tok.unwrap_or_else(Uuid::now_v7);
    if let Some(tok) = lease_tok {
        sqlx::query(sql!(
            "UPDATE sandboxes SET restore_lease_token = $2, restore_lease_expires_at = NOW() + INTERVAL '5 minutes' WHERE id = $1"
        ))
        .bind(id)
        .bind(tok)
        .execute(pool)
        .await?;
    }
    seed_exec(pool, id, "creating", None, None).await?;
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET restore_dispatch_fence_token = $2,
                restore_dispatch_fence_expires_at = NOW() - make_interval(mins => $3::INT)
          WHERE sandbox_id = $1 AND active"
    ))
    .bind(id)
    .bind(f_tok)
    .bind(mins as i32)
    .execute(pool)
    .await?;
    Ok(())
}

fn rb_row(id: SandboxId, att: SandboxActivationAttemptId) -> Value {
    json!({
        "sandbox_id": id.as_uuid(),
        "published_lifecycle": "suspended",
        "transition_receipt_id": Uuid::now_v7(),
        "transition_receipt_kind": "activation_rollback",
        "transition_receipt_target_state": "suspended",
        "transition_receipt_execution_generation": 1,
        "transition_receipt_reason_code": "restore_failed",
        "transition_receipt_activation_attempt_id": att.as_uuid(),
    })
}

fn sp_row(id: SandboxId, art: LocalArtifactId) -> Value {
    json!({
        "sandbox_id": id.as_uuid(),
        "published_lifecycle": "suspended",
        "current_local_artifact_id": art.as_uuid(),
        "current_local_artifact_kind": "full",
        "current_local_artifact_origin": "suspend",
        "execution_generation": 1,
        "pod_uid": "uid-1",
        "pod_uid_was_missing": false,
    })
}

fn rel_row(id: SandboxId, att: SandboxActivationAttemptId) -> Value {
    json!({
        "sandbox_id": id.as_uuid(),
        "published_lifecycle": "started",
        "transition_receipt_kind": "activation_completed",
        "transition_receipt_target_state": "started",
        "transition_receipt_execution_generation": 1,
        "transition_receipt_activation_attempt_id": att.as_uuid(),
    })
}

fn suspend_candidate(id: SandboxId, art: LocalArtifactId) -> SuspendedCaptureFinalizationCandidate {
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

async fn wait_for_blocked_by(pool: &PgPool, holder_pid: i32, fragment: &str) -> TestResult {
    let deadline = tokio::time::Instant::now() + LOCK_WAIT_TIMEOUT;
    loop {
        let blocked: bool = sqlx::query_scalar(sql!(
            "SELECT EXISTS (
                 SELECT 1 FROM pg_stat_activity
                  WHERE state = 'active' AND $1 = ANY(pg_blocking_pids(pid)) AND strpos(query, $2) > 0
             )"
        ))
        .bind(holder_pid)
        .bind(fragment)
        .fetch_one(pool)
        .await?;
        if blocked {
            return Ok(());
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for query containing {fragment:?} to block on pid {holder_pid}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn restore_claims_evacuation_direct_and_fences_respect_unsettled_dispatch() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = NodeId::new();
    insert_ready_worker_node(pool, node).await?;

    for st in DispatchState::ALL {
        let allow = st.allows();

        // P1: claim_user_restore_checked on both suspended and expired-lease restoring rows
        for lc in ["suspended", "restoring"] {
            let id = seed_sbx(pool, SubstrateKind::Kubernetes, lc, None).await?;
            set_age(pool, id, 600, Some(-120), None).await?;
            apply_dispatch(pool, id, node, st).await?;
            let claimed =
                rl::claim_user_restore_checked(pool, id, 60, Uuid::now_v7(), 30, None).await?;
            assert_eq!(claimed.is_some(), allow);
        }

        // P2: claim_markerless_restoring_lease
        let p2 = seed_sbx(pool, SubstrateKind::Kubernetes, "restoring", None).await?;
        set_age(pool, p2, 600, Some(-120), None).await?;
        apply_dispatch(pool, p2, node, st).await?;
        let r = rl::claim_markerless_restoring_lease(pool, p2, 60, Uuid::now_v7(), 30).await?;
        assert_eq!(r.is_some(), allow);

        // Evacuation pending / restore_eligible (full + disk) / claim_evacuation_restore_checked
        for (lc, kind, origin, tgt) in [
            ("suspended", "full", "suspend", Life::Started),
            ("stopped", "disk", "stop", Life::Stopped),
        ] {
            let ev = seed_sbx(pool, SubstrateKind::Kubernetes, lc, None).await?;
            set_age(pool, ev, 600, None, Some(tgt.as_str())).await?;
            seed_snap(pool, ev, node, kind, origin, 900).await?;
            apply_dispatch(pool, ev, node, st).await?;
            assert_eq!(
                evacuation_restores::pending(pool, tgt == Life::Started)
                    .await?
                    .iter()
                    .any(|r| r.id == ev),
                allow
            );
            assert_eq!(
                evacuation_restores::restore_eligible(pool, ev, tgt).await?,
                Some(allow)
            );
            if tgt == Life::Started {
                let c = rl::claim_evacuation_restore_checked(pool, ev, 60, 30, Some(tgt)).await?;
                assert_eq!(c.is_some(), allow);
            }
        }

        // Direct claim_restore_lease_checked & adopt_live_execution
        let dc = seed_sbx(pool, SubstrateKind::Space, "restoring", None).await?;
        set_age(pool, dc, 600, Some(-120), None).await?;
        apply_dispatch(pool, dc, node, st).await?;
        assert_eq!(
            direct::claim_restore_lease_checked(pool, dc, 60, Uuid::now_v7())
                .await?
                .is_some(),
            allow
        );
        let da = seed_sbx(pool, SubstrateKind::Space, "restoring", None).await?;
        apply_dispatch(pool, da, node, st).await?;
        let mut tx = pool.begin().await?;
        assert_eq!(
            direct::adopt_live_execution(&mut *tx, da, node, Life::Restoring, true, true).await?,
            allow
        );
        tx.commit().await?;

        // Restore-dispatch fence takeovers: unsent & reverted
        let f_un = seed_sbx(pool, SubstrateKind::Kubernetes, "restoring", Some(node)).await?;
        seed_fence(pool, f_un, Some(Uuid::now_v7()), 5).await?;
        apply_dispatch(pool, f_un, node, st).await?;
        let mut tx = pool.begin().await?;
        let r = rdf::take_over_unsent_user_restore(&mut *tx, f_un, 60, Uuid::now_v7()).await?;
        assert_eq!(r.is_some(), allow);
        tx.commit().await?;

        let f_rev = seed_sbx(pool, SubstrateKind::Kubernetes, "suspended", None).await?;
        set_age(pool, f_rev, 600, Some(-120), None).await?;
        seed_fence(pool, f_rev, None, 2).await?;
        apply_dispatch(pool, f_rev, node, st).await?;
        let mut tx = pool.begin().await?;
        let r =
            rdf::take_over_reverted_user_restore(&mut *tx, f_rev, 60, Uuid::now_v7(), 60).await?;
        assert_eq!(r.is_some(), allow);
        tx.commit().await?;
    }
    Ok(())
}

#[tokio::test]
async fn sweeper_drain_and_pod_cleanup_respect_unsettled_dispatch() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = NodeId::new();
    insert_ready_worker_node(pool, node).await?;
    sqlx::query(sql!(
        "UPDATE nodes SET drain_phase = 'draining', drain_engine = NULL WHERE id = $1"
    ))
    .bind(node)
    .execute(pool)
    .await?;
    let age = PositiveDuration::new_panic(Duration::from_secs(60));
    let ep = PositiveDuration::new_panic(Duration::from_secs(120));

    for st in DispatchState::ALL {
        let allow = st.allows();

        // Overdue restoring episode: live lease overridden by overdue deadline, blocked by dispatch
        let ov = seed_sbx(pool, SubstrateKind::Kubernetes, "restoring", Some(node)).await?;
        set_age(pool, ov, 600, Some(300), None).await?;
        seed_snap(pool, ov, node, "full", "suspend", 900).await?;
        apply_dispatch(pool, ov, node, st).await?;
        let listed =
            sw::list_aged_transient(pool, K8S, Life::Restoring, age, 100, Some(ep)).await?;
        assert_eq!(listed.iter().any(|r| r.id == ov), allow);

        let aged_r = seed_sbx(pool, SubstrateKind::Kubernetes, "restoring", Some(node)).await?;
        set_age(pool, aged_r, 600, Some(-600), None).await?;
        apply_dispatch(pool, aged_r, node, st).await?;
        let mut tx = pool.begin().await?;
        let r =
            sw::fail_aged_candidate(&mut *tx, aged_r, K8S, Life::Restoring, age, FailGuard::Aged)
                .await?;
        assert_eq!(r.is_some(), allow);
        tx.commit().await?;

        let susp = seed_sbx(pool, SubstrateKind::Kubernetes, "suspending", Some(node)).await?;
        set_age(pool, susp, 600, None, None).await?;
        apply_dispatch(pool, susp, node, st).await?;
        let ls = sw::list_aged_transient(pool, K8S, Life::Suspending, age, 100, None).await?;
        assert_eq!(ls.iter().any(|r| r.id == susp), allow);
        let mut tx = pool.begin().await?;
        let r = sw::fail_aged_candidate(
            &mut *tx,
            susp,
            K8S,
            Life::Suspending,
            age,
            FailGuard::NoPendingReceipt,
        )
        .await?;
        assert_eq!(r.is_some(), allow);
        tx.commit().await?;

        for lc_only in [false, true] {
            let rev = seed_sbx(pool, SubstrateKind::Kubernetes, "restoring", Some(node)).await?;
            set_age(pool, rev, 600, Some(300), None).await?;
            seed_snap(pool, rev, node, "full", "suspend", 900).await?;
            apply_dispatch(pool, rev, node, st).await?;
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

        let conv = seed_sbx(pool, SubstrateKind::Kubernetes, "restoring", Some(node)).await?;
        set_age(pool, conv, 600, Some(-600), None).await?;
        seed_exec(pool, conv, "running", Some("10.0.0.5"), None).await?;
        apply_dispatch(pool, conv, node, st).await?;
        let mut tx = pool.begin().await?;
        assert_eq!(
            sw::converge_restoring(&mut *tx, conv, K8S, Life::Started, age).await?,
            allow
        );
        tx.commit().await?;

        let unrest = seed_sbx(pool, SubstrateKind::Kubernetes, "restoring", None).await?;
        set_age(pool, unrest, 600, None, None).await?;
        apply_dispatch(pool, unrest, node, st).await?;
        assert_eq!(
            sw::list_unrestorable_restoring(pool, K8S, age, 100)
                .await?
                .iter()
                .any(|r| r.id == unrest),
            allow
        );
        assert_eq!(
            sw::fail_unrestorable_restoring(pool, unrest, K8S, age).await?,
            allow
        );

        let dr = seed_sbx(pool, SubstrateKind::Kubernetes, "restoring", Some(node)).await?;
        set_age(pool, dr, 600, None, None).await?;
        apply_dispatch(pool, dr, node, st).await?;
        assert_eq!(
            drain::abandon_stale_resident_sandboxes(pool, node, age, &["restoring"])
                .await?
                .iter()
                .any(|(id, _)| *id == dr),
            allow
        );

        let pod = seed_sbx(pool, SubstrateKind::Kubernetes, "restoring", Some(node)).await?;
        set_age(pool, pod, 600, Some(-120), None).await?;
        seed_snap(pool, pod, node, "full", "suspend", 900).await?;
        apply_dispatch(pool, pod, node, st).await?;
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
    let pool = &db.pool;
    let node = NodeId::new();
    insert_ready_worker_node(pool, node).await?;

    for st in DispatchState::ALL {
        let allow = st.allows();

        let rb = seed_sbx(pool, SubstrateKind::Kubernetes, "restoring", Some(node)).await?;
        let att = SandboxActivationAttemptId::new();
        seed_exec(pool, rb, "running", Some("10.0.0.6"), Some((att, true))).await?;
        apply_dispatch(pool, rb, node, st).await?;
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
            q::converge_activation_rollback(&mut *tx, node, rb, TargetLc::Suspended, true).await?,
            allow
        );
        tx.commit().await?;

        let sp = seed_sbx(pool, SubstrateKind::Kubernetes, "restoring", Some(node)).await?;
        let (snap_id, art_id) = seed_snap(pool, sp, node, "full", "suspend", 0).await?;
        seed_exec(pool, sp, "running", Some("10.0.0.7"), None).await?;
        apply_dispatch(pool, sp, node, st).await?;
        let mut tx = pool.begin().await?;
        let sp_locked = lock_suspended_projection_candidates(
            &mut *tx,
            node,
            json!([sp_row(sp, art_id)]),
            PROJECTION_BINDS,
        )
        .await?;
        assert_eq!(sp_locked.iter().any(|r| r.0 == sp), allow);
        let ready = ready_suspend_projection::lock_candidates(&mut *tx, snap_id).await?;
        assert_eq!(ready.iter().any(|r| r.sandbox_id == sp), allow);
        let fin =
            ingest::finalize_suspended_with_captures(&mut *tx, &[suspend_candidate(sp, art_id)])
                .await?;
        assert_eq!(fin.iter().any(|(id, _)| *id == sp), allow);
        tx.commit().await?;

        let cs = seed_sbx(pool, SubstrateKind::Kubernetes, "restoring", Some(node)).await?;
        seed_exec(pool, cs, "running", Some("10.0.0.8"), None).await?;
        apply_dispatch(pool, cs, node, st).await?;
        let got = ingest::converge_published_restoring_to_started(
            pool,
            node,
            json!([{"sandbox_id": cs.as_uuid(), "published_lifecycle": "started"}]),
        )
        .await?;
        assert_eq!(got == vec![cs], allow);

        let cstop = seed_sbx(pool, SubstrateKind::Kubernetes, "restoring", Some(node)).await?;
        apply_dispatch(pool, cstop, node, st).await?;
        let got = ingest::converge_published_stopped(
            pool,
            node,
            json!([{"sandbox_id": cstop.as_uuid(), "published_lifecycle": "stopped"}]),
        )
        .await?;
        assert_eq!(got == vec![cstop], allow);

        let rel = seed_sbx(pool, SubstrateKind::Kubernetes, "restoring", Some(node)).await?;
        let rel_att = SandboxActivationAttemptId::new();
        seed_exec(
            pool,
            rel,
            "running",
            Some("10.0.0.9"),
            Some((rel_att, true)),
        )
        .await?;
        apply_dispatch(pool, rel, node, st).await?;
        let released =
            ingest::release_completed_activations(pool, node, json!([rel_row(rel, rel_att)]))
                .await?;
        assert_eq!(released == vec![rel], allow);
        let rem: Option<Uuid> = sqlx::query_scalar(sql!(
            "SELECT activation_attempt_id FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active"
        ))
        .bind(rel)
        .fetch_one(pool)
        .await?;
        assert_eq!(rem.is_none(), allow);

        let pf = seed_sbx(pool, SubstrateKind::Kubernetes, "restoring", Some(node)).await?;
        apply_dispatch(pool, pf, node, st).await?;
        let failed = ingest::mark_published_failed(
            pool,
            node,
            json!([{"sandbox_id": pf.as_uuid(), "published_lifecycle": "failed"}]),
        )
        .await?;
        assert_eq!(failed.iter().any(|(id, _)| *id == pf), allow);

        let w1 = seed_sbx(pool, SubstrateKind::Kubernetes, "restoring", Some(node)).await?;
        apply_dispatch(pool, w1, node, st).await?;
        assert_eq!(wake::complete_wake(pool, w1, true).await?, allow);

        let w2 = seed_sbx(pool, SubstrateKind::Kubernetes, "restoring", Some(node)).await?;
        set_age(pool, w2, 600, Some(-120), None).await?;
        seed_exec(pool, w2, "running", Some("10.0.0.10"), None).await?;
        apply_dispatch(pool, w2, node, st).await?;
        assert_eq!(wake::complete_redriven_wake(pool, w2).await?, allow);
    }

    // Protective quarantine admission & recovery stay open even with an unsettled dispatch
    let qid = seed_sbx(pool, SubstrateKind::Kubernetes, "restoring", Some(node)).await?;
    let (_, qart) = seed_snap(pool, qid, node, "full", "suspend", 0).await?;
    seed_exec(pool, qid, "running", Some("10.0.0.11"), None).await?;
    apply_dispatch(pool, qid, node, DispatchState::Unsettled).await?;
    let qrec = Uuid::now_v7();
    let mut tx = pool.begin().await?;
    let admitted = pqc::list(
        &mut *tx,
        node,
        json!([{
            "sandbox_id": qid.as_uuid(),
            "failure_reason": "runtime_upgrade_failed",
            "source": "sbx_manager",
            "reason_code": "runtime_upgrade_failed",
            "next_action": "recover",
            "quarantine_id": qrec,
            "history_id": Uuid::now_v7(),
            "execution_generation": 1,
            "pod_uid": "uid-1",
            "pod_uid_was_missing": false,
        }]),
    )
    .await?;
    assert_eq!(admitted.len(), 1);
    let marked = ingest::mark_published_quarantined(
        &mut *tx,
        node,
        json!([{"sandbox_id": qid.as_uuid(), "from_lifecycle": "restoring", "execution_generation": 1, "pod_uid": "uid-1"}]),
    )
    .await?;
    assert_eq!(marked, vec![qid]);
    sqlx::query(sql!(
        "INSERT INTO sandbox_quarantine_state (
             sandbox_id, quarantine_id, entered_from_lifecycle, source, reason_code, next_action
         ) VALUES ($1, $2, 'restoring', 'sbx_manager', 'runtime_upgrade_failed', 'recover')"
    ))
    .bind(qid)
    .bind(qrec)
    .execute(&mut *tx)
    .await?;
    let rec_locked = lock_suspended_projection_candidates(
        &mut *tx,
        node,
        json!([{
            "sandbox_id": qid.as_uuid(),
            "published_lifecycle": "suspended",
            "current_local_artifact_id": qart.as_uuid(),
            "current_local_artifact_kind": "full",
            "current_local_artifact_origin": "suspend",
            "transition_receipt_id": qrec,
            "transition_receipt_kind": "quarantine_recovery",
            "transition_receipt_target_state": "suspended",
            "transition_receipt_reason_code": "runtime_upgrade_failed",
            "transition_receipt_recovery_policy": "exact_suspend_artifact",
            "transition_receipt_execution_generation": 1,
            "execution_generation": 1,
            "pod_uid": "uid-1",
            "pod_uid_was_missing": false,
        }]),
        PROJECTION_BINDS,
    )
    .await?;
    assert_eq!(rec_locked.len(), 1);
    let fin =
        ingest::finalize_suspended_with_captures(&mut *tx, &[suspend_candidate(qid, qart)]).await?;
    assert_eq!(fin.len(), 1);
    tx.commit().await?;
    Ok(())
}

#[tokio::test]
async fn concurrent_dispatch_insert_reopen_rollback_and_settle_races() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(8).await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = NodeId::new();
    insert_ready_worker_node(pool, node).await?;

    // 1. Fresh insert AND reopen of settled dispatch under lock order + EPQ-visible live lease
    for pre_settled in [false, true] {
        let id = seed_sbx(pool, SubstrateKind::Kubernetes, "restoring", None).await?;
        set_age(pool, id, 600, Some(-120), None).await?;
        if pre_settled {
            apply_dispatch(pool, id, node, DispatchState::Settled).await?;
        }
        let mut t1 = pool.begin().await?;
        let pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
            .fetch_one(&mut *t1)
            .await?;
        sqlx::query(sql!("SELECT id FROM sandboxes WHERE id = $1 FOR UPDATE"))
            .bind(id)
            .fetch_one(&mut *t1)
            .await?;
        let t1_tok = Uuid::now_v7();
        sqlx::query(sql!(
            "UPDATE sandboxes SET restore_lease_token = $2, restore_lease_expires_at = NOW() + INTERVAL '120 seconds' WHERE id = $1"
        ))
        .bind(id)
        .bind(t1_tok)
        .execute(&mut *t1)
        .await?;
        let (_, _, d) = new_dispatch(id, node, 2);
        assert!(record_dispatch(&mut *t1, &d).await?.is_some());

        let pool2 = pool.clone();
        let waiter = tokio::spawn(async move {
            rl::claim_user_restore_checked(&pool2, id, 60, Uuid::now_v7(), 30, None).await
        });
        wait_for_blocked_by(pool, pid, "WITH candidate AS").await?;
        t1.commit().await?;
        assert!(
            tokio::time::timeout(LOCK_WAIT_TIMEOUT, waiter)
                .await???
                .is_none()
        );
        let kept: Option<Uuid> = sqlx::query_scalar(sql!(
            "SELECT restore_lease_token FROM sandboxes WHERE id = $1"
        ))
        .bind(id)
        .fetch_one(pool)
        .await?;
        assert_eq!(kept, Some(t1_tok));
    }

    // 2. Concurrent dispatch insert while rollback lock waits: retire_rolled_back_execution rechecks fresh snapshot
    let raced = seed_sbx(pool, SubstrateKind::Kubernetes, "restoring", Some(node)).await?;
    let sib = seed_sbx(pool, SubstrateKind::Kubernetes, "restoring", Some(node)).await?;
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
    let (_, _, d) = new_dispatch(raced, node, 1);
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
        let mut out = Vec::new();
        for c in locked {
            if !qr::retire_rolled_back_execution(
                &mut *tx,
                c.sandbox_id,
                c.execution_generation,
                "suspended",
                c.activation_attempt_id,
            )
            .await?
            {
                continue;
            }
            assert!(
                q::converge_activation_rollback(
                    &mut *tx,
                    node,
                    c.sandbox_id,
                    TargetLc::Suspended,
                    true
                )
                .await?
            );
            out.push(c.sandbox_id);
        }
        tx.commit().await?;
        Ok::<_, pplx_space_postgres_pool::DbError>(out)
    });
    wait_for_blocked_by(pool, pid, "jsonb_to_recordset").await?;
    t1.commit().await?;
    assert_eq!(
        tokio::time::timeout(LOCK_WAIT_TIMEOUT, waiter).await???,
        vec![sib]
    );
    let active: bool = sqlx::query_scalar(sql!(
        "SELECT active FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND generation = 1"
    ))
    .bind(raced)
    .fetch_one(pool)
    .await?;
    assert!(active);

    // 3. Settle in flight: stale MVCC snapshot defers immediately without blocking; retry succeeds
    let sid = seed_sbx(pool, SubstrateKind::Kubernetes, "restoring", None).await?;
    set_age(pool, sid, 600, Some(-120), None).await?;
    let (op, pre, d) = new_dispatch(sid, node, 1);
    assert!(record_dispatch(pool, &d).await?.is_some());
    let aid = AttemptId::new(format!("att-{}", sid.as_uuid()))?;
    assert!(record_attempt_id(pool, sid, op, &pre, &aid).await?);
    let row = crate::get(pool, sid).await?.unwrap();
    let mut t1 = pool.begin().await?;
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
    assert!(
        rl::claim_markerless_restoring_lease(pool, sid, 60, Uuid::now_v7(), 30)
            .await?
            .is_none()
    );
    t1.commit().await?;
    assert!(
        rl::claim_markerless_restoring_lease(pool, sid, 60, Uuid::now_v7(), 30)
            .await?
            .is_some()
    );
    Ok(())
}

fn collect_dispatch_scans<'a>(node: &'a Value, out: &mut Vec<&'a Value>) {
    if node.get("Relation Name").and_then(Value::as_str)
        == Some("sandbox_runtime_upgrade_dispatches")
    {
        out.push(node);
    }
    if let Some(plans) = node.get("Plans").and_then(Value::as_array) {
        for child in plans {
            collect_dispatch_scans(child, out);
        }
    }
}

async fn capture_last_guarded(
    conn: &mut PgConnection,
    label: &str,
) -> TestResult<(String, Vec<String>)> {
    let rows: Vec<(String, Vec<String>)> = sqlx::query_as(sql!(
        "SELECT statement, parameter_types::text[]
           FROM pg_prepared_statements
          WHERE NOT from_sql
            AND strpos(statement, 'sandbox_runtime_upgrade_dispatches') > 0
            AND strpos(statement, 'pg_prepared_statements') = 0
          ORDER BY prepare_time DESC"
    ))
    .persistent(false)
    .fetch_all(conn)
    .await?;
    rows.into_iter()
        .next()
        .ok_or_else(|| format!("no cached guarded statement captured for {label}").into())
}

async fn verify_pk_plan(
    pool: &PgPool,
    label: &str,
    stmt: &str,
    types: &[String],
    args: &str,
) -> TestResult {
    let prep = if types.is_empty() {
        format!("PREPARE q AS {stmt}")
    } else {
        format!("PREPARE q({}) AS {stmt}", types.join(", "))
    };
    let exec = if args.is_empty() {
        "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) EXECUTE q".to_string()
    } else {
        format!("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) EXECUTE q({args})")
    };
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
            .await
            .map_err(|e| format!("{label} ({mode}) PREPARE failed: {e}"))?;
        let raw: Value = sqlx::query_scalar(sqlx::AssertSqlSafe(exec.as_str()))
            .fetch_one(&mut *tx)
            .await
            .map_err(|e| format!("{label} ({mode}) EXECUTE failed ({types:?} / {args}): {e}"))?;
        sqlx::query(sql!("DEALLOCATE q")).execute(&mut *tx).await?;
        tx.rollback().await?;

        let root = &raw[0]["Plan"];
        let plan_node: PlanNode = serde_json::from_value(root.clone())?;
        let mut scans = Vec::new();
        collect_dispatch_scans(root, &mut scans);
        assert!(
            !scans.is_empty(),
            "{label} ({mode}): missing dispatch scan:{}",
            plan_node.outline()
        );
        for scan in scans {
            let ntype = scan["Node Type"].as_str().unwrap_or("");
            let idx = scan["Index Name"].as_str().unwrap_or("");
            let cond = scan["Index Cond"].as_str().unwrap_or("");
            let loops = scan["Actual Loops"].as_f64().unwrap_or(0.0);
            let rows = scan["Actual Rows"].as_f64().unwrap_or(0.0)
                + scan["Rows Removed by Filter"].as_f64().unwrap_or(0.0);
            assert!(
                matches!(ntype, "Index Scan" | "Index Only Scan")
                    && idx == "sandbox_runtime_upgrade_dispatches_pkey"
                    && cond.contains("sandbox_id"),
                "{label} ({mode}): expected PK probe on sandbox_id, got {ntype}/{idx} ({cond}):{}",
                plan_node.outline()
            );
            assert!(
                loops >= 1.0,
                "{label} ({mode}): guard short-circuited (loops={loops})"
            );
            assert!(
                rows <= 1.0,
                "{label} ({mode}): expected <=1 row/candidate, got {rows}"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn explain_plans_use_pk_probe_per_candidate_in_both_cache_modes() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = NodeId::new();
    insert_ready_worker_node(pool, node).await?;
    sqlx::query(sql!(
        "UPDATE nodes SET drain_phase = 'draining', drain_engine = NULL WHERE id = $1"
    ))
    .bind(node)
    .execute(pool)
    .await?;

    // Multi-page cardinality: 1,500 unrelated unsettled dispatches make PK probing strictly
    // cheaper than seq-scan and catch any decorrelated index/hash anti-join immediately.
    sqlx::query(sql!(
        "WITH ins AS (
             INSERT INTO sandboxes (
                 id, user_id, org_id, managed_by, lifecycle, placement, active_node_id,
                 target_node_id, network_policy_generation, lifecycle_changed_at, placement_changed_at
             )
             SELECT gen_random_uuid(), $1, $2, 'k8s', 'started', 'on_node',
                    $3, $3, 1, NOW() - INTERVAL '2 hours', NOW() - INTERVAL '2 hours'
               FROM generate_series(1, 1500)
             RETURNING id
         )
         INSERT INTO sandbox_runtime_upgrade_dispatches (
             sandbox_id, operation_id, attempt_id, node_id, execution_generation, target_state,
             target_environment_ref, checkpoint_id, disk_backup_owed, fence_epoch, dispatched_at, settled_at
         )
         SELECT id, gen_random_uuid(), 'att-' || id::text, $3, 1,
                'started', $4, gen_random_uuid(), FALSE, 0, clock_timestamp(), NULL
           FROM ins"
    ))
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .bind(node)
    .bind(env_ref('a').to_string())
    .execute(pool)
    .await?;

    let p1 = seed_sbx(pool, SubstrateKind::Kubernetes, "suspended", None).await?;
    set_age(pool, p1, 600, Some(-120), None).await?;
    apply_dispatch(pool, p1, node, DispatchState::Settled).await?;

    let p2 = seed_sbx(pool, SubstrateKind::Kubernetes, "restoring", Some(node)).await?;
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

    let evac = seed_sbx(pool, SubstrateKind::Kubernetes, "suspended", None).await?;
    set_age(pool, evac, 600, None, Some("started")).await?;
    seed_snap(pool, evac, node, "full", "suspend", 900).await?;

    let evac_disk = seed_sbx(pool, SubstrateKind::Kubernetes, "stopped", None).await?;
    set_age(pool, evac_disk, 600, None, Some("stopped")).await?;
    seed_snap(pool, evac_disk, node, "disk", "stop", 900).await?;

    let dir = seed_sbx(pool, SubstrateKind::Space, "restoring", None).await?;
    set_age(pool, dir, 600, Some(-120), None).await?;

    let f_un = seed_sbx(pool, SubstrateKind::Kubernetes, "restoring", Some(node)).await?;
    seed_fence(pool, f_un, Some(Uuid::now_v7()), 5).await?;

    let f_rev = seed_sbx(pool, SubstrateKind::Kubernetes, "suspended", None).await?;
    set_age(pool, f_rev, 600, Some(-120), None).await?;
    seed_fence(pool, f_rev, None, 2).await?;

    let rev = seed_sbx(pool, SubstrateKind::Kubernetes, "restoring", Some(node)).await?;
    set_age(pool, rev, 600, Some(300), None).await?;
    seed_snap(pool, rev, node, "full", "suspend", 900).await?;

    let unrest = seed_sbx(pool, SubstrateKind::Kubernetes, "restoring", None).await?;
    set_age(pool, unrest, 600, None, None).await?;

    let susp = seed_sbx(pool, SubstrateKind::Kubernetes, "suspending", Some(node)).await?;
    set_age(pool, susp, 600, None, None).await?;

    let pod = seed_sbx(pool, SubstrateKind::Kubernetes, "restoring", Some(node)).await?;
    set_age(pool, pod, 600, Some(-120), None).await?;
    seed_snap(pool, pod, node, "full", "suspend", 900).await?;

    sqlx::query(sql!(
        "VACUUM ANALYZE sandboxes, sandbox_runtime_upgrade_dispatches, sandbox_k8s_executions, snapshots, snapshot_storage_locations"
    ))
    .execute(pool)
    .await?;

    let age = PositiveDuration::new_panic(Duration::from_secs(60));
    let ep = PositiveDuration::new_panic(Duration::from_secs(120));
    let tok = Uuid::now_v7();
    let mut cap = pool.acquire().await?;

    macro_rules! check {
        ($label:expr; $args:expr; $tx:ident => $ok:expr) => {{
            cap.clear_cached_statements().await?;
            let mut $tx = cap.begin().await?;
            assert!($ok, "{} returned no candidate during capture", $label);
            let (stmt, tys) = capture_last_guarded(&mut $tx, $label).await?;
            $tx.rollback().await?;
            verify_pk_plan(pool, $label, &stmt, &tys, $args).await?;
        }};
    }

    let (u_p1, u_p2, u_ev, u_ed, u_dir) = (
        p1.as_uuid(),
        p2.as_uuid(),
        evac.as_uuid(),
        evac_disk.as_uuid(),
        dir.as_uuid(),
    );
    let (u_fun, u_frev, u_rev, u_unr, u_susp, u_pod, u_nd) = (
        f_un.as_uuid(),
        f_rev.as_uuid(),
        rev.as_uuid(),
        unrest.as_uuid(),
        susp.as_uuid(),
        pod.as_uuid(),
        node.as_uuid(),
    );
    let rb_j = json!([rb_row(p2, p2_att)]);
    let sp_j = json!([sp_row(p2, p2_art)]);
    let st_j = json!([{"sandbox_id": u_p2, "published_lifecycle": "started"}]);
    let so_j = json!([{"sandbox_id": u_p2, "published_lifecycle": "stopped"}]);
    let rl_j = json!([rel_row(p2, p2_att)]);
    let fl_j = json!([{"sandbox_id": u_p2, "published_lifecycle": "failed"}]);
    let sp_args = format!(
        "'{u_nd}', '{sp_j}', '{}', '{}', '{}', '{}'",
        PROJECTION_BINDS.recovery_receipt_kind.as_str(),
        PROJECTION_BINDS.quarantine_source.as_str(),
        PROJECTION_BINDS.exact_policy.as_str(),
        PROJECTION_BINDS.exact_or_pre_quarantine_policy.as_str(),
    );
    let fin_args = format!(
        "ARRAY['{u_p2}']::uuid[], ARRAY[FALSE], ARRAY['{}']::uuid[], ARRAY['full'], ARRAY['suspend'], ARRAY[1]::bigint[], ARRAY['uid-1'], ARRAY[FALSE], ARRAY['{}']::uuid[]",
        p2_art.as_uuid(),
        p2_art.as_uuid(),
    );

    check!("claim_user_restore_checked"; &format!("'{u_p1}', 60, '{tok}', 30, NULL"); tx =>
        rl::claim_user_restore_checked(&mut tx, p1, 60, tok, 30, None).await?.is_some());
    check!("claim_markerless_restoring_lease"; &format!("'{u_p2}', 60, '{tok}', 30"); tx =>
        rl::claim_markerless_restoring_lease(&mut *tx, p2, 60, tok, 30).await?.is_some());
    check!("claim_evacuation_restore_checked"; &format!("'{u_ev}', 60, NULL, 30, 'started'"); tx =>
        rl::claim_evacuation_restore_checked(&mut tx, evac, 60, 30, Some(Life::Started)).await?.is_some());
    check!("evacuation_restores::pending(true)"; ""; tx =>
        !evacuation_restores::pending(&mut *tx, true).await?.is_empty());
    check!("evacuation_restores::pending(false)"; ""; tx =>
        !evacuation_restores::pending(&mut *tx, false).await?.is_empty());
    check!("evacuation_restores::restore_eligible(snap)"; &format!("'{u_ev}'"); tx =>
        evacuation_restores::restore_eligible(&mut *tx, evac, Life::Started).await? == Some(true));
    check!("evacuation_restores::restore_eligible(disk)"; &format!("'{u_ed}'"); tx =>
        evacuation_restores::restore_eligible(&mut *tx, evac_disk, Life::Stopped).await? == Some(true));
    check!("direct::claim_restore_lease_checked"; &format!("'{u_dir}', 60, '{tok}'"); tx =>
        direct::claim_restore_lease_checked(&mut tx, dir, 60, tok).await?.is_some());
    check!("direct::adopt_live_execution"; &format!("'{u_dir}', '{u_nd}', 'restoring', TRUE, TRUE, 'space'"); tx =>
        direct::adopt_live_execution(&mut *tx, dir, node, Life::Restoring, true, true).await?);
    check!("take_over_unsent_user_restore"; &format!("'{u_fun}'"); tx =>
        rdf::take_over_unsent_user_restore(&mut *tx, f_un, 60, tok).await?.is_some());
    check!("take_over_reverted_user_restore"; &format!("'{u_frev}', '{tok}', 60.0"); tx =>
        rdf::take_over_reverted_user_restore(&mut *tx, f_rev, 60, tok, 60).await?.is_some());
    check!("sweeper::list_aged_transient(restoring+overdue)"; &format!("'{K8S}', 'restoring', 60, 100, '{K8S}', 120"); tx =>
        !sw::list_aged_transient(&mut *tx, K8S, Life::Restoring, age, 100, Some(ep)).await?.is_empty());
    check!("sweeper::list_aged_transient(suspending)"; &format!("'{K8S}', 'suspending', 60, 100, '{K8S}', NULL"); tx =>
        !sw::list_aged_transient(&mut *tx, K8S, Life::Suspending, age, 100, None).await?.is_empty());
    check!("sweeper::fail_aged_candidate(restoring)"; &format!("'{K8S}', 'restoring', 60, '{u_p2}'"); tx =>
        sw::fail_aged_candidate(&mut *tx, p2, K8S, Life::Restoring, age, FailGuard::Aged).await?.is_some());
    check!("sweeper::fail_aged_candidate(suspending)"; &format!("'{K8S}', 'suspending', 60, '{u_susp}'"); tx =>
        sw::fail_aged_candidate(&mut *tx, susp, K8S, Life::Suspending, age, FailGuard::NoPendingReceipt).await?.is_some());
    check!("sweeper::revert_to_suspended"; &format!("'{K8S}', 'restoring', 60, '{u_rev}', 120, '{K8S}'"); tx =>
        sw::revert_to_suspended(&mut *tx, rev, K8S, Life::Restoring, age, Some(ep)).await?.is_some());
    check!("sweeper::revert_to_suspended_lifecycle_only"; &format!("'{K8S}', 'restoring', 60, '{u_rev}', 120, '{K8S}'"); tx =>
        sw::revert_to_suspended_lifecycle_only(&mut *tx, rev, K8S, Life::Restoring, age, Some(ep)).await?.is_some());
    check!("sweeper::converge_restoring"; &format!("'{K8S}', 60, '{u_p2}', 'started', '{K8S}'"); tx =>
        sw::converge_restoring(&mut *tx, p2, K8S, Life::Started, age).await?);
    check!("sweeper::list_unrestorable_restoring"; &format!("'{K8S}', 60, 100, '{K8S}'"); tx =>
        !sw::list_unrestorable_restoring(&mut *tx, K8S, age, 100).await?.is_empty());
    check!("sweeper::fail_unrestorable_restoring"; &format!("'{K8S}', 60, '{u_unr}', '{K8S}'"); tx =>
        sw::fail_unrestorable_restoring(&mut *tx, unrest, K8S, age).await?);
    check!("drain::abandon_stale_resident_sandboxes"; &format!("'{u_nd}', 60, ARRAY['restoring']::text[]"); tx =>
        !drain::abandon_stale_resident_sandboxes(&mut *tx, node, age, &["restoring"]).await?.is_empty());
    check!("pod_tracking::recover_markerless"; &format!("'{u_pod}'"); tx => {
        pod_tracking::recover_markerless_restoring_after_execution_cleanup(&mut *tx, pod).await?;
        true
    });
    check!("lock_activation_rollback_candidates"; &format!("'{u_nd}', '{rb_j}', 'activation_rollback', 'stopped'"); tx =>
        !qr::lock_activation_rollback_candidates(&mut *tx, node, rb_j.clone(), SandboxTransitionReceiptKind::ActivationRollback, "stopped").await?.is_empty());
    check!("retire_rolled_back_execution"; &format!("'{u_p2}', 1, 'suspended', '{}'", p2_att.as_uuid()); tx =>
        qr::retire_rolled_back_execution(&mut *tx, p2, 1, "suspended", p2_att).await?);
    check!("converge_activation_rollback"; &format!("'{u_p2}', '{u_nd}', 'stopped', TRUE, FALSE"); tx =>
        q::converge_activation_rollback(&mut *tx, node, p2, TargetLc::Stopped, true).await?);
    check!("lock_suspended_projection_candidates"; &sp_args; tx =>
        !lock_suspended_projection_candidates(&mut *tx, node, sp_j.clone(), PROJECTION_BINDS).await?.is_empty());
    check!("ready_suspend_projection::lock_candidates"; &format!("'{}'", p2_snap.as_uuid()); tx =>
        !ready_suspend_projection::lock_candidates(&mut *tx, p2_snap).await?.is_empty());
    check!("ingest::finalize_suspended_with_captures"; &fin_args; tx =>
        !ingest::finalize_suspended_with_captures(&mut *tx, &[suspend_candidate(p2, p2_art)]).await?.is_empty());
    check!("ingest::converge_published_restoring_to_started"; &format!("'{u_nd}', '{st_j}', 'activation_completed', '{K8S}'"); tx =>
        !ingest::converge_published_restoring_to_started(&mut *tx, node, st_j.clone()).await?.is_empty());
    check!("ingest::converge_published_stopped"; &format!("'{u_nd}', '{so_j}'"); tx =>
        !ingest::converge_published_stopped(&mut *tx, node, so_j.clone()).await?.is_empty());
    check!("ingest::release_completed_activations"; &format!("'{u_nd}', '{rl_j}', 'activation_completed'"); tx =>
        !ingest::release_completed_activations(&mut *tx, node, rl_j.clone()).await?.is_empty());
    check!("ingest::mark_published_failed"; &format!("'{u_nd}', '{fl_j}', '{K8S}'"); tx =>
        !ingest::mark_published_failed(&mut *tx, node, fl_j.clone()).await?.is_empty());
    check!("wake::complete_wake"; &format!("'{u_p2}', TRUE"); tx =>
        wake::complete_wake(&mut *tx, p2, true).await?);
    check!("wake::complete_redriven_wake"; &format!("'{u_p2}', '{K8S}'"); tx =>
        wake::complete_redriven_wake(&mut *tx, p2).await?);
    Ok(())
}
