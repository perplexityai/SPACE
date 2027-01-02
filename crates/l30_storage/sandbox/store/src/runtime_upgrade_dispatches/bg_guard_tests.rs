//! Regression, producer-contract, ordering, EPQ concurrency, mid-scan
//! `SKIP LOCKED`, and `EXPLAIN` plan tests for the R1b unsettled
//! `sandbox_runtime_upgrade_dispatches` guard across sweeper, drain,
//! ingest, quarantine, rollback, and suspend-projection paths.

use std::time::Duration;

use pplx_space_accounts::{NodeId, OrgId};
use pplx_space_db_test_fixtures::{
    SEED_ORG_ID, try_pg_test_db, try_pg_test_db_with_max_connections,
};
use pplx_space_durations::PositiveDuration;
use pplx_space_node_model::SubstrateKind as Sub;
use pplx_space_node_test_fixtures::insert_ready_worker_node;
use pplx_space_sandbox_model::{
    ExecutionGeneration, SandboxActivationAttemptId as ActAtt, SandboxId, SandboxLifecycle as Life,
    SandboxQuarantineRecoveryPolicy as RecPol, SandboxQuarantineSource as QSrc,
    SandboxTransitionReceiptKind as RecKind, SandboxTransitionTargetState as RecTarget,
};
use pplx_space_snapshot_model::{LocalArtifactId, SnapshotId};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use serde_json::{Value, json};
use sqlx::{Connection as _, PgPool, Postgres, Transaction};
use uuid::Uuid;

use super::{
    NewRuntimeUpgradeDispatch as NewDispatch, RuntimeUpgradeAttemptId as AttemptId,
    RuntimeUpgradeDispatchTargetState as TargetState,
    SettlementFence::KeepEpochIfSandboxUnchanged,
    guard_tests::{
        Disp, K8S, LOCK_WAIT, apply_disp, capture_guarded, env_ref, new_disp, seed_k8s, seed_sbx,
        seed_snap, seed_unrelated, verify_pk_plan,
    },
    record_attempt_id, record_dispatch, settle,
};
use crate::{
    drain as dr,
    ingest::{self as ig, SuspendedCaptureFinalizationCandidate as CapCand},
    k8s_executions::quarantine_rollback as qrb,
    quarantine as qr,
    quarantine_publication::{self as qpub, SuspendedProjectionBinds as ProjBinds},
    ready_suspend_projection as rsp,
    sweeper::{self as sw, FailGuard},
};

const RKR: RecKind = RecKind::QuarantineRecovery;
const D60: Duration = Duration::from_secs(60);
const BINDS: ProjBinds = ProjBinds {
    recovery_receipt_kind: RecKind::QuarantineRecovery,
    quarantine_source: QSrc::SbxManager,
    exact_policy: RecPol::ExactSuspendArtifact,
    exact_or_pre_quarantine_policy: RecPol::ExactOrPreQuarantineSuspendArtifact,
};

fn age60() -> PositiveDuration {
    PositiveDuration::new(D60).unwrap()
}
fn pub_lc(id: SandboxId, lc: &str) -> Value {
    json!([{"sandbox_id": id.as_uuid(), "published_lifecycle": lc}])
}
fn pub_r2s(id: SandboxId) -> Value {
    json!([{"sandbox_id": id.as_uuid(), "published_lifecycle": "started", "transition_receipt_kind": null}])
}
fn pub_act(id: SandboxId, att: ActAtt) -> Value {
    json!([{"sandbox_id": id.as_uuid(), "published_lifecycle": "started", "transition_receipt_kind": RecKind::ActivationCompleted.as_str(), "transition_receipt_target_state": "started", "transition_receipt_execution_generation": 1, "transition_receipt_activation_attempt_id": att.as_uuid()}])
}
fn pub_rb(id: SandboxId, att: ActAtt) -> Value {
    json!([{"sandbox_id": id.as_uuid(), "published_lifecycle": "stopped", "transition_receipt_id": Uuid::now_v7(), "transition_receipt_kind": RKR.as_str(), "transition_receipt_target_state": "stopped", "transition_receipt_execution_generation": 1, "transition_receipt_reason_code": "activation_failed", "transition_receipt_activation_attempt_id": att.as_uuid()}])
}
fn cap_cand(id: SandboxId, art: LocalArtifactId) -> [CapCand; 1] {
    [CapCand {
        sandbox_id: id,
        clear_marker: true,
        published_artifact: None,
        published_execution_identity: None,
        captured_artifact: Some(art),
    }]
}

async fn seed_node(p: &PgPool) -> TestResult<NodeId> {
    let n = NodeId::new();
    insert_ready_worker_node(p, n).await?;
    Ok(n)
}
async fn lc_of(p: &PgPool, id: SandboxId) -> TestResult<String> {
    Ok(crate::get(p, id).await?.unwrap().lifecycle)
}

async fn settle_disp(p: &PgPool, id: SandboxId, op: Uuid, pre: &AttemptId) -> TestResult {
    let aid = AttemptId::new(format!("att-{}", id.as_uuid()))?;
    assert!(record_attempt_id(p, id, op, pre, &aid).await?);
    let r = crate::get(p, id).await?.unwrap();
    let lc = r.lifecycle.parse()?;
    let f = KeepEpochIfSandboxUnchanged {
        attempt_id: &aid,
        lifecycle: lc,
        sandbox_updated_at: r.updated_at,
    };
    assert_eq!(settle(p, id, op, f).await?, Some(0));
    Ok(())
}

type LockTx = (Transaction<'static, Postgres>, i32);

async fn seed_exec(p: &PgPool, id: SandboxId, n: NodeId, att: Option<ActAtt>) -> TestResult {
    let q = sql!(
        "INSERT INTO sandbox_k8s_executions (sandbox_id, generation, pod_name, pod_namespace, pod_uid,
          k8s_node_name, state, active, pod_ip, activation_attempt_id, activation_attempt_expires_at,
          activation_attempt_target_state, route_activation_id)
         VALUES ($1, 1, 'pod-' || $1::text || '-1', 'ns', 'uid-' || $1::text || '-1', $2, 'running', TRUE, '10.0.0.9'::inet,
          $3, CASE WHEN $3 IS NULL THEN NULL ELSE NOW() + INTERVAL '5 minutes' END,
          CASE WHEN $3 IS NULL THEN NULL ELSE 'started' END, CASE WHEN $3 IS NULL THEN NULL ELSE gen_random_uuid() END)"
    );
    sqlx::query(q)
        .bind(id)
        .bind(format!("ip-test-{n}"))
        .bind(att)
        .execute(p)
        .await?;
    Ok(())
}

async fn seed_ex(
    p: &PgPool,
    lc: &str,
    n: NodeId,
    st: Disp,
    att: Option<ActAtt>,
) -> TestResult<SandboxId> {
    let id = seed_k8s(p, lc, Some(n), n, st).await?;
    seed_exec(p, id, n, att).await?;
    Ok(id)
}

async fn mark_draining(p: &PgPool, n: NodeId, uid: &str) -> TestResult {
    let q = sql!(
        "WITH u AS (UPDATE nodes SET drain_phase = 'draining' WHERE id = $1)
         INSERT INTO node_k8s (node_id, k8s_node_name, k8s_node_uid) VALUES ($1, 'ip-test-' || $1::text, $2)
         ON CONFLICT (node_id) DO UPDATE SET k8s_node_uid = EXCLUDED.k8s_node_uid"
    );
    sqlx::query(q).bind(n).bind(uid).execute(p).await?;
    Ok(())
}

async fn wait_sql(p: &PgPool, q: &'static str, bind: i64) -> TestResult {
    let dl = tokio::time::Instant::now() + LOCK_WAIT;
    while !sqlx::query_scalar::<_, bool>(q)
        .bind(bind)
        .fetch_one(p)
        .await?
    {
        assert!(tokio::time::Instant::now() < dl, "wait timeout {bind}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    Ok(())
}

async fn wait_pid(p: &PgPool, pid: i32) -> TestResult {
    let q =
        "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE $1::int = ANY(pg_blocking_pids(pid)))";
    wait_sql(p, q, pid.into()).await
}

async fn lock_row_tx(p: &PgPool, id: SandboxId) -> TestResult<LockTx> {
    let mut tx = p.begin().await?;
    let pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&mut *tx)
        .await?;
    sqlx::query(sql!("SELECT 1 FROM sandboxes WHERE id = $1 FOR UPDATE"))
        .bind(id)
        .execute(&mut *tx)
        .await?;
    Ok((tx, pid))
}

async fn unplace_disp(
    tx: &mut Transaction<'_, Postgres>,
    id: SandboxId,
    n: NodeId,
) -> TestResult<(Uuid, AttemptId)> {
    let q = sql!(
        "UPDATE sandboxes SET active_node_id = NULL, target_node_id = NULL, placement = 'unplaced', updated_at = NOW() WHERE id = $1"
    );
    sqlx::query(q).bind(id).execute(&mut **tx).await?;
    let (op, pre, disp) = new_disp(id, n, 1);
    assert!(record_dispatch(&mut **tx, &disp).await?.is_some());
    Ok((op, pre))
}

async fn commit_w2_aba(p: &PgPool, id: SandboxId, n: NodeId) -> TestResult {
    let mut tx1 = p.begin().await?;
    unplace_disp(&mut tx1, id, n).await?;
    tx1.commit().await?;
    let q = sql!(
        "UPDATE sandboxes SET active_node_id = $2, target_node_id = $2, placement = 'on_node', updated_at = NOW() WHERE id = $1"
    );
    sqlx::query(q).bind(id).bind(n).execute(p).await?;
    Ok(())
}

/// 1) 3-state (Absent / Unsettled / Settled) & ordinary/empty-hit tests across
///    sweeper, drain, ingest, quarantine, rollback, projection, and quarantined recovery.
#[tokio::test]
async fn r1b_all_paths_enforce_three_state_and_ordinary_behavior() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (p, n, age) = (&db.pool, seed_node(&db.pool).await?, age60());
    let (org, uid) = (OrgId::from_uuid(SEED_ORG_ID), Some("k8s-uid-drn"));
    mark_draining(p, n, "k8s-uid-drn").await?;

    let empty_ab = dr::abandon_stale_resident_sandboxes(p, n, age, &["starting"]).await?;
    let mut etx = p.begin().await?;
    let empty_lk = dr::lock_failable_residents_on_gone_node(&mut *etx, n, &["started"]).await?;
    etx.commit().await?;
    assert!(empty_ab.is_empty() && empty_lk.is_empty());

    for st in Disp::ALL {
        let ok = st.allows();
        for (ls, lc) in [
            ("restoring", Life::Restoring),
            ("suspending", Life::Suspending),
        ] {
            let id = seed_k8s(p, ls, Some(n), n, st).await?;
            let list = sw::list_aged_transient(p, K8S, lc, age, 100, None).await?;
            let fail = sw::fail_aged_candidate(p, id, K8S, lc, age, FailGuard::Aged).await?;
            assert_eq!((list.iter().any(|r| r.id == id), fail.is_some()), (ok, ok));
        }
        let conv = seed_ex(p, "restoring", n, st, None).await?;
        let rev = seed_k8s(p, "restoring", Some(n), n, st).await?;
        let _ = seed_snap(p, rev, n, "full", "suspend", 10_800).await?;
        let rlo = seed_k8s(p, "restoring", Some(n), n, st).await?;
        let _ = seed_snap(p, rlo, n, "full", "suspend", 10_800).await?;
        let mut stx = p.begin().await?;
        let c = sw::converge_restoring(&mut *stx, conv, K8S, Life::Started, age).await?;
        let r1 = sw::revert_to_suspended(&mut *stx, rev, K8S, Life::Restoring, age, None).await?;
        let r2 =
            sw::revert_to_suspended_lifecycle_only(&mut *stx, rlo, K8S, Life::Restoring, age, None)
                .await?;
        stx.commit().await?;
        let un = seed_k8s(p, "restoring", None, n, st).await?;
        let u_in = sw::list_unrestorable_restoring(p, K8S, age, 100)
            .await?
            .iter()
            .any(|r| r.id == un);
        let ru = sw::restoring_unrestorable(p, org, un, age).await?;
        let fu = sw::fail_unrestorable_restoring(p, un, K8S, age).await?;
        let rep = seed_ex(p, "failed", n, st, None).await?;
        let rf = sw::repair_failed_active_execution(p, rep, Sub::Kubernetes).await?;
        assert_eq!(
            [c, r1.is_some(), r2.is_some(), u_in, ru, fu, rf],
            [ok; 7],
            "sw {st:?}"
        );

        let ab = seed_k8s(p, "starting", Some(n), n, st).await?;
        let ar = dr::abandon_stale_resident_sandboxes(p, n, age, &["starting"]).await?;
        let gn = seed_k8s(p, "started", Some(n), n, st).await?;
        let mut dtx = p.begin().await?;
        let lk = dr::lock_failable_residents_on_gone_node(&mut *dtx, n, &["started"]).await?;
        let fd = dr::fail_resident_sandboxes_on_gone_node(
            &mut *dtx,
            n,
            "draining",
            &["started"],
            uid,
            &[gn],
            D60,
        )
        .await?;
        dtx.commit().await?;
        let (h_ab, h_fd) = (
            ar.iter().any(|(i, _)| *i == ab),
            fd.iter().any(|(i, _)| *i == gn),
        );
        assert_eq!([h_ab, lk.contains(&gn), h_fd], [ok; 3], "dr {st:?}");

        let (a1, a2, a3) = (ActAtt::new(), ActAtt::new(), ActAtt::new());
        let fid = seed_k8s(p, "starting", Some(n), n, st).await?;
        let r2s_id = seed_ex(p, "restoring", n, st, None).await?;
        let stp_id = seed_k8s(p, "stopping", Some(n), n, st).await?;
        let rel_id = seed_ex(p, "started", n, st, Some(a1)).await?;
        let qr_id = seed_ex(p, "started", n, st, Some(a2)).await?;
        let ret_id = seed_ex(p, "started", n, st, Some(a3)).await?;
        let fin_id = seed_k8s(p, "suspending", Some(n), n, st).await?;
        let (_, fin_art) = seed_snap(p, fin_id, n, "full", "suspend", -1).await?;
        let crb_id = seed_k8s(p, "started", Some(n), n, st).await?;
        let frb_id = seed_k8s(p, "creating", Some(n), n, st).await?;
        let sp_id = seed_k8s(p, "started", Some(n), n, st).await?;
        let (sp_snap, _) = seed_snap(p, sp_id, n, "full", "suspend", -1).await?;

        let (mut itx, fin_c) = (p.begin().await?, cap_cand(fin_id, fin_art));
        let (rb_p, sp_p) = (pub_rb(qr_id, a2), pub_lc(sp_id, "suspended"));
        let mf = ig::mark_published_failed(&mut itx, n, pub_lc(fid, "failed")).await?;
        let r2s = ig::converge_published_restoring_to_started(&mut itx, n, pub_r2s(r2s_id)).await?;
        let stp = ig::converge_published_stopped(&mut itx, n, pub_lc(stp_id, "stopped")).await?;
        let rel = ig::release_completed_activations(&mut *itx, n, pub_act(rel_id, a1)).await?;
        let fin = ig::finalize_suspended_with_captures(&mut *itx, &fin_c).await?;
        let rb =
            qrb::lock_activation_rollback_candidates(&mut *itx, n, rb_p, RKR, "stopped").await?;
        let crb = qr::converge_activation_rollback(&mut *itx, n, crb_id, RecTarget::Stopped, false)
            .await?;
        let frb = qr::fail_rolled_back_create(&mut *itx, n, frb_id).await?;
        let sp = qpub::lock_suspended_projection_candidates(&mut *itx, n, sp_p, BINDS).await?;
        let rdy = rsp::lock_candidates(&mut *itx, sp_snap).await?;
        itx.commit().await?;
        let ret = qrb::retire_rolled_back_execution(p, ret_id, 1, "terminated", a3).await?;
        let (h_mf, h_fin) = (
            mf.iter().any(|(i, _)| *i == fid),
            fin.iter().any(|(i, _)| *i == fin_id),
        );
        let (h_rb, h_sp) = (
            rb.iter().any(|c| c.sandbox_id == qr_id),
            sp.iter().any(|c| c.0 == sp_id),
        );
        let h_rdy = rdy.iter().any(|c| c.sandbox_id == sp_id);
        let hits = [
            h_mf,
            r2s.contains(&r2s_id),
            stp.contains(&stp_id),
            rel.contains(&rel_id),
            h_fin,
            h_rb,
            ret,
            crb,
            frb,
            h_sp,
            h_rdy,
        ];
        assert_eq!(hits, [ok; 11], "ingest {st:?}");
    }

    let q_id = seed_sbx(p, Sub::Kubernetes, "quarantined", Some(n)).await?;
    let (_, q_art) = seed_snap(p, q_id, n, "full", "suspend", -1).await?;
    seed_exec(p, q_id, n, None).await?;
    let q_rcpt = Uuid::now_v7();
    let qi = sql!(
        "INSERT INTO sandbox_quarantine_state (sandbox_id, quarantine_id, entered_from_lifecycle, source, reason_code, next_action) VALUES ($1, $2, 'restoring', 'sbx_manager', 'restore_failed', 'recover_suspended')"
    );
    sqlx::query(qi).bind(q_id).bind(q_rcpt).execute(p).await?;
    apply_disp(p, q_id, n, Disp::Unsettled).await?;
    let mut qtx = p.begin().await?;
    let q_pay = json!([{"sandbox_id": q_id.as_uuid(), "published_lifecycle": "suspended", "transition_receipt_id": q_rcpt, "transition_receipt_kind": RKR.as_str(), "transition_receipt_target_state": "suspended", "transition_receipt_execution_generation": 1, "transition_receipt_reason_code": "restore_failed", "transition_receipt_recovery_policy": RecPol::ExactSuspendArtifact.as_str(), "current_local_artifact_id": q_art.as_uuid(), "current_local_artifact_kind": "full", "current_local_artifact_origin": "suspend"}]);
    let q_sp = qpub::lock_suspended_projection_candidates(&mut *qtx, n, q_pay, BINDS).await?;
    let q_fin = ig::finalize_suspended_with_captures(&mut *qtx, &cap_cand(q_id, q_art)).await?;
    qtx.commit().await?;
    assert!(q_sp.iter().any(|c| c.0 == q_id) && q_fin.iter().any(|(i, _)| *i == q_id));
    Ok(())
}

/// 2) W1 producer-contract EPQ test + BareLockOnly EPQ wait-and-recheck tests.
#[tokio::test]
async fn r1b_w1_producer_contract_and_epq_wait_recheck() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(10).await? else {
        return Ok(());
    };
    let (p, n, age) = (&db.pool, seed_node(&db.pool).await?, age60());

    macro_rules! epq {
        ($id:expr; $mutate:expr; $pool:ident => $call:expr) => {{
            let (mut tx, pid) = lock_row_tx(p, $id).await?;
            if $mutate {
                let q = sql!("UPDATE sandboxes SET lifecycle = 'restoring', lifecycle_changed_at = NOW(), restore_lease_token = gen_random_uuid(), restore_lease_expires_at = NOW() + INTERVAL '5 minutes', updated_at = NOW() WHERE id = $1");
                sqlx::query(q).bind($id).execute(&mut *tx).await?;
            }
            assert!(record_dispatch(&mut *tx, &new_disp($id, n, 1).2).await?.is_some());
            let $pool = p.clone();
            let h = tokio::spawn(async move { $call.await });
            wait_pid(p, pid).await?;
            tx.commit().await?;
            assert!(h.await??);
        }};
    }

    let w1 = seed_sbx(p, Sub::Kubernetes, "restoring", Some(n)).await?;
    epq!(w1; true; pw => async move { Ok::<_, sqlx::Error>(sw::fail_aged_candidate(&pw, w1, K8S, Life::Restoring, age, FailGuard::Aged).await?.is_none()) });
    assert_eq!(lc_of(p, w1).await?, "restoring");

    let id1 = seed_sbx(p, Sub::Kubernetes, "restoring", None).await?;
    epq!(id1; false; p1 => async move { Ok::<_, sqlx::Error>(!sw::fail_unrestorable_restoring(&p1, id1, K8S, age).await?) });

    let id2 = seed_sbx(p, Sub::Kubernetes, "started", Some(n)).await?;
    let _ = seed_snap(p, id2, n, "full", "suspend", -1).await?;
    epq!(id2; false; p2 => async move { let mut tx = p2.begin().await?; let r = qpub::lock_suspended_projection_candidates(&mut *tx, n, pub_lc(id2, "suspended"), BINDS).await?; tx.commit().await?; Ok::<_, sqlx::Error>(r.is_empty()) });

    let (id3, a3) = (
        seed_sbx(p, Sub::Kubernetes, "started", Some(n)).await?,
        ActAtt::new(),
    );
    seed_exec(p, id3, n, Some(a3)).await?;
    epq!(id3; false; p3 => async move { let mut tx = p3.begin().await?; let r = qrb::lock_activation_rollback_candidates(&mut *tx, n, pub_rb(id3, a3), RKR, "stopped").await?; tx.commit().await?; Ok::<_, sqlx::Error>(r.is_empty()) });

    let (id4, a4) = (
        seed_sbx(p, Sub::Kubernetes, "started", Some(n)).await?,
        ActAtt::new(),
    );
    seed_exec(p, id4, n, Some(a4)).await?;
    epq!(id4; false; p4 => async move { Ok::<_, sqlx::Error>(!qrb::retire_rolled_back_execution(&p4, id4, 1, "terminated", a4).await?) });
    Ok(())
}

/// 3) W2 / W2_unplace same-node ABA proof + stay-stopped prelock test.
#[tokio::test]
async fn r1b_w2_unplace_same_node_aba_proves_ingest_prelock_required() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(8).await? else {
        return Ok(());
    };
    let (p, na) = (&db.pool, seed_node(&db.pool).await?);

    macro_rules! aba {
        ($g:expr; $t:expr; $pool:ident => $body:expr) => {{
            let (gtx, gpid) = lock_row_tx(p, $g).await?;
            let $pool = p.clone();
            let h = tokio::spawn(async move { $body.await });
            wait_pid(p, gpid).await?;
            commit_w2_aba(p, $t, na).await?;
            gtx.commit().await?;
            tokio::time::timeout(LOCK_WAIT, h).await???
        }};
    }

    let g1 = seed_sbx(p, Sub::Kubernetes, "stopping", Some(na)).await?;
    let t1 = seed_sbx(p, Sub::Kubernetes, "stopping", Some(na)).await?;
    let naive: Vec<SandboxId> = aba!(g1; t1; pn => async move {
        let mut tx = pn.begin().await?;
        sqlx::raw_sql("SET LOCAL enable_hashjoin = off; SET LOCAL enable_mergejoin = off; SET LOCAL enable_seqscan = off; SET LOCAL lock_timeout = '5s';").execute(&mut *tx).await?;
        let q = sql!("WITH req(ord, id) AS MATERIALIZED (SELECT ord, id FROM (VALUES (1, $1::uuid), (2, $2::uuid)) AS v(ord, id) ORDER BY ord) UPDATE sandboxes s SET lifecycle = 'stopped', updated_at = NOW() FROM req WHERE s.id = req.id AND s.active_node_id = $3 AND s.lifecycle = 'stopping' AND NOT EXISTS (SELECT 1 FROM sandbox_runtime_upgrade_dispatches d WHERE d.sandbox_id = s.id AND d.settled_at IS NULL) RETURNING s.id");
        let r = sqlx::query_scalar(q).bind(g1).bind(t1).bind(na).fetch_all(&mut *tx).await?;
        tx.commit().await?; Ok::<_, sqlx::Error>(r)
    });
    assert!(naive.contains(&t1));

    let a = seed_sbx(p, Sub::Kubernetes, "stopping", Some(na)).await?;
    let b = seed_sbx(p, Sub::Kubernetes, "stopping", Some(na)).await?;
    let (g2, t2) = if a.as_uuid() < b.as_uuid() {
        (a, b)
    } else {
        (b, a)
    };
    let pay = json!([{"sandbox_id": g2.as_uuid(), "published_lifecycle": "stopped"}, {"sandbox_id": t2.as_uuid(), "published_lifecycle": "stopped"}]);
    let got = aba!(g2; t2; pr => async move { let mut tx = pr.begin().await?; sqlx::query(sql!("SET LOCAL lock_timeout = '5s'")).execute(&mut *tx).await?; let r = ig::converge_published_stopped(&mut tx, na, pay).await?; tx.commit().await?; Ok::<_, sqlx::Error>(r) });
    assert!(got.contains(&g2) && !got.contains(&t2) && lc_of(p, t2).await? == "stopping");

    let ss = seed_sbx(p, Sub::Kubernetes, "starting", Some(na)).await?;
    let (mut stx, spid) = lock_row_tx(p, ss).await?;
    let gen1 = Some(ExecutionGeneration::new(1).unwrap());
    let pre = AttemptId::pre_create(Uuid::now_v7());
    let d_ss = NewDispatch::pod(
        (ss, Uuid::now_v7(), pre),
        (na, gen1),
        (TargetState::Stopped, env_ref('a'), Some(SnapshotId::new())),
        0,
    );
    assert!(record_dispatch(&mut *stx, &d_ss).await?.is_some());
    let ps = p.clone();
    let ssr = tokio::spawn(async move {
        let mut tx = ps.begin().await?;
        let r = ig::mark_published_failed(&mut tx, na, pub_lc(ss, "failed")).await?;
        tx.commit().await?;
        Ok::<_, sqlx::Error>(r)
    });
    wait_pid(p, spid).await?;
    stx.commit().await?;
    let ssr_res = tokio::time::timeout(LOCK_WAIT, ssr).await???;
    assert!(ssr_res.is_empty() && lc_of(p, ss).await? == "starting");
    Ok(())
}

/// 4) Tx1 rollback, Tx1->crash before Tx2, and 3-window interleavings across both reader snapshots.
#[tokio::test]
async fn r1b_tx1_tx2_ordering_rollback_and_crash_across_both_reader_snapshots() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(8).await? else {
        return Ok(());
    };
    let (p, age) = (&db.pool, age60());
    let (na, nb) = (seed_node(p).await?, seed_node(p).await?);

    let id_rb = seed_sbx(p, Sub::Kubernetes, "stopping", Some(na)).await?;
    let mut tx_rb = p.begin().await?;
    unplace_disp(&mut tx_rb, id_rb, nb).await?;
    tx_rb.rollback().await?;
    let mut rtx = p.begin().await?;
    let rb_ok = ig::converge_published_stopped(&mut rtx, na, pub_lc(id_rb, "stopped")).await?;
    rtx.commit().await?;
    assert!(rb_ok.contains(&id_rb));

    let id_c = seed_sbx(p, Sub::Kubernetes, "restoring", Some(na)).await?;
    let mut tx_c = p.begin().await?;
    let (op_c, pre_c) = unplace_disp(&mut tx_c, id_c, nb).await?;
    tx_c.commit().await?;
    let qo = sql!(
        "UPDATE sandboxes SET lifecycle = 'started' WHERE id = $1 AND active_node_id = $2 AND lifecycle = 'restoring' RETURNING id"
    );
    let old: Vec<SandboxId> = sqlx::query_scalar(qo)
        .bind(id_c)
        .bind(na)
        .fetch_all(p)
        .await?;
    let c1 = sw::fail_aged_candidate(p, id_c, K8S, Life::Restoring, age, FailGuard::Aged).await?;
    assert!(old.is_empty() && c1.is_none() && lc_of(p, id_c).await? == "restoring");
    settle_disp(p, id_c, op_c, &pre_c).await?;
    let c2 = sw::fail_aged_candidate(p, id_c, K8S, Life::Restoring, age, FailGuard::Aged).await?;
    assert!(c2.is_some());

    let id_g = seed_sbx(p, Sub::Kubernetes, "restoring", Some(na)).await?;
    let (mut tx_g, pid_g) = lock_row_tx(p, id_g).await?;
    let ql = sql!(
        "UPDATE sandboxes SET restore_lease_expires_at = NOW() + INTERVAL '5 minutes', restore_lease_token = gen_random_uuid() WHERE id = $1"
    );
    sqlx::query(ql).bind(id_g).execute(&mut *tx_g).await?;
    let (op_g, pre_g) = unplace_disp(&mut tx_g, id_g, nb).await?;
    let pw1 = p.clone();
    let rw1 = tokio::spawn(async move {
        sw::fail_aged_candidate(&pw1, id_g, K8S, Life::Restoring, age, FailGuard::Aged).await
    });
    wait_pid(p, pid_g).await?;
    tx_g.commit().await?;
    assert!(tokio::time::timeout(LOCK_WAIT, rw1).await???.is_none());

    let mut rtx_g = p.begin().await?;
    let g_fail = ig::mark_published_failed(&mut rtx_g, na, pub_lc(id_g, "failed")).await?;
    rtx_g.commit().await?;
    assert!(g_fail.is_empty() && !sw::fail_unrestorable_restoring(p, id_g, K8S, age).await?);

    let qp = sql!(
        "UPDATE sandboxes SET active_node_id = $2, target_node_id = $2, placement = 'on_node', updated_at = NOW() WHERE id = $1"
    );
    sqlx::query(qp).bind(id_g).bind(nb).execute(p).await?;
    seed_exec(p, id_g, nb, None).await?;
    let mut rtx_b = p.begin().await?;
    let b1 = ig::converge_published_restoring_to_started(&mut rtx_b, nb, pub_r2s(id_g)).await?;
    rtx_b.commit().await?;
    assert!(b1.is_empty() && lc_of(p, id_g).await? == "restoring");

    settle_disp(p, id_g, op_g, &pre_g).await?;
    let mut rtx_b2 = p.begin().await?;
    let b2 = ig::converge_published_restoring_to_started(&mut rtx_b2, nb, pub_r2s(id_g)).await?;
    rtx_b2.commit().await?;
    assert_eq!((b2, lc_of(p, id_g).await?), (vec![id_g], "started".into()));
    Ok(())
}

/// 5) Deterministic 2-connection READ COMMITTED mid-scan `SKIP LOCKED` EPQ races.
#[tokio::test]
async fn r1b_mid_scan_skip_locked_epq_race_on_drain_and_gone_node() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(10).await? else {
        return Ok(());
    };
    let (p, n) = (&db.pool, seed_node(&db.pool).await?);
    mark_draining(p, n, "k8s-uid-rls").await?;

    let g1 = seed_sbx(p, Sub::Kubernetes, "starting", Some(n)).await?;
    let t1 = seed_sbx(p, Sub::Kubernetes, "starting", Some(n)).await?;
    let g2 = seed_sbx(p, Sub::Kubernetes, "started", Some(n)).await?;
    let t2 = seed_sbx(p, Sub::Kubernetes, "started", Some(n)).await?;
    let (k1, k2) = (0x5231_4201_i64, 0x5231_4202_i64);
    let role = format!("r1b_rls_{}", Uuid::now_v7().simple());
    let setup = format!(
        "CREATE ROLE {role} NOLOGIN NOSUPERUSER NOBYPASSRLS; GRANT USAGE ON SCHEMA public TO {role};
         GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO {role};
         GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO {role};
         ALTER TABLE sandboxes ENABLE ROW LEVEL SECURITY; DROP POLICY IF EXISTS r1b_gate ON sandboxes;
         CREATE POLICY r1b_gate ON sandboxes FOR ALL TO {role}
           USING (CASE WHEN id = '{}'::uuid THEN (pg_advisory_xact_lock_shared({k1}) IS NOT NULL)
                       WHEN id = '{}'::uuid THEN (pg_advisory_xact_lock_shared({k2}) IS NOT NULL)
                       ELSE TRUE END) WITH CHECK (TRUE);",
        g1.as_uuid(), g2.as_uuid()
    );
    sqlx::raw_sql(sqlx::AssertSqlSafe(setup.as_str()))
        .execute(p)
        .await?;
    let sr = format!("SET ROLE {role}");
    let opts = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .after_connect(move |c, _| {
            let s = sr.clone();
            Box::pin(async move {
                let q = sqlx::AssertSqlSafe(s.as_str());
                sqlx::query(q).execute(c).await?;
                Ok(())
            })
        });
    let (rp, mut gc) = (opts.connect(&db.database_url).await?, p.acquire().await?);
    sqlx::query(sql!("SET lock_timeout = '10s'"))
        .execute(&mut *gc)
        .await?;
    let wq = "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND NOT granted AND ((classid::bigint << 32) | objid::bigint) = $1)";
    let (lq, uq) = (
        sql!("SELECT pg_advisory_lock($1)"),
        sql!("SELECT pg_advisory_unlock($1)"),
    );

    macro_rules! rls_step {
        ($key:expr; $tgt:expr; $pool:ident => $body:expr) => {{
            sqlx::query(lq).bind($key).execute(&mut *gc).await?;
            let $pool = rp.clone();
            let h = tokio::spawn(async move { $body.await });
            wait_sql(p, wq, $key).await?;
            let (mut ttx, _) = lock_row_tx(p, $tgt).await?;
            let d = new_disp($tgt, n, 1).2;
            assert!(record_dispatch(&mut *ttx, &d).await?.is_some());
            ttx.commit().await?;
            sqlx::query(uq).bind($key).execute(&mut *gc).await?;
            tokio::time::timeout(LOCK_WAIT, h).await???
        }};
    }
    let ids1: Vec<SandboxId> = rls_step!(k1; t1; r => async move { let mut tx = r.begin().await?; let v = dr::abandon_stale_resident_sandboxes(&mut tx, n, age60(), &["starting"]).await?; tx.commit().await?; Ok::<_, sqlx::Error>(v.into_iter().map(|(i, _)| i).collect()) });
    assert!(ids1.contains(&g1) && !ids1.contains(&t1) && lc_of(p, t1).await? == "starting");
    let ids2: Vec<SandboxId> = rls_step!(k2; t2; r => async move { let mut tx = r.begin().await?; let v = dr::lock_failable_residents_on_gone_node(&mut *tx, n, &["started"]).await?; tx.commit().await?; Ok::<_, sqlx::Error>(v) });
    assert!(ids2.contains(&g2) && !ids2.contains(&t2));

    rp.close().await;
    let clean = format!(
        "DROP POLICY IF EXISTS r1b_gate ON sandboxes; ALTER TABLE sandboxes DISABLE ROW LEVEL SECURITY; REVOKE ALL PRIVILEGES ON ALL TABLES IN SCHEMA public FROM {role}; REVOKE ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public FROM {role}; REVOKE USAGE ON SCHEMA public FROM {role}; DROP ROLE {role};"
    );
    sqlx::raw_sql(sqlx::AssertSqlSafe(clean.as_str()))
        .execute(p)
        .await?;
    Ok(())
}

/// 6) EXPLAIN ANALYZE PK-probe plan checks in BOTH `force_custom_plan` and
///    `force_generic_plan` across every R1b guarded query with 500 dispatch rows.
#[tokio::test]
async fn r1b_explain_plans_use_pk_probe_in_both_cache_modes() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (p, n, age) = (&db.pool, seed_node(&db.pool).await?, age60());
    mark_draining(p, n, "k8s-uid-exp").await?;

    let sample = seed_sbx(p, Sub::Kubernetes, "restoring", Some(n)).await?;
    let (snap, _) = seed_snap(p, sample, n, "full", "suspend", -1).await?;
    seed_unrelated(p, n, 500).await?;
    let s_stop = seed_sbx(p, Sub::Kubernetes, "stopping", Some(n)).await?;
    let s_start = seed_sbx(p, Sub::Kubernetes, "starting", Some(n)).await?;
    let s_exec = seed_sbx(p, Sub::Kubernetes, "started", Some(n)).await?;
    let s_att = ActAtt::new();
    seed_exec(p, sample, n, None).await?;
    seed_exec(p, s_start, n, None).await?;
    seed_exec(p, s_exec, n, Some(s_att)).await?;
    let (_, s_art) = seed_snap(p, s_exec, n, "full", "suspend", -1).await?;
    let s_un1 = seed_sbx(p, Sub::Kubernetes, "restoring", None).await?;
    let s_un2 = seed_sbx(p, Sub::Kubernetes, "restoring", None).await?;

    let (nu, s, u) = (n.as_uuid(), sample.as_uuid(), s_un2.as_uuid());
    let (e, stp, a, att) = (
        s_exec.as_uuid(),
        s_stop.as_uuid(),
        s_art.as_uuid(),
        s_att.as_uuid(),
    );
    let (jf, js) = (pub_lc(s_stop, "failed"), pub_lc(s_stop, "stopped"));
    let (jp, jr) = (pub_lc(s_exec, "suspended"), pub_r2s(sample));
    let (ja, jb) = (pub_act(s_exec, s_att), pub_rb(s_exec, s_att));
    let (cand, stop_arr, mut cap) = (cap_cand(s_exec, s_art), [s_stop], p.acquire().await?);

    macro_rules! verify_rows {
        ($lbls:expr, $args:expr, $rows:expr) => {{
            assert_eq!($rows.len(), $lbls.len());
            for ((l, ag), (st, ty)) in $lbls.iter().zip($args.iter()).zip($rows.iter()) {
                verify_pk_plan(p, l, st, ty, ag, 2.0).await?;
            }
        }};
    }
    macro_rules! check_all {
        (conn; $lbls:expr; $args:expr; $c:ident => $call:expr) => {{
            cap.clear_cached_statements().await?;
            let $c = &mut *cap;
            let _ = $call.await?;
            let rows = capture_guarded(&mut cap, $lbls[0]).await?;
            verify_rows!($lbls, $args, rows);
        }};
        ($lbls:expr; $args:expr; $tx:ident => $call:expr) => {{
            cap.clear_cached_statements().await?;
            let mut $tx = cap.begin().await?;
            let _ = $call.await?;
            let rows = capture_guarded(&mut $tx, $lbls[0]).await?;
            $tx.rollback().await?;
            verify_rows!($lbls, $args, rows);
        }};
    }
    macro_rules! check { ($lbl:expr; $arg:expr; $tx:ident => $call:expr) => { check_all!([$lbl]; [$arg]; $tx => $call); }; }

    check_all!(conn; ["dr::abandon[EXISTS]", "dr::abandon[UPDATE]"]; [format!("'{nu}', 60, ARRAY['stopping']"), format!("'{nu}', 60, ARRAY['stopping'], ARRAY['{stp}'::uuid]")]; c => dr::abandon_stale_resident_sandboxes(c, n, age, &["starting"]));
    check_all!(conn; ["sw::fail_unrestorable[EXISTS]", "sw::fail_unrestorable[UPDATE]"]; [format!("'k8s', 60, '{u}', 'k8s'"), format!("'k8s', 60, '{u}', 'k8s'")]; c => sw::fail_unrestorable_restoring(c, s_un1, K8S, age));
    check_all!(["qr::converge_rb[SEL]", "qr::converge_rb[UPD]"]; [format!("'{e}', '{nu}'"), format!("'{e}', '{nu}', 'suspended', false, false")]; tx => qr::converge_activation_rollback(&mut *tx, n, s_exec, RecTarget::Suspended, false));
    check!("sw::fail_aged"; format!("'k8s', 'restoring', 60, '{s}'"); tx => sw::fail_aged_candidate(&mut *tx, sample, K8S, Life::Restoring, age, FailGuard::Aged));
    check!("sw::converge_restoring"; format!("'k8s', 60, '{s}', 'started', 'k8s'"); tx => sw::converge_restoring(&mut *tx, sample, K8S, Life::Started, age));
    check!("sw::revert_to_suspended"; format!("'k8s', 'restoring', 60, '{s}', NULL, 'k8s'"); tx => sw::revert_to_suspended(&mut *tx, sample, K8S, Life::Restoring, age, None));
    check!("dr::fail_gone_node"; format!("'{nu}', ARRAY['stopping'], 'k8s-uid-exp', ARRAY['{stp}'::uuid], 60, 'draining', 'k8s', ARRAY[]::uuid[]"); tx => dr::fail_resident_sandboxes_on_gone_node(&mut *tx, n, "draining", &["stopping"], Some("k8s-uid-exp"), &stop_arr, D60));
    check!("dr::lock_failable_gone"; format!("'{nu}', ARRAY['stopping'], 'k8s', ARRAY['{stp}'::uuid]"); tx => dr::lock_failable_residents_on_gone_node(&mut *tx, n, &["stopping"]));
    check!("ig::mark_failed"; format!("'{nu}', '{jf}'::jsonb, 'k8s', ARRAY['{stp}'::uuid]"); tx => ig::mark_published_failed(&mut tx, n, jf.clone()));
    check!("ig::converge_stopped"; format!("'{nu}', '{js}'::jsonb, ARRAY['{stp}'::uuid]"); tx => ig::converge_published_stopped(&mut tx, n, js.clone()));
    check!("ig::converge_r2s"; format!("'{nu}', '{jr}'::jsonb, 'activation_completed', 'k8s', ARRAY['{s}'::uuid]"); tx => ig::converge_published_restoring_to_started(&mut tx, n, jr.clone()));
    check!("ig::release_activations"; format!("'{nu}', '{ja}'::jsonb, 'activation_completed', ARRAY['{e}'::uuid]"); tx => ig::release_completed_activations(&mut tx, n, ja.clone()));
    check!("ig::finalize_suspended"; format!("ARRAY['{e}'::uuid], ARRAY[true], ARRAY[NULL::uuid], ARRAY[NULL::text], ARRAY[NULL::text], ARRAY[NULL::bigint], ARRAY[NULL::text], ARRAY[NULL::bool], ARRAY['{a}'::uuid]"); tx => ig::finalize_suspended_with_captures(&mut *tx, &cand));
    check!("qpub::lock_suspended"; format!("'{nu}', '{jp}'::jsonb, 'quarantine_recovery', 'sbx_manager', 'exact_suspend_artifact', 'exact_or_pre_quarantine_suspend_artifact', ARRAY['{e}'::uuid]"); tx => qpub::lock_suspended_projection_candidates(&mut *tx, n, jp.clone(), BINDS));
    check!("qrb::lock_activation_rb"; format!("'{nu}', '{jb}'::jsonb, 'quarantine_recovery', 'stopped', ARRAY['{e}'::uuid]"); tx => qrb::lock_activation_rollback_candidates(&mut *tx, n, jb.clone(), RKR, "stopped"));
    check!("sw::repair_failed_exec"; format!("'{}', 'k8s'", s_start.as_uuid()); tx => sw::repair_failed_active_execution(&mut *tx, s_start, Sub::Kubernetes));
    check!("qrb::retire_rb_exec"; format!("'{e}', 1, 'terminated', '{att}'"); tx => qrb::retire_rolled_back_execution(&mut tx, s_exec, 1, "terminated", s_att));
    check!("rsp::lock_candidates"; format!("'{}'", snap.as_uuid()); tx => rsp::lock_candidates(&mut *tx, snap));
    Ok(())
}
