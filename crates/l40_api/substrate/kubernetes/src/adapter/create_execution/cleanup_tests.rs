use crate::store::{CreatedPodCleanupOwnership as Own, DisarmCreatedPodAttemptOutcome as DisOut};
use crate::store::{K8sStore, PodWitness, SandboxExecutionRow as ExecRow};
use crate::{KubernetesSubstrate as K8sSub, test_fixtures::*};
use axum::http::{Method, StatusCode as SC};
use pplx_space_accounts::NodeId;
use pplx_space_k8s_ids::PodUid;
use pplx_space_sandbox_model::SandboxTransitionTargetState as Target;
use pplx_space_sandbox_model::{SandboxActivationAttemptId as AttId, SandboxId};
use pplx_space_sandbox_store::{create, delete, ingest, k8s_executions as ke};
use pplx_space_sandbox_test_fixtures::insert_unplaced_k8s_sandbox as ins_sbx;
use pplx_space_sql_locator::sql;
use pplx_space_substrate::*;
use sqlx::PgPool;
use std::sync::{Arc, Mutex, atomic::*};
use std::time::{Duration, Instant};
use tokio::sync::{Notify, oneshot};
use tokio::time::{Instant as TInst, sleep, timeout};
use tokio_util::sync::CancellationToken as CTok;
use uuid::Uuid;
const O: Ordering = Ordering::SeqCst;
const EXP_Q: &str = "UPDATE sandbox_k8s_executions SET activation_attempt_expires_at = NOW() - INTERVAL '1 second' WHERE sandbox_id = $1 AND active";
const RUN_Q: &str = "UPDATE sandbox_k8s_executions SET state = 'running', pod_uid = COALESCE(pod_uid, 'pod-late'), pod_ip = '10.0.0.42'::INET, activation_attempt_target_state = 'started', route_activation_id = COALESCE(route_activation_id, activation_attempt_id) WHERE sandbox_id = $1 AND active";
const UNPL_Q: &str = "UPDATE sandboxes SET placement='unplaced', active_node_id=NULL WHERE id=$1";
const SLK_Q: &str = "SELECT 1 FROM sandboxes WHERE id = $1 FOR UPDATE";
const PGL_Q: &str = "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE pid = $1 AND NOT granted)";
const R3_Q: &str = "SELECT activation_attempt_target_state, host(pod_ip), state FROM sandbox_k8s_executions WHERE sandbox_id=$1 AND active";
type Ts = time::OffsetDateTime;
type AttCol = (Option<String>, Option<Uuid>, bool, Ts, Option<Ts>);
type R3 = (Option<String>, Option<String>, String);
type TR = pplx_space_test_env::TestResult;
async fn lc(p: &PgPool, s: SandboxId) -> Option<String> {
    let q = sqlx::query_scalar(sql!("SELECT lifecycle FROM sandboxes WHERE id = $1"));
    q.bind(s.as_uuid()).fetch_optional(p).await.unwrap()
}
async fn del_uc(p: &PgPool, s: SandboxId, t: Option<Uuid>) -> bool {
    let mut tx = p.begin().await.unwrap();
    let f = create::delete_failed_create_if_unclaimed(&mut *tx, s, t);
    let ok = f.await.unwrap();
    (tx.commit().await.unwrap(), ok).1
}
async fn att_col(p: &PgPool, s: SandboxId) -> AttCol {
    sqlx::query_as(sql!("SELECT activation_attempt_target_state, activation_attempt_id, COALESCE(NOW() >= activation_attempt_expires_at, FALSE), updated_at, activation_attempt_expires_at FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active")).bind(s.as_uuid()).fetch_one(p).await.unwrap()
}
fn rcpt(s: SandboxId, g: i64, a: Uuid) -> serde_json::Value {
    serde_json::json!([{"sandbox_id": s.as_uuid(), "published_lifecycle": "started", "transition_receipt_kind": "activation_completed", "transition_receipt_execution_generation": g, "transition_receipt_activation_attempt_id": a, "transition_receipt_target_state": "started"}])
}
async fn drain(tt: &tokio_util::task::TaskTracker) {
    tt.close();
    timeout(Duration::from_secs(10), tt.wait()).await.unwrap();
}
async fn aexec(s: &K8sSub, id: SandboxId) -> Option<Option<String>> {
    let r = s.store.active_execution_status(id).await.unwrap();
    r.map(|e| e.pod_uid.map(|u| u.to_string()))
}
async fn set_uuid(p: &PgPool, s: SandboxId, lease: bool, u: Uuid) {
    sqlx::query(sql!("UPDATE sandboxes SET restore_lease_token = CASE WHEN $3 THEN $2 ELSE restore_lease_token END, restore_lease_expires_at = CASE WHEN $3 THEN NOW() + INTERVAL '60 seconds' ELSE restore_lease_expires_at END, placement = CASE WHEN $3 THEN 'unplaced' ELSE placement END, active_node_id = CASE WHEN $3 THEN NULL ELSE $2 END WHERE id = $1")).bind(s.as_uuid()).bind(u).bind(lease).execute(p).await.unwrap();
}
async fn run_q<'e, E: sqlx::PgExecutor<'e>>(e: E, q: &'static str, s: SandboxId) {
    let q = sqlx::query(sqlx::AssertSqlSafe(sql!(q))).bind(s.as_uuid());
    q.execute(e).await.unwrap();
}
async fn seed(p: &PgPool, st: &K8sStore, l: &str, att: AttId) -> (SandboxId, ExecRow) {
    let s = SandboxId::new();
    ins_sbx(p, s, l).await.unwrap();
    let f = st.begin_activation_execution_row(s, att, Target::Started);
    (s, f.await.unwrap())
}
fn wit<'a>(u: Option<&'a str>, r: &ExecRow) -> PodWitness<'a> {
    (u, r.updated_at, r.activation_attempt_expires_at)
}
type RelJh = tokio::task::JoinHandle<Result<Vec<SandboxId>, pplx_space_postgres_pool::DbError>>;
async fn spawn_rel_wait(p: &PgPool, nid: NodeId, rq: serde_json::Value) -> RelJh {
    macro_rules! step { [$($t:tt)*] => { $($t)* }; }
    step![let (pq, (ptx, prx)) = (p.clone(), oneshot::channel()); let jh = tokio::spawn(async move { let mut c = pq.acquire().await?; let pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()")).fetch_one(&mut *c).await?; let _ = ptx.send(pid); ingest::release_completed_activations(&mut *c, nid, rq).await }); let pid = prx.await.unwrap(); for i in 0..500 { if sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(sql!(PGL_Q))).bind(pid).fetch_one(p).await.unwrap() { return jh; } assert!(!jh.is_finished() && i < 499); sleep(Duration::from_millis(10)).await; } unreachable!();];
}
async fn assert_fenced(p: &PgPool, st: &K8sStore, sid: SandboxId) {
    run_q(p, EXP_Q, sid).await;
    let (tgt, orig, exp, _, _) = att_col(p, sid).await;
    let f = st.begin_activation_execution_row(sid, AttId::new(), Target::Started);
    let ok = matches!(f.await, Err(SubstrateError::ActivationInFlight { owner_attempt_id, .. }) if owner_attempt_id.as_uuid() == orig.unwrap());
    assert!(tgt.is_none() && exp && ok && att_col(p, sid).await.1 == orig);
}
fn pod_uid(name: &str, uid: &str, unsched: bool) -> k8s_openapi::api::core::v1::Pod {
    let c = unsched.then(|| serde_json::json!([{"type": "PodScheduled", "status": "False", "reason": "Unschedulable"}]));
    serde_json::from_value(serde_json::json!({"apiVersion": "v1", "kind": "Pod", "metadata": {"name": name, "namespace": "space", "uid": uid, "resourceVersion": "1"}, "status": {"phase": "Pending", "conditions": c}})).unwrap()
}
#[rstest::rstest]
#[tokio::test]
async fn failed_create_cleanup_bounds_delete_retries_throttling_and_bounds_store_write(
    #[values(
        "hdel", "udel", "tdel", "t429", "hsto", "pdhg", "cdel", "409s", "409r", "ambp", "dfk",
        "slck", "rphg"
    )]
    case: &'static str,
) -> TR {
    let db = pplx_space_db_test_fixtures::pg_test_db_with_max_connections(5).await?;
    let (sec, ms, dfk) = (Duration::from_secs, Duration::from_millis, case == "dfk");
    let (sid, ftok, lnid) = (SandboxId::new(), Uuid::now_v7(), NodeId::new());
    ins_sbx(&db.pool, sid, ["creating", "restoring"][usize::from(dfk)]).await?;
    run_q(&db.pool, UNPL_Q, sid).await;
    if matches!(case, "dfk" | "slck") {
        set_uuid(&db.pool, sid, dfk, [lnid.as_uuid(), ftok][usize::from(dfk)]).await;
    }
    #[derive(Default)]
    struct Hooks {
        cnt: [AtomicUsize; 2],
        nfy: [Notify; 3],
        flg: [AtomicBool; 2],
        pn: Mutex<(Option<String>, Vec<String>)>,
        dl: Mutex<(Option<Instant>, Vec<Instant>)>,
    }
    let h = Arc::new(Hooks::default());
    async fn sync(h: &Hooks) {
        h.nfy[0].notify_one();
        h.nfy[1].notified().await;
    }
    macro_rules! step { [$($t:tt)*] => { $($t)* }; }
    let (h_svc, pool, hd, hs) = (
        Arc::clone(&h),
        db.pool.clone(),
        matches!(case, "hdel" | "udel"),
        matches!(case, "hsto" | "dfk" | "slck"),
    );
    let (client, _) = scripted_kube_client_async(move |req| {
        let (h, dbp, ks) = (Arc::clone(&h_svc), pool.clone(), kube_status);
        async move {
            step![match req.method {
                Method::POST if case == "ambp" => ks(SC::SERVICE_UNAVAILABLE, "503"),
                Method::POST if case == "rphg" => (sync(&h).await, ks(SC::FORBIDDEN, "403")).1,
                Method::POST => {
                    let p = req.body.as_ref().unwrap()["metadata"]["name"]
                        .as_str()
                        .unwrap()
                        .to_owned();
                    h.pn.lock().unwrap().0 = Some(p.clone());
                    let mut pod = pod_uid(&p, &format!("{p}-uid"), false);
                    if matches!(case, "hsto" | "dfk") {
                        pod.spec.get_or_insert_default().node_name = Some("missing-node".into());
                        sync(&h).await;
                    }
                    pod_reply(&pod)
                }
                Method::GET if req.path.contains("/nodes/") => ks(SC::NOT_FOUND, "404"),
                Method::GET => {
                    if matches!(case, "slck" | "tdel") && h.cnt[1].fetch_add(1, O) == 0 {
                        if case == "tdel" {
                            run_q(&dbp, "UPDATE sandbox_k8s_executions SET activation_attempt_expires_at = NOW() + INTERVAL '330 milliseconds' WHERE sandbox_id = $1 AND active", sid).await;
                            h.dl.lock().unwrap().0 = Some(Instant::now() + ms(360));
                        }
                        sync(&h).await;
                    }
                    let pn = h.pn.lock().unwrap().0.clone().unwrap();
                    h.pn.lock().unwrap().1.push(req.path);
                    let suf = ["-uid", "-successor-uid"]
                        [usize::from(case == "409r" && h.cnt[0].load(O) > 0)];
                    pod_reply(&pod_uid(&pn, &format!("{pn}{suf}"), case == "udel" || hs))
                }
                Method::DELETE => {
                    let cap = h.pn.lock().unwrap().0.clone().unwrap();
                    let (wp, gu) = (
                        format!("/api/v1/namespaces/space/pods/{cap}"),
                        req.body
                            .as_ref()
                            .and_then(|v| v["preconditions"]["uid"].as_str()),
                    );
                    if req.path != wp || gu != Some(format!("{cap}-uid").as_str()) {
                        assert!(case == "cdel" && h.cnt[0].load(O) > 0, "DELETE mismatch");
                        return ks(SC::NOT_FOUND, "404");
                    }
                    let (a, pend) = (h.cnt[0].fetch_add(1, O), std::future::pending::<KubeReply>);
                    if hd && a == 0 {
                        let (tgt, aid, exp, _, _) = att_col(&dbp, sid).await;
                        h.flg[0].store(aid.is_some() && tgt.is_none() && !exp, O);
                    }
                    match (case, a) {
                        ("pdhg", 0) => (sync(&h).await, ks(SC::OK, "OK")).1,
                        ("cdel", 0) => (h.nfy[0].notify_one(), pend().await).1,
                        ("hdel" | "udel", 0) => pend().await,
                        ("hdel" | "udel", _) => {
                            let _ = (h.nfy[2].notify_one(), h.nfy[1].notified().await);
                            ks(SC::OK, "OK")
                        }
                        ("hsto", _) => {
                            let _ = (h.flg[1].store(true, O), h.nfy[2].notify_one());
                            pend().await
                        }
                        ("tdel", 0) => {
                            h.dl.lock().unwrap().1.push(Instant::now());
                            ks(SC::TOO_MANY_REQUESTS, "429")
                        }
                        ("tdel", _) => {
                            h.dl.lock().unwrap().1.push(Instant::now());
                            pend().await
                        }
                        ("409s" | "409r", _) => ks(SC::CONFLICT, "409"),
                        ("cdel" | "dfk" | "slck", _) => ks(SC::INTERNAL_SERVER_ERROR, "Err"),
                        ("t429", 0) => ks(SC::TOO_MANY_REQUESTS, "429"),
                        _ => ks(SC::OK, "OK"),
                    }
                }
                other => panic!("unexpected method {other}"),
            }]
        }
    });
    step![ let mut sub = substrate_with_inventory_caches_and_pool(vec![], vec![], db.pool.clone()); (sub.k8s.client, sub.k8s.create_data_plane_ready_timeout) = (client, sec(if hs { 10 } else { 30 })); let (cr_ms, fc_ms) = match case { "tdel" => (80, 1_200), "hsto" => (10_000, 120), "udel" | "dfk" | "slck" => (10_000, 500), _ => (120, 500) }; let nl = hs || matches!(case, "pdhg" | "rphg" | "tdel"); if matches!(case, "cdel" | "409s" | "dfk" | "hsto" | "tdel") { sub.store.revoked_cleanup_max_delay = Some(ms(250)); } let b = &mut sub.budgets; (b.bounded_failed_create_cleanup, b.create_ready, b.create_ready_phase_margin) = (true, ms(cr_ms), ms(60)); (b.preserve_decision, b.failed_create_cleanup, b.post_cleanup_store_write) = (ms(60), ms(fc_ms), ms([250, 120][usize::from(nl)])); let (qr_tx, qr_rx) = oneshot::channel(); let lock_task = nl.then(|| { let (pool, h, (rtx, mut rrx)) = (db.pool.clone(), Arc::clone(&h), oneshot::channel()); let jh = tokio::spawn(async move { tokio::select! { () = h.nfy[0].notified() => {} _ = &mut rrx => return }; if case == "slck" { run_q(&pool, RUN_Q, sid).await; } let mut tx = pool.begin().await.unwrap(); let aq = "SELECT 1 FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active FOR UPDATE"; if case == "slck" { let _ = (run_q(&mut *tx, SLK_Q, sid).await, run_q(&mut *tx, aq, sid).await); let rows = rcpt(sid, 1, att_col(&pool, sid).await.1.unwrap()); let jh = spawn_rel_wait(&pool, lnid, rows.clone()).await; let _ = qr_tx.send((lnid, rows, jh)); } else { let q = if matches!(case, "rphg" | "hsto" | "dfk") { aq } else { "SELECT 1 FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND pod_uid IS NOT NULL FOR UPDATE" }; run_q(&mut *tx, q, sid).await; } h.nfy[1].notify_one(); if case == "tdel" { sleep(ms(40)).await; } else { let _ = rrx.await; } let _ = tx.rollback().await; }); (rtx, jh) }); let inp = adapter_characterization_tests::CreateInputs::new(); let tref = inp.template_ref(); let mut req = inp.create_request(sid, &tref); req.restore_lease_token = dfk.then_some(ftok); if case == "cdel" { timeout(sec(5), async { tokio::select! { biased; () = h.nfy[0].notified() => {} r = sub.create_execution(req) => panic!("{:?}", r.err()) } }).await.unwrap(); drain(&sub.task_tracker).await; let u = h.pn.lock().unwrap().0.clone().map(|n| format!("{n}-uid")); assert!(h.cnt[0].load(O) >= 2 && aexec(&sub, sid).await.flatten() == u); return Ok(()); } let (t0, mut lock_task, mut qrec) = (Instant::now(), lock_task, None); let (outcome, elapsed, fg_dts) = (timeout(sec(5), sub.create_execution(req)).await, t0.elapsed(), std::mem::take(&mut h.dl.lock().unwrap().1)); let (p, st, rel) = (&db.pool, &sub.store, ingest::release_completed_activations); if case == "slck" { (qrec, _) = (Some(timeout(sec(5), qr_rx).await.unwrap().unwrap()), sleep(ms(950)).await); if let Some((tx, lh)) = lock_task.take() { let _ = (tx.send(()), lh.await.unwrap()); } } else if case == "hsto" { assert_eq!(h.cnt[0].load(O), 0); } let crm = case != "rphg" && timeout(sec(1), del_uc(p, sid, dfk.then_some(ftok))).await.unwrap(); if dfk { assert!(aexec(&sub, sid).await.flatten().is_none() && lc(p, sid).await.as_deref() == Some("restoring")); }; if let Some((tx, lh)) = lock_task { let _ = (tx.send(()), lh.await.unwrap()); }; if case == "hsto" { timeout(sec(3), h.nfy[2].notified()).await.unwrap(); } let (err, erow, sex) = (outcome.unwrap().err().unwrap(), aexec(&sub, sid).await, lc(p, sid).await.is_some()); let (dels, auid, pn) = (h.cnt[0].load(O), erow.as_ref().and_then(Option::as_deref), h.pn.lock().unwrap().0.clone().unwrap_or_default()); let (euid, sc5, wp) = (format!("{pn}-uid"), SC::INTERNAL_SERVER_ERROR, format!("/api/v1/namespaces/space/pods/{pn}")); let ok_e = [matches!(&err, SubstrateError::Failed { .. }), matches!(&err, SubstrateError::Timeout { .. })][usize::from(case == "t429")]; assert!(elapsed < ms([2_000, 1_500][usize::from(hd)]) && ok_e && (matches!(case, "t429" | "ambp" | "rphg") || ControllerError::from(err).status() == sc5)); let (dl2, eu) = (TInst::now() + sec(2), Some(euid.as_str())); let (dis, own, fg) = (|k, w| st.disarm_created_pod_attempt(k, w, dl2), |k, w, d| st.check_created_pod_cleanup_ownership(k, w, d), |s, g, a, c| st.forget_pod_tracking_if_generation_and_attempt(s, g, a, c, None)); let run_only = "UPDATE sandbox_k8s_executions SET state='running', pod_uid=COALESCE(pod_uid,'pod-late'), pod_ip='10.0.0.42'::INET, route_activation_id=COALESCE(route_activation_id,activation_attempt_id) WHERE sandbox_id=$1 AND active"; ];
    step![match case {
        "hdel" | "udel" => {
            assert!(
                dels >= 1
                    && auid == eu
                    && !crm
                    && sex
                    && h.flg[0].load(O)
                    && lc(p, sid).await.as_deref() == Some("creating")
            );
            timeout(sec(3), h.nfy[2].notified()).await.unwrap();
            assert_fenced(p, st, sid).await;
            let _ = (h.nfy[1].notify_one(), drain(&sub.task_tracker).await);
            assert!(h.cnt[0].load(O) == 2 && aexec(&sub, sid).await.is_none());
            let (u, a2) = (PodUid::parse("uid-bf-1")?, AttId::new());
            let (s2, cl) = seed(p, st, "creating", a2).await;
            run_q(p, "UPDATE sandbox_k8s_executions SET pod_uid='uid-bf-1', pod_ip='10.0.0.9'::INET, state='running' WHERE sandbox_id=$1 AND active", s2).await;
            let (g, ts, us, d, k) = (
                cl.generation,
                cl.updated_at,
                u.as_str(),
                DisOut::Disarmed,
                (s2, cl.generation, a2, None),
            );
            assert!(dis(k, wit(Some("uid-other"), &cl)).await? != d);
            let ow = own((s2, g, a2), (&u, ts), (sec(2), sec(3600))).await?;
            let r: R3 = sqlx::query_as(sqlx::AssertSqlSafe(sql!(R3_Q)))
                .bind(s2.as_uuid())
                .fetch_one(p)
                .await?;
            assert!(
                matches!(ow, Own::Unmatched)
                    && r.0.as_deref() == Some("started")
                    && r.1.as_deref() == Some("10.0.0.9")
                    && r.2 == "running"
            );
            let cpm = ke::pod_placement::claim_pod_materialization;
            assert!(cpm(&mut *p.acquire().await?, s2, g, Some(a2)).await?);
            let (b0, c2) = (
                !fg(s2, g, a2, Some((ts, None))).await?,
                att_col(p, s2).await,
            );
            let (b1, b2) = (
                dis(k, wit(Some(us), &cl)).await? != d && dis(k, wit(None, &cl)).await? != d,
                dis(k, (Some(us), c2.3, cl.activation_attempt_expires_at)).await? == d,
            );
            assert!(b0 && b1 && b2 && aexec(&sub, s2).await.flatten().as_deref() == Some(us));
            let (s3, c3) = seed(p, st, "creating", a2).await;
            run_q(p, "UPDATE sandbox_k8s_executions SET activation_attempt_expires_at = NOW() + INTERVAL '40 milliseconds' WHERE sandbox_id = $1 AND active", s3).await;
            let (e3, g3) = (att_col(p, s3).await.4, c3.generation);
            assert!(cpm(&mut *p.acquire().await?, s3, g3, None).await?);
            sleep(ms(55)).await;
            let (ok1, ok2) = (
                cpm(&mut *p.acquire().await?, s3, g3, None).await?,
                ke::materialize::record_pod_metadata(p, s3, g3, Some("uid-rep-2"), None).await?,
            );
            assert!(ok1 && ok2 && dis((s3, g3, a2, None), (None, c3.updated_at, e3)).await? != d);
            if case == "udel" {
                check_extra(p, &mut sub, None).await?;
            }
        }
        "tdel" => {
            let ub = h.dl.lock().unwrap().0.unwrap();
            assert!(
                !fg_dts.is_empty()
                    && fg_dts.len() <= 2
                    && fg_dts.iter().all(|&t| t <= ub)
                    && elapsed < ms(600)
            );
            drain(&sub.task_tracker).await;
            assert!(erow.is_some() && !crm && sex && att_col(p, sid).await.0.is_none());
        }
        "ambp" => {
            assert!(
                dels == 0
                    && erow.is_some()
                    && !crm
                    && lc(p, sid).await.as_deref() == Some("creating")
            );
            assert_fenced(p, st, sid).await;
            let (ar, nid) = (AttId::new(), NodeId::new());
            let (sr, cr) = seed(p, st, "creating", ar).await;
            let _ = (
                set_uuid(p, sr, false, nid.as_uuid()).await,
                run_q(p, EXP_Q, sr).await,
            );
            let er = att_col(p, sr).await.4;
            run_q(p, RUN_Q, sr).await;
            let (d, r) = (
                dis((sr, cr.generation, ar, None), (None, cr.updated_at, er)).await?,
                rel(p, nid, rcpt(sr, cr.generation, ar.as_uuid())).await?,
            );
            assert!(
                d == DisOut::Disarmed
                    && att_col(p, sr).await.0.is_none()
                    && r.is_empty()
                    && lc(p, sr).await.as_deref() == Some("creating")
            );
        }
        "hsto" | "dfk" => {
            let exp_lc = Some(["creating", "restoring"][usize::from(case == "dfk")]);
            assert!(!crm && sex && lc(p, sid).await.as_deref() == exp_lc);
            if case == "dfk" {
                let (tr, tb, ar) = (Uuid::now_v7(), Uuid::now_v7(), AttId::new());
                let (sr, cr) = seed(p, st, "restoring", ar).await;
                let _ = (
                    set_uuid(p, sr, true, tr).await,
                    assert!(!del_uc(p, sr, Some(tr)).await),
                    set_uuid(p, sr, true, tb).await,
                );
                let (g, w) = (cr.generation, wit(None, &cr));
                let (ok1, ok2, ok3) = (
                    dis((sr, g, ar, Some(tr)), w).await? == DisOut::UnmatchedOrSuperseded,
                    dis((sr, g, ar, Some(tb)), w).await? == DisOut::Disarmed,
                    att_col(p, sr).await.0.is_none() && fg(sr, g, ar, None).await?,
                );
                assert!(ok1 && ok2 && ok3 && del_uc(p, sr, Some(tb)).await);
            }
            if case == "hsto" {
                assert!(
                    h.flg[1].load(O)
                        && h.cnt[0].load(O) == 1
                        && aexec(&sub, sid).await.flatten().as_deref() == eu
                        && att_col(p, sid).await.0.is_none()
                );
            }
            drain(&sub.task_tracker).await;
            assert!(aexec(&sub, sid).await.flatten().as_deref() == eu && h.cnt[0].load(O) >= 1);
            let nid = NodeId::new();
            let _ = (
                set_uuid(p, sid, false, nid.as_uuid()).await,
                run_q(p, run_only, sid).await,
            );
            let (tgt, aid, _, _, _) = att_col(p, sid).await;
            assert!(
                tgt.is_none()
                    && rel(p, nid, rcpt(sid, 1, aid.unwrap())).await?.is_empty()
                    && lc(p, sid).await.as_deref() == exp_lc
            );
            delete::delete_with_dependents(&mut *p.acquire().await?, sid).await?;
            assert!(lc(p, sid).await.is_none());
        }
        "pdhg" => assert!(dels == 1 && !crm && sex && auid == eu),
        "409s" => {
            drain(&sub.task_tracker).await;
            let gp = h.pn.lock().unwrap().1.clone();
            assert!(
                gp.len() >= 2
                    && gp.iter().all(|x| x == &wp)
                    && !crm
                    && h.cnt[0].load(O) >= 2
                    && lc(p, sid).await.is_some()
                    && aexec(&sub, sid).await.flatten().as_deref() == eu
            );
        }
        "409r" => {
            let g = &h.pn.lock().unwrap().1;
            assert!(dels == 1 && erow.is_none() && !g.is_empty() && g.iter().all(|x| x == &wp));
        }
        "slck" => {
            let (nid, rows, jh) = qrec.unwrap();
            let _ = (jh.await.unwrap()?, drain(&sub.task_tracker).await);
            assert!(
                rel(p, nid, rows).await?.is_empty()
                    && aexec(&sub, sid).await.is_some()
                    && lc(p, sid).await.as_deref() == Some("creating")
            );
            check_extra(p, &mut sub, Some(nid)).await?;
        }
        "t429" => {
            assert!(dels == 2 && erow.is_none() && crm && !sex);
            const { assert!(!crate::budgets::SubstrateBudgets::DEFAULT.bounded_failed_create_cleanup) };
        }
        "rphg" => {
            drain(&sub.task_tracker).await;
            assert!(dels == 0 && aexec(&sub, sid).await.is_none());
        }
        _ => unreachable!(),
    }];
    Ok(())
}
async fn check_extra(p: &PgPool, sub: &mut K8sSub, nid: Option<NodeId>) -> TR {
    macro_rules! step { [$($t:tt)*] => { $($t)* }; }
    step![ let (sh, ms, s2) = (CTok::new(), Duration::from_millis, Duration::from_secs); let Some(nid) = nid else { let (um, am, dc) = (PodUid::parse("uid-bf-2")?, AttId::new(), Arc::new(AtomicUsize::new(0))); let (sm, cm) = seed(p, &sub.store, "creating", am).await; let ow = sub.store.check_created_pod_cleanup_ownership((sm, cm.generation, am), (&um, cm.updated_at), (s2(2), s2(1))).await?; let (c2, sc) = (Arc::clone(&dc), [SC::INTERNAL_SERVER_ERROR, SC::OK]); sub.k8s.client = scripted_kube_client(move |_: &KubeRequest| kube_status(sc[usize::from(c2.fetch_add(1, O) > 0)], "x")).0; let kw = ((sm, cm.generation, am, None), wit(Some(um.as_str()), &cm)); sub.store.retry_cancel_cleanup(&sub.k8s, (&cm.pod_name as &str, &um, ms(150)), kw, (true, false, true), &sh).await; assert!(matches!(ow, Own::Owned(_)) && dc.load(O) == 2 && aexec(sub, sm).await.is_none()); return Ok(()); }; let (a_so, mut tx_so) = (AttId::new(), p.begin().await?); let (s_so, c_so) = seed(p, &sub.store, "creating", a_so).await; let _ = (set_uuid(p, s_so, false, nid.as_uuid()).await, run_q(p, RUN_Q, s_so).await, run_q(&mut *tx_so, SLK_Q, s_so).await); let jso = spawn_rel_wait(p, nid, rcpt(s_so, c_so.generation, a_so.as_uuid())).await; let dso = sub.store.disarm_created_pod_attempt((s_so, c_so.generation, a_so, None), wit(None, &c_so), TInst::now() + s2(2)).await?; tx_so.rollback().await?; assert!(dso == DisOut::Disarmed && jso.await.unwrap()?.is_empty() && lc(p, s_so).await.as_deref() == Some("creating")); let pl = Some("pod-late"); for (m, wu) in [(0u8, None), (0, pl), (1, pl), (2, None), (3, None)] { let (al, a2, tok) = (AttId::new(), AttId::new(), (m == 3).then(Uuid::now_v7)); let (sl, cl) = seed(p, &sub.store, ["creating", "restoring"][usize::from(m == 3)], al).await; let (g, k) = (cl.generation, (sl, cl.generation, al, tok)); if let Some(t) = tok { set_uuid(p, sl, true, t).await; } let _ = (set_uuid(p, sl, false, nid.as_uuid()).await, run_q(p, RUN_Q, sl).await, run_q(p, EXP_Q, sl).await); assert!(ingest::release_completed_activations(p, nid, rcpt(sl, g, al.as_uuid())).await?.len() == 1 && lc(p, sl).await.as_deref() == Some("started")); use ke::{activation_fence as af, materialize::record_pod_metadata as rpm, pod_placement::claim_pod_materialization as cpm}; if m == 1 { let mut tx = p.begin().await?; assert!(af::claim_attempt_with_published_route(&mut *tx, sl, g, a2, "started", 60).await?.is_some() && af::complete_attempt(&mut *tx, sl, g, a2).await? == 1); tx.commit().await?; let (dc, pu) = (Arc::new(AtomicUsize::new(0)), PodUid::parse("pod-late")?); let d2 = Arc::clone(&dc); sub.k8s.client = scripted_kube_client(move |_: &KubeRequest| (d2.fetch_add(1, O), kube_status(SC::OK, "OK")).1).0; sub.store.retry_cancel_cleanup(&sub.k8s, (&cl.pod_name as &str, &pu, ms(150)), (k, wit(pl, &cl)), (false, false, false), &sh).await; assert_eq!(dc.load(O), 0); } else if m == 2 { assert!(cpm(&mut *p.acquire().await?, sl, g, None).await? && rpm(p, sl, g, Some("pod-repl"), Some("10.0.0.55")).await?); assert_eq!(sub.store.fence_late_started(k, None, TInst::now() + s2(2)).await, Some(false)); } else if wu.is_some() { sub.store.retry_revoke_failed_create_until_shutdown(k, wit(Some("pod-other"), &cl), &sh).await; assert_eq!(lc(p, sl).await.as_deref(), Some("started")); } sub.store.retry_revoke_failed_create_until_shutdown(k, wit(wu, &cl), &sh).await; if m == 0 && wu.is_none() { let mut tx = p.begin().await?; assert!(af::claim_attempt_with_published_route(&mut *tx, sl, g, a2, "started", 60).await?.is_none() && !cpm(&mut *tx, sl, g, None).await?); } assert_eq!(lc(p, sl).await.as_deref(), Some(["creating", "started", "started", "restoring"][m as usize])); } ];
    Ok(())
}
