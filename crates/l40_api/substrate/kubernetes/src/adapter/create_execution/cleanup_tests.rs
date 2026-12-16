use crate::store::{
    CleanupDeletingMarkOutcome as Dmo, CreatedPodCleanupOwnership as Own,
    DisarmCreatedPodAttemptOutcome as DisOut, K8sStore, PodWitness, SandboxExecutionRow as ExecRow,
};
use crate::{
    KubernetesSubstrate as K8sSub, metrics::sandbox::api::SandboxApiMetricIdentity as MId,
    test_fixtures::*,
};
use axum::http::{Method, StatusCode as SC};
use pplx_space_accounts::{Email, NodeId, OrgId, UserId};
use pplx_space_k8s_ids::PodUid;
use pplx_space_sandbox_model::{
    SandboxActivationAttemptId as AttId, SandboxId, SandboxTransitionTargetState as Target,
};
use pplx_space_sandbox_store::{create, delete, ingest, k8s_executions::pod_placement};
use pplx_space_sandbox_test_fixtures::insert_unplaced_k8s_sandbox as ins_sbx;
use pplx_space_sql_locator::sql;
use pplx_space_substrate::*;
use sqlx::PgPool;
use std::{
    sync::{Arc, Mutex, atomic::*},
    time::{Duration, Instant},
};
use tokio::{
    sync::{Notify, oneshot},
    time::{Instant as TInst, sleep, timeout},
};
use uuid::Uuid;
const O: Ordering = Ordering::SeqCst;
const EXP_Q: &str = "UPDATE sandbox_k8s_executions SET activation_attempt_expires_at = NOW() - INTERVAL '1 second' WHERE sandbox_id = $1 AND active";
const RUN_Q: &str = "UPDATE sandbox_k8s_executions SET state = 'running', pod_uid = COALESCE(pod_uid, 'pod-late'), pod_ip = '10.0.0.42'::INET, activation_attempt_target_state = 'started', route_activation_id = COALESCE(route_activation_id, activation_attempt_id) WHERE sandbox_id = $1 AND active";
const UNPL_Q: &str = "UPDATE sandboxes SET placement='unplaced', active_node_id=NULL WHERE id=$1";
type AttCol = (Option<String>, Option<Uuid>, bool, time::OffsetDateTime);
async fn lc(p: &PgPool, s: SandboxId) -> Option<String> {
    let q = sqlx::query_scalar(sql!("SELECT lifecycle FROM sandboxes WHERE id = $1"));
    q.bind(s.as_uuid()).fetch_optional(p).await.unwrap()
}
async fn del_uc(p: &PgPool, s: SandboxId, t: Option<Uuid>) -> bool {
    let mut tx = p.begin().await.unwrap();
    let ok = create::delete_failed_create_if_unclaimed(&mut *tx, s, t).await;
    tx.commit().await.unwrap();
    ok.unwrap()
}
async fn att_col(p: &PgPool, s: SandboxId) -> AttCol {
    sqlx::query_as(sql!("SELECT activation_attempt_target_state, activation_attempt_id, COALESCE(NOW() >= activation_attempt_expires_at, FALSE), updated_at FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active")).bind(s.as_uuid()).fetch_one(p).await.unwrap()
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
async fn lock_row(tx: &mut sqlx::Transaction<'_, sqlx::Postgres>, q: &'static str, s: SandboxId) {
    let r = sqlx::query(sqlx::AssertSqlSafe(sql!(q))).bind(s.as_uuid());
    r.fetch_one(&mut **tx).await.unwrap();
}
async fn exec_q(p: &PgPool, q: &'static str, s: SandboxId) {
    let r = sqlx::query(sqlx::AssertSqlSafe(sql!(q))).bind(s.as_uuid());
    r.execute(p).await.unwrap();
}
async fn seed(p: &PgPool, st: &K8sStore, l: &str, att: AttId) -> (SandboxId, ExecRow) {
    let s = SandboxId::new();
    ins_sbx(p, s, l).await.unwrap();
    let f = st.begin_activation_execution_row(s, att, Target::Started);
    (s, f.await.unwrap())
}
fn wit<'a>(u: Option<&'a str>, r: &ExecRow) -> PodWitness<'a> {
    (u, r.updated_at)
}
async fn assert_fenced(p: &PgPool, st: &K8sStore, sid: SandboxId) {
    exec_q(p, EXP_Q, sid).await;
    let (tgt, orig, exp, _) = att_col(p, sid).await;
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
) -> pplx_space_test_env::TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db_with_max_connections(5).await?;
    let (sec, ms) = (Duration::from_secs, Duration::from_millis);
    let u0 = UserId::from_uuid(Uuid::from_u128(16));
    let o0 = OrgId::from_uuid(Uuid::from_u128(1));
    let actor = ActorRef::new(u0, o0, Email::parse("user@example.com")?);
    let tpl = pplx_space_template_model::TemplateName::parse("seed")?;
    let tref = TemplateRef {
        template: &tpl,
        content_hash: Some("sha256:seed"),
        boot_mode: CreateBootMode::Fallthrough,
        runtime: "fc",
    };
    let res = SandboxResources {
        vcpu: None,
        memory_mib: None,
        disk_mib: None,
    };
    let (sid, ftok, lnid) = (SandboxId::new(), Uuid::now_v7(), NodeId::new());
    let lc0 = ["creating", "restoring"][usize::from(case == "dfk")];
    ins_sbx(&db.pool, sid, lc0).await?;
    exec_q(&db.pool, UNPL_Q, sid).await;
    let v = [lnid.as_uuid(), ftok][usize::from(case == "dfk")];
    if matches!(case, "dfk" | "slck") {
        set_uuid(&db.pool, sid, case == "dfk", v).await;
    }
    #[derive(Default)]
    struct Hooks {
        cnt: [AtomicUsize; 2],
        nfy: [Notify; 3],
        flg: [AtomicBool; 2],
        pn: Mutex<(Option<String>, Vec<String>)>,
        dl: Mutex<(Option<Instant>, Vec<Instant>)>,
    }
    impl Hooks {
        async fn sync(&self) {
            self.nfy[0].notify_one();
            self.nfy[1].notified().await;
        }
    }
    let h = Arc::new(Hooks::default());
    let (h_svc, pool) = (Arc::clone(&h), db.pool.clone());
    let hd = matches!(case, "hdel" | "udel");
    let hs = matches!(case, "hsto" | "dfk" | "slck");
    let (client, _) = scripted_kube_client_async(move |req| {
        let (h, dbp, ks) = (Arc::clone(&h_svc), pool.clone(), kube_status);
        async move {
            match req.method {
                Method::POST if case == "ambp" => ks(SC::SERVICE_UNAVAILABLE, "503"),
                Method::POST if case == "rphg" => {
                    h.sync().await;
                    ks(SC::FORBIDDEN, "403")
                }
                Method::POST => {
                    let b = req.body.as_ref().unwrap();
                    let p = b["metadata"]["name"].as_str().unwrap().to_owned();
                    h.pn.lock().unwrap().0 = Some(p.clone());
                    let mut pod = pod_uid(&p, &format!("{p}-uid"), false);
                    if matches!(case, "hsto" | "dfk") {
                        pod.spec.get_or_insert_default().node_name = Some("missing-node".into());
                        h.sync().await;
                    }
                    pod_reply(&pod)
                }
                Method::GET if req.path.contains("/nodes/") => ks(SC::NOT_FOUND, "404"),
                Method::GET => {
                    if matches!(case, "slck" | "tdel") && h.cnt[1].fetch_add(1, O) == 0 {
                        if case == "tdel" {
                            exec_q(&dbp, "UPDATE sandbox_k8s_executions SET activation_attempt_expires_at = NOW() + INTERVAL '330 milliseconds' WHERE sandbox_id = $1 AND active", sid).await;
                            h.dl.lock().unwrap().0 = Some(Instant::now() + ms(360));
                        }
                        h.sync().await;
                    }
                    let pn = h.pn.lock().unwrap().0.clone().unwrap();
                    h.pn.lock().unwrap().1.push(req.path);
                    let rep = usize::from(case == "409r" && h.cnt[0].load(O) > 0);
                    let suf = ["-uid", "-successor-uid"][rep];
                    pod_reply(&pod_uid(&pn, &format!("{pn}{suf}"), case == "udel" || hs))
                }
                Method::DELETE => {
                    let cap = h.pn.lock().unwrap().0.clone().unwrap();
                    let wp = format!("/api/v1/namespaces/space/pods/{cap}");
                    let wu = format!("{cap}-uid");
                    let gu = req
                        .body
                        .as_ref()
                        .and_then(|v| v["preconditions"]["uid"].as_str());
                    if req.path != wp || gu != Some(wu.as_str()) {
                        if case == "cdel" && h.cnt[0].load(O) > 0 {
                            return ks(SC::NOT_FOUND, "404");
                        }
                        panic!("DELETE mismatch: {} != {wp} / {gu:?} != {wu}", req.path);
                    }
                    let (a, pend) = (h.cnt[0].fetch_add(1, O), std::future::pending::<KubeReply>);
                    if hd && a == 0 {
                        let (tgt, aid, exp, _) = att_col(&dbp, sid).await;
                        h.flg[0].store(aid.is_some() && tgt.is_none() && !exp, O);
                    }
                    match (case, a) {
                        ("pdhg", 0) => {
                            h.sync().await;
                            ks(SC::OK, "OK")
                        }
                        ("cdel", 0) => {
                            h.nfy[0].notify_one();
                            pend().await
                        }
                        ("hdel" | "udel", 0) => pend().await,
                        ("hdel" | "udel", _) => {
                            h.nfy[1].notified().await;
                            ks(SC::OK, "OK")
                        }
                        ("hsto", _) => {
                            struct Live(Arc<Hooks>);
                            impl Drop for Live {
                                fn drop(&mut self) {
                                    self.0.flg[1].store(false, O);
                                }
                            }
                            h.flg[1].store(true, O);
                            let _g = Live(Arc::clone(&h));
                            h.nfy[2].notify_one();
                            pend().await
                        }
                        ("tdel", _) => {
                            h.dl.lock().unwrap().1.push(Instant::now());
                            ks(SC::TOO_MANY_REQUESTS, "429")
                        }
                        ("409s" | "409r", _) => ks(SC::CONFLICT, "409"),
                        ("cdel" | "dfk" | "slck", _) => ks(SC::INTERNAL_SERVER_ERROR, "Err"),
                        ("t429", 0) => ks(SC::TOO_MANY_REQUESTS, "429"),
                        _ => ks(SC::OK, "OK"),
                    }
                }
                other => panic!("unexpected method {other}"),
            }
        }
    });
    let mut sub = substrate_with_inventory_caches_and_pool(vec![], vec![], db.pool.clone());
    sub.k8s.client = client;
    if hs {
        sub.k8s.create_data_plane_ready_timeout = sec(10);
    }
    let (cr_ms, fc_ms) = match case {
        "tdel" => (80, 1_200),
        "hsto" => (10_000, 120),
        "udel" | "dfk" | "slck" => (10_000, 500),
        _ => (120, 500),
    };
    let nl = hs || matches!(case, "pdhg" | "rphg" | "tdel");
    let b = &mut sub.budgets;
    (
        b.create_ready,
        b.create_ready_phase_margin,
        b.preserve_decision,
    ) = (ms(cr_ms), ms(60), ms(60));
    (b.failed_create_cleanup, b.post_cleanup_store_write) =
        (ms(fc_ms), ms([250, 120][usize::from(nl)]));
    let (qr_tx, qr_rx) = oneshot::channel();
    let lock_task = nl.then(|| {
        let (pool, h, (rtx, mut rrx)) = (db.pool.clone(), Arc::clone(&h), oneshot::channel());
        let jh = tokio::spawn(async move {
            tokio::select! { () = h.nfy[0].notified() => {} _ = &mut rrx => return }
            if case == "slck" {
                exec_q(&pool, RUN_Q, sid).await;
            }
            let mut tx = pool.begin().await.unwrap();
            let aq = "SELECT 1 FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active FOR UPDATE";
            if case == "slck" {
                lock_row(&mut tx, "SELECT 1 FROM sandboxes WHERE id = $1 FOR UPDATE", sid).await;
                lock_row(&mut tx, aq, sid).await;
                let rows = rcpt(sid, 1, att_col(&pool, sid).await.1.unwrap());
                let (pq_p, rq) = (pool.clone(), rows.clone());
                let jh = tokio::spawn(async move { ingest::release_completed_activations(&pq_p, lnid, rq).await });
                let pq = sql!("SELECT EXISTS (SELECT 1 FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid WHERE NOT l.granted AND a.datname = current_database())");
                for i in 0..500 {
                    if sqlx::query_scalar::<_, bool>(pq).fetch_one(&pool).await.unwrap() {
                        break;
                    }
                    assert!(!jh.is_finished() && i < 499);
                    sleep(ms(10)).await;
                }
                let _ = qr_tx.send((lnid, rows, jh));
            } else {
                let q = if matches!(case, "rphg" | "hsto" | "dfk") { aq } else { "SELECT 1 FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND pod_uid IS NOT NULL FOR UPDATE" };
                lock_row(&mut tx, q, sid).await;
            }
            h.nfy[1].notify_one();
            if case == "tdel" { sleep(ms(40)).await; } else { let _ = rrx.await; }
            let _ = tx.rollback().await;
        });
        (rtx, jh)
    });
    let req = super::CreateExecutionRequest {
        metric_identity: MId::native("create"),
        sandbox_id: sid,
        actor: &actor,
        template_ref: &tref,
        resources: &res,
        disk_io_limits: Default::default(),
        env: &Default::default(),
        auto_lifecycle: &Default::default(),
        network_policy_override: None,
        network_policy_generation: 1,
        template_network_policy: &Default::default(),
        template_network_policy_generation: 1,
        restore_from: None,
        restore_lease_token: (case == "dfk").then_some(ftok),
        wait_until_ready: false,
        command_ready_wait: None,
        volume_encryption: false,
        node_pool: None,
        client_id: None,
    };
    if case == "cdel" {
        let f = async {
            tokio::select! { biased; () = h.nfy[0].notified() => {} r = sub.create_execution(req) => panic!("{:?}", r.err()) }
        };
        timeout(sec(5), f).await.unwrap();
        drain(&sub.task_tracker).await;
        let u =
            h.pn.lock()
                .unwrap()
                .0
                .as_deref()
                .map(|n| format!("{n}-uid"));
        assert!(h.cnt[0].load(O) >= 2 && aexec(&sub, sid).await.flatten() == u);
        return Ok(());
    }
    let t0 = Instant::now();
    let outcome = timeout(sec(5), sub.create_execution(req)).await;
    let elapsed = t0.elapsed();
    let fg_dts = std::mem::take(&mut h.dl.lock().unwrap().1);
    let (mut lock_task, mut qrec) = (lock_task, None);
    if case == "slck" {
        qrec = Some(timeout(sec(5), qr_rx).await.unwrap().unwrap());
        sleep(ms(950)).await;
        if let Some((tx, lh)) = lock_task.take() {
            let _ = (tx.send(()), lh.await.unwrap());
        }
    } else if case == "hsto" {
        timeout(sec(3), h.nfy[2].notified()).await.unwrap();
    }
    let ctrl = match case {
        "rphg" => Ok(false),
        _ => {
            timeout(
                sec(1),
                del_uc(&db.pool, sid, (case == "dfk").then_some(ftok)),
            )
            .await
        }
    };
    if case == "dfk" {
        assert!(aexec(&sub, sid).await.flatten().is_none());
        assert_eq!(lc(&db.pool, sid).await.as_deref(), Some("deleting"));
    }
    if let Some((tx, lh)) = lock_task {
        let _ = (tx.send(()), lh.await.unwrap());
    }
    let (err, crm) = (outcome.unwrap().err().unwrap(), ctrl.unwrap());
    assert!(elapsed < ms([2_000, 1_500][usize::from(hd)]));
    let erow = aexec(&sub, sid).await;
    let (sex, dels) = (lc(&db.pool, sid).await.is_some(), h.cnt[0].load(O));
    let auid = erow.as_ref().and_then(Option::as_deref);
    let pn = h.pn.lock().unwrap().0.clone().unwrap_or_default();
    let euid = format!("{pn}-uid");
    let wp = format!("/api/v1/namespaces/space/pods/{pn}");
    match case {
        "t429" => assert!(matches!(err, SubstrateError::Timeout { .. })),
        "ambp" | "rphg" => assert!(matches!(&err, SubstrateError::Failed { .. })),
        _ => assert!(
            matches!(&err, SubstrateError::Failed { .. })
                && ControllerError::from(err).status() == SC::INTERNAL_SERVER_ERROR
        ),
    }
    let (p, st, rel) = (&db.pool, &sub.store, ingest::release_completed_activations);
    let (dl2, eu) = (TInst::now() + sec(2), Some(euid.as_str()));
    let dis = |k, w| st.disarm_created_pod_attempt(k, w, dl2);
    let own = |k, w, d| st.check_created_pod_cleanup_ownership(k, w, d);
    let fg = |s, g, a, c| st.forget_pod_tracking_if_generation_and_attempt(s, g, a, c, None);
    match case {
        "hdel" | "udel" => {
            assert!(dels >= 1 && auid == eu && !crm && sex && h.flg[0].load(O));
            assert_eq!(lc(p, sid).await.as_deref(), Some("creating"));
            assert_fenced(p, st, sid).await;
            h.nfy[1].notify_one();
            drain(&sub.task_tracker).await;
            assert!(h.cnt[0].load(O) == 2 && aexec(&sub, sid).await.is_none());
            let (u, a2) = (PodUid::parse("uid-bf-1")?, AttId::new());
            let (s2, cl) = seed(p, st, "creating", a2).await;
            exec_q(p, "UPDATE sandbox_k8s_executions SET pod_uid='uid-bf-1', pod_ip='10.0.0.9'::INET, state='running' WHERE sandbox_id=$1 AND active", s2).await;
            let (g, ts, us) = (cl.generation, cl.updated_at, u.as_str());
            let (k, w2, d) = ((s2, g, a2, None), wit(Some(us), &cl), DisOut::Disarmed);
            assert!(dis(k, wit(Some("uid-other"), &cl)).await? != d);
            let ow = own((s2, g, a2), (&u, ts), (sec(2), sec(3600))).await?;
            let rq = sql!(
                "SELECT activation_attempt_target_state, host(pod_ip), state FROM sandbox_k8s_executions WHERE sandbox_id=$1 AND active"
            );
            let r: (Option<String>, Option<String>, String) =
                sqlx::query_as(rq).bind(s2.as_uuid()).fetch_one(p).await?;
            assert!(matches!(ow, Own::Unmatched) && r.0.as_deref() == Some("started"));
            assert!(r.1.as_deref() == Some("10.0.0.9") && r.2 == "running");
            let mut tx = p.begin().await?;
            assert!(pod_placement::claim_pod_materialization(&mut *tx, s2, g, Some(a2)).await?);
            tx.commit().await?;
            let mk = st.mark_failed_create_sandbox_deleting_for_cleanup(s2, g, a2, None, w2, dl2);
            assert!(
                mk.await? == Dmo::AttemptNoLongerEligible
                    && lc(p, s2).await.as_deref() == Some("creating")
            );
            assert!(
                !fg(s2, g, a2, Some((ts, None))).await?
                    && dis(k, w2).await? != d
                    && dis(k, wit(None, &cl)).await? != d
            );
            assert!(
                dis(k, (Some(us), att_col(p, s2).await.3)).await? == d
                    && aexec(&sub, s2).await.flatten().as_deref() == Some(us)
            );
            if case == "udel" {
                let (um, am) = (PodUid::parse("uid-bf-2")?, AttId::new());
                let (sm, cm) = seed(p, st, "creating", am).await;
                let ow = own(
                    (sm, cm.generation, am),
                    (&um, cm.updated_at),
                    (sec(2), sec(1)),
                )
                .await?;
                sub.k8s.client =
                    scripted_kube_client(|_| kube_status(SC::INTERNAL_SERVER_ERROR, "500")).0;
                let dr = sub.k8s_blocking_delete_sandbox_pod_if_uid(&cm.pod_name, &um);
                assert!(
                    matches!(ow, Own::Owned(_))
                        && dr.await.is_err()
                        && lc(p, sm).await.as_deref() == Some("creating")
                );
            }
        }
        "tdel" => {
            let ub = h.dl.lock().unwrap().0.unwrap();
            assert!(!fg_dts.is_empty() && fg_dts.len() <= 2 && fg_dts.iter().all(|&t| t <= ub));
            assert!(elapsed < ms(600));
            drain(&sub.task_tracker).await;
            assert!(erow.is_some() && !crm && sex && att_col(p, sid).await.0.is_none());
        }
        "ambp" => {
            assert!(dels == 0 && erow.is_some() && !crm);
            assert_eq!(lc(p, sid).await.as_deref(), Some("creating"));
            assert_fenced(p, st, sid).await;
            let (ar, nid) = (AttId::new(), NodeId::new());
            let (sr, cr) = seed(p, st, "creating", ar).await;
            set_uuid(p, sr, false, nid.as_uuid()).await;
            exec_q(p, RUN_Q, sr).await;
            assert!(dis((sr, cr.generation, ar, None), wit(None, &cr)).await? == DisOut::Disarmed);
            let r = rel(p, nid, rcpt(sr, cr.generation, ar.as_uuid())).await?;
            assert!(att_col(p, sr).await.0.is_none() && r.is_empty());
            assert_eq!(lc(p, sr).await.as_deref(), Some("creating"));
        }
        "hsto" | "dfk" => {
            assert!(!crm && sex && lc(p, sid).await.as_deref() == Some("deleting"));
            if case == "dfk" {
                let (tr, tb, ar) = (Uuid::now_v7(), Uuid::now_v7(), AttId::new());
                let (sr, cr) = seed(p, st, "restoring", ar).await;
                set_uuid(p, sr, true, tr).await;
                assert!(!del_uc(p, sr, Some(tr)).await);
                set_uuid(p, sr, true, tb).await;
                let (g, w) = (cr.generation, wit(None, &cr));
                assert!(dis((sr, g, ar, Some(tr)), w).await? == DisOut::UnmatchedOrSuperseded);
                assert!(dis((sr, g, ar, Some(tb)), w).await? == DisOut::Disarmed);
                let ok = att_col(p, sr).await.0.is_none() && fg(sr, g, ar, None).await?;
                assert!(ok && del_uc(p, sr, Some(tb)).await);
            }
            for i in 0..if case == "hsto" { 50 } else { 0 } {
                let done = aexec(&sub, sid).await.flatten().as_deref() == eu;
                assert!(h.flg[1].load(O) && h.cnt[0].load(O) == 1 && (done || i < 49));
                if done {
                    break;
                }
                sleep(ms(15)).await;
            }
            drain(&sub.task_tracker).await;
            assert!(aexec(&sub, sid).await.flatten().as_deref() == eu && h.cnt[0].load(O) >= 1);
            let nid = NodeId::new();
            set_uuid(p, sid, false, nid.as_uuid()).await;
            exec_q(p, RUN_Q, sid).await;
            let aid = att_col(p, sid).await.1.unwrap();
            let r = rel(p, nid, rcpt(sid, 1, aid)).await?;
            assert!(
                r.is_empty()
                    && att_col(p, sid).await.1.is_none()
                    && lc(p, sid).await.as_deref() == Some("deleting")
            );
            delete::delete_with_dependents(&mut *p.acquire().await?, sid).await?;
            assert!(lc(p, sid).await.is_none());
        }
        "pdhg" => assert!(dels == 1 && !crm && sex && auid == eu),
        "409s" => {
            drain(&sub.task_tracker).await;
            let gp = h.pn.lock().unwrap().1.clone();
            assert!(gp.len() >= 2 && gp.iter().all(|x| x == &wp) && !crm && h.cnt[0].load(O) >= 2);
            let ae = aexec(&sub, sid).await.flatten();
            assert!(lc(p, sid).await.is_some() && ae.as_deref() == eu);
        }
        "409r" => {
            let g = &h.pn.lock().unwrap().1;
            assert!(dels == 1 && erow.is_none() && !g.is_empty() && g.iter().all(|x| x == &wp));
        }
        "slck" => {
            let (nid, rows, jh) = qrec.unwrap();
            let _ = jh.await.unwrap()?;
            drain(&sub.task_tracker).await;
            assert!(rel(p, nid, rows).await?.is_empty() && aexec(&sub, sid).await.is_some());
            assert_ne!(lc(p, sid).await.as_deref(), Some("started"));
            use pplx_space_sandbox_store::k8s_executions::activation_fence as af;
            let sh = tokio_util::sync::CancellationToken::new();
            for suc in [false, true] {
                let (al, a2) = (AttId::new(), AttId::new());
                let (sl, cl) = seed(p, st, "creating", al).await;
                let g = cl.generation;
                set_uuid(p, sl, false, nid.as_uuid()).await;
                exec_q(p, RUN_Q, sl).await;
                exec_q(p, EXP_Q, sl).await;
                let rr = rel(p, nid, rcpt(sl, g, al.as_uuid())).await?;
                assert!(rr.len() == 1 && lc(p, sl).await.as_deref() == Some("started"));
                let rk = (sl, g, al, None);
                if suc {
                    let mut tx = p.begin().await?;
                    let b =
                        af::claim_attempt_with_published_route(&mut *tx, sl, g, a2, "started", 60);
                    assert!(
                        b.await?.is_some() && af::complete_attempt(&mut *tx, sl, g, a2).await? == 1
                    );
                    tx.commit().await?;
                }
                let ps = if suc {
                    &[(Some("pod-late"), "started")][..]
                } else {
                    &[(None, "started"), (Some("pod-late"), "deleting")]
                };
                for &(u, exp) in ps {
                    st.retry_revoke_failed_create_until_shutdown(rk, wit(u, &cl), &sh)
                        .await;
                    assert_eq!(lc(p, sl).await.as_deref(), Some(exp));
                }
            }
        }
        "t429" => assert!(dels == 2 && erow.is_none() && crm && !sex),
        "rphg" => {
            drain(&sub.task_tracker).await;
            assert!(dels == 0 && aexec(&sub, sid).await.is_none());
        }
        _ => unreachable!(),
    }
    Ok(())
}
