use crate::store::{
    CleanupDeletingMarkOutcome as Dmo, CreatedPodCleanupOwnership as Own,
    DisarmCreatedPodAttemptOutcome as DisOut, K8sStore,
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
use std::sync::{Arc, Mutex, atomic::*};
const O: Ordering = Ordering::SeqCst;
use std::time::{Duration, Instant};
use tokio::sync::{Notify, oneshot};
use tokio::time::{Instant as TInst, sleep, timeout};
use uuid::Uuid;
async fn sbx_lc(p: &PgPool, s: SandboxId) -> sqlx::Result<Option<String>> {
    let q = sqlx::query_scalar(sql!("SELECT lifecycle FROM sandboxes WHERE id = $1"));
    q.bind(s.as_uuid()).fetch_optional(p).await
}
async fn del_uc(p: &PgPool, s: SandboxId, t: Option<Uuid>) -> bool {
    create::delete_failed_create_if_unclaimed(&mut *p.acquire().await.unwrap(), s, t)
        .await
        .unwrap()
}
type AttCol = (Option<String>, Option<Uuid>, bool, time::OffsetDateTime);
async fn att_col(p: &PgPool, s: SandboxId) -> sqlx::Result<AttCol> {
    let q = sql!(
        "SELECT activation_attempt_target_state, activation_attempt_id, COALESCE(NOW() >= activation_attempt_expires_at, FALSE), updated_at FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active"
    );
    sqlx::query_as(q).bind(s.as_uuid()).fetch_one(p).await
}
fn rcpt(s: SandboxId, g: i64, a: Uuid) -> serde_json::Value {
    serde_json::json!([{"sandbox_id": s.as_uuid(), "published_lifecycle": "started", "transition_receipt_kind": "activation_completed", "transition_receipt_execution_generation": g, "transition_receipt_activation_attempt_id": a, "transition_receipt_target_state": "started"}])
}
const RUN_Q: &str = "UPDATE sandbox_k8s_executions SET state = 'running', pod_ip = '10.0.0.42'::INET, activation_attempt_target_state = 'started', route_activation_id = COALESCE(route_activation_id, activation_attempt_id) WHERE sandbox_id = $1 AND active";
async fn drain_cancel(tt: &tokio_util::task::TaskTracker) {
    tt.close();
    timeout(Duration::from_secs(10), tt.wait()).await.unwrap();
}
async fn active_exec(s: &K8sSub, id: SandboxId) -> Option<Option<String>> {
    let r = s.store.active_execution_status(id).await.expect("exec");
    r.map(|e| e.pod_uid.map(|u| u.to_string()))
}
async fn set_sbx_uuid(p: &PgPool, s: SandboxId, lease: bool, u: Uuid) {
    let q = sql!(
        "UPDATE sandboxes SET restore_lease_token = CASE WHEN $3 THEN $2 ELSE restore_lease_token END, restore_lease_expires_at = CASE WHEN $3 THEN NOW() + INTERVAL '60 seconds' ELSE restore_lease_expires_at END, placement = CASE WHEN $3 THEN 'unplaced' ELSE placement END, active_node_id = CASE WHEN $3 THEN NULL ELSE $2 END WHERE id = $1"
    );
    let q = sqlx::query(q).bind(s.as_uuid()).bind(u).bind(lease);
    q.execute(p).await.unwrap();
}
async fn lock_row(tx: &mut sqlx::Transaction<'_, sqlx::Postgres>, q: &'static str, s: SandboxId) {
    let r = sqlx::query(sqlx::AssertSqlSafe(sql!(q))).bind(s.as_uuid());
    r.fetch_one(&mut **tx).await.unwrap();
}
type ExecRow = crate::store::SandboxExecutionRow;
async fn exec_q(p: &PgPool, q: &'static str, s: SandboxId) {
    sqlx::query(sqlx::AssertSqlSafe(sql!(q)))
        .bind(s.as_uuid())
        .execute(p)
        .await
        .unwrap();
}
async fn seed_claim(p: &PgPool, st: &K8sStore, lc: &str, att: AttId) -> (SandboxId, ExecRow) {
    let s = SandboxId::new();
    ins_sbx(p, s, lc).await.unwrap();
    let r = st
        .begin_activation_execution_row(s, att, Target::Started)
        .await
        .unwrap();
    (s, r)
}
fn pod_with_uid(name: &str, uid: &str, unsched: bool) -> k8s_openapi::api::core::v1::Pod {
    let c = unsched.then(|| serde_json::json!([{"type": "PodScheduled", "status": "False", "reason": "Unschedulable"}]));
    serde_json::from_value(serde_json::json!({"apiVersion": "v1", "kind": "Pod", "metadata": {"name": name, "namespace": "space", "uid": uid, "resourceVersion": "1"}, "status": {"phase": "Pending", "conditions": c}})).expect("pod")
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
    let template_ref = TemplateRef {
        template: &tpl,
        content_hash: Some("sha256:seed"),
        boot_mode: CreateBootMode::Fallthrough,
        runtime: "fc",
    };
    let resources = SandboxResources {
        vcpu: None,
        memory_mib: None,
        disk_mib: None,
    };
    let (sid, fork_tok, lock_nid) = (SandboxId::new(), Uuid::now_v7(), NodeId::new());
    let lc = if case == "dfk" {
        "restoring"
    } else {
        "creating"
    };
    ins_sbx(&db.pool, sid, lc).await?;
    let u = "UPDATE sandboxes SET placement='unplaced', active_node_id=NULL WHERE id=$1";
    exec_q(&db.pool, u, sid).await;
    let v = if case == "dfk" {
        fork_tok
    } else {
        lock_nid.as_uuid()
    };
    if matches!(case, "dfk" | "slck") {
        set_sbx_uuid(&db.pool, sid, case == "dfk", v).await;
    }
    #[derive(Default)]
    struct Hooks {
        dels: AtomicUsize,
        gets: AtomicUsize,
        get_seen: Notify,
        locked: Notify,
        disarmed_live: AtomicBool,
        pod_name: Mutex<Option<String>>,
        get_paths: Mutex<Vec<String>>,
        del_seen: Notify,
        del_live: AtomicBool,
        lease_dl: Mutex<Option<Instant>>,
        del_times: Mutex<Vec<Instant>>,
    }
    impl Hooks {
        async fn sync(&self) {
            self.get_seen.notify_one();
            self.locked.notified().await;
        }
    }
    let h = Arc::new(Hooks::default());
    let (h_svc, pool) = (Arc::clone(&h), db.pool.clone());
    let hung_del = matches!(case, "hdel" | "udel");
    let hung_sw = matches!(case, "hsto" | "dfk" | "slck");
    let (client, _) = scripted_kube_client_async(move |req| {
        let (h, db_pool, ks) = (Arc::clone(&h_svc), pool.clone(), kube_status);
        async move {
            match req.method {
                Method::POST => {
                    if case == "ambp" {
                        return ks(SC::SERVICE_UNAVAILABLE, "503");
                    }
                    if case == "rphg" {
                        h.sync().await;
                        return ks(SC::FORBIDDEN, "403");
                    }
                    let b = req.body.as_ref().unwrap();
                    let p = b["metadata"]["name"].as_str().unwrap().to_owned();
                    *h.pod_name.lock().unwrap() = Some(p.clone());
                    let mut pod = pod_with_uid(&p, &format!("{p}-uid"), false);
                    if case == "hsto" {
                        pod.spec.get_or_insert_default().node_name = Some("missing-node".into());
                        h.sync().await;
                    }
                    pod_reply(&pod)
                }
                Method::GET => {
                    if req.path.contains("/nodes/") {
                        return ks(SC::NOT_FOUND, "404");
                    }
                    if ((hung_sw && case != "hsto") || case == "tdel")
                        && h.gets.fetch_add(1, O) == 0
                    {
                        if case == "tdel" {
                            exec_q(&db_pool, "UPDATE sandbox_k8s_executions SET activation_attempt_expires_at = NOW() + INTERVAL '330 milliseconds' WHERE sandbox_id = $1 AND active", sid).await;
                            *h.lease_dl.lock().unwrap() = Some(Instant::now() + ms(360));
                        }
                        h.sync().await;
                    }
                    let pn = h.pod_name.lock().unwrap().clone().expect("GET after POST");
                    h.get_paths.lock().unwrap().push(req.path.clone());
                    let rep = case == "409r" && h.dels.load(O) > 0;
                    let suf = if rep { "-successor-uid" } else { "-uid" };
                    pod_reply(&pod_with_uid(
                        &pn,
                        &format!("{pn}{suf}"),
                        case == "udel" || hung_sw,
                    ))
                }
                Method::DELETE => {
                    let cap = h.pod_name.lock().unwrap().clone().expect("DELETE");
                    let (wp, wu) = (
                        format!("/api/v1/namespaces/space/pods/{cap}"),
                        format!("{cap}-uid"),
                    );
                    let gu = req
                        .body
                        .as_ref()
                        .and_then(|v| v["preconditions"]["uid"].as_str());
                    if req.path != wp || gu != Some(wu.as_str()) {
                        if case == "cdel" && h.dels.load(O) > 0 {
                            return ks(SC::NOT_FOUND, "404");
                        }
                        panic!("DELETE mismatch: {} != {wp} / {gu:?} != {wu}", req.path);
                    }
                    let (a, pend) = (h.dels.fetch_add(1, O), std::future::pending::<KubeReply>);
                    if hung_del && a == 0 {
                        let (tgt, aid, exp, _) = att_col(&db_pool, sid).await.expect("row");
                        h.disarmed_live
                            .store(aid.is_some() && tgt.is_none() && !exp, O);
                    }
                    match (case, a) {
                        ("pdhg", 0) => {
                            h.sync().await;
                            ks(SC::OK, "OK")
                        }
                        ("cdel", 0) => {
                            h.get_seen.notify_one();
                            pend().await
                        }
                        ("hdel" | "udel", 0) => pend().await,
                        ("hdel" | "udel", _) => {
                            h.locked.notified().await;
                            ks(SC::OK, "OK")
                        }
                        ("hsto", _) => {
                            struct Live(Arc<Hooks>);
                            impl Drop for Live {
                                fn drop(&mut self) {
                                    self.0.del_live.store(false, O);
                                }
                            }
                            h.del_live.store(true, O);
                            let _g = Live(Arc::clone(&h));
                            h.del_seen.notify_one();
                            pend().await
                        }
                        ("tdel", _) => {
                            h.del_times.lock().unwrap().push(Instant::now());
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
    if hung_sw {
        sub.k8s.create_data_plane_ready_timeout = sec(10);
    }
    let (cr_ms, fc_ms) = match case {
        "tdel" => (80, 1_200),
        "hsto" => (10_000, 120),
        "udel" | "dfk" | "slck" => (10_000, 500),
        _ => (120, 500),
    };
    let need_lock = hung_sw || matches!(case, "pdhg" | "rphg" | "tdel");
    sub.budgets = crate::budgets::SubstrateBudgets {
        create_ready: ms(cr_ms),
        create_ready_phase_margin: ms(60),
        preserve_decision: ms(60),
        failed_create_cleanup: ms(fc_ms),
        post_cleanup_store_write: ms(if need_lock { 120 } else { 250 }),
        ..sub.budgets
    };
    let (qr_tx, qr_rx) = oneshot::channel();
    let lock_task = need_lock.then(|| {
        let (pool, h, (rtx, mut rrx)) = (db.pool.clone(), Arc::clone(&h), oneshot::channel());
        (rtx, tokio::spawn(async move {
            tokio::select! { () = h.get_seen.notified() => {} _ = &mut rrx => return }
            if case == "slck" { exec_q(&pool, RUN_Q, sid).await; }
            let mut tx = pool.begin().await.expect("begin lock tx");
            let aq = "SELECT 1 FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active FOR UPDATE";
            if case == "slck" {
                lock_row(&mut tx, "SELECT 1 FROM sandboxes WHERE id = $1 FOR UPDATE", sid).await;
                lock_row(&mut tx, aq, sid).await;
                let rows = rcpt(sid, 1, att_col(&pool, sid).await.unwrap().1.expect("att"));
                let (pq_p, rq) = (pool.clone(), rows.clone());
                let jh = tokio::spawn(async move { ingest::release_completed_activations(&pq_p, lock_nid, rq).await });
                let pq = sql!("SELECT EXISTS (SELECT 1 FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid WHERE NOT l.granted AND a.datname = current_database())");
                for i in 0..500 {
                    if sqlx::query_scalar::<_, bool>(pq).fetch_one(&pool).await.unwrap() { break; }
                    assert!(!jh.is_finished() && i < 499);
                    sleep(ms(10)).await;
                }
                let _ = qr_tx.send((lock_nid, rows, jh));
            } else {
                let q = if matches!(case, "rphg" | "hsto") { aq } else { "SELECT 1 FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND pod_uid IS NOT NULL FOR UPDATE" };
                lock_row(&mut tx, q, sid).await;
            }
            h.locked.notify_one();
            if case == "tdel" { sleep(ms(40)).await; } else { let _ = rrx.await; }
            let _ = tx.rollback().await;
        }))
    });
    let request = super::CreateExecutionRequest {
        metric_identity: MId::native("create"),
        sandbox_id: sid,
        actor: &actor,
        template_ref: &template_ref,
        resources: &resources,
        disk_io_limits: Default::default(),
        env: &Default::default(),
        auto_lifecycle: &Default::default(),
        network_policy_override: None,
        network_policy_generation: 1,
        template_network_policy: &Default::default(),
        template_network_policy_generation: 1,
        restore_from: None,
        restore_lease_token: (case == "dfk").then_some(fork_tok),
        wait_until_ready: false,
        command_ready_wait: None,
        volume_encryption: false,
        node_pool: None,
        client_id: None,
    };
    if case == "cdel" {
        let f = async {
            tokio::select! { biased; () = h.get_seen.notified() => {} r = sub.create_execution(request) => panic!("{:?}", r.err()) }
        };
        timeout(sec(5), f).await.unwrap();
        drain_cancel(&sub.task_tracker).await;
        let u = h
            .pod_name
            .lock()
            .unwrap()
            .as_deref()
            .map(|n| format!("{n}-uid"));
        assert!(h.dels.load(O) >= 2 && active_exec(&sub, sid).await.flatten() == u);
        return Ok(());
    }
    let t0 = Instant::now();
    let (outcome, elapsed) = (
        timeout(sec(5), sub.create_execution(request)).await,
        t0.elapsed(),
    );
    let fg_del_times = std::mem::take(&mut *h.del_times.lock().unwrap());
    let (mut lock_task, mut queued_receipt) = (lock_task, None);
    if case == "slck" {
        queued_receipt = Some(timeout(sec(5), qr_rx).await.unwrap().unwrap());
        sleep(ms(950)).await;
        let (tx, lh) = lock_task.take().unwrap();
        let _ = tx.send(());
        lh.await.unwrap();
    } else if case == "hsto" {
        timeout(sec(3), h.del_seen.notified()).await.unwrap();
    }
    let fk = (case == "dfk").then_some(fork_tok);
    let ctrl = match case {
        "rphg" => Ok(false),
        _ => timeout(sec(1), del_uc(&db.pool, sid, fk)).await,
    };
    if let Some((tx, lh)) = lock_task {
        let _ = tx.send(());
        lh.await.unwrap();
    }
    let (err, ctrl_rm) = (
        outcome.expect("watchdog").err().expect("Err"),
        ctrl.expect("ctrl"),
    );
    assert!(elapsed < ms(if hung_del { 1_500 } else { 2_000 }));
    let (exec_row, sbx_ex) = (
        active_exec(&sub, sid).await,
        sbx_lc(&db.pool, sid).await?.is_some(),
    );
    let (active_uid, dels) = (exec_row.as_ref().and_then(Option::as_deref), h.dels.load(O));
    let pn = h.pod_name.lock().unwrap().clone().unwrap_or_default();
    let exp_uid = format!("{pn}-uid");
    let pod_wp = format!("/api/v1/namespaces/space/pods/{pn}");
    match case {
        "t429" => assert!(matches!(err, SubstrateError::Timeout { .. })),
        "ambp" | "rphg" => assert!(matches!(&err, SubstrateError::Failed { .. })),
        _ => assert!(
            matches!(&err, SubstrateError::Failed { .. })
                && ControllerError::from(err).status() == SC::INTERNAL_SERVER_ERROR
        ),
    }
    let (p, st, dl2) = (&db.pool, &sub.store, TInst::now() + sec(2));
    let dis = |k, w| st.disarm_created_pod_attempt(k, w, dl2);
    let own = |k, w, d| st.check_created_pod_cleanup_ownership(k, w, d);
    let fg = |s, g, a, c| st.forget_pod_tracking_if_generation_and_attempt(s, g, a, c, None);
    match case {
        "hdel" | "udel" => {
            assert!(dels >= 1 && active_uid == Some(exp_uid.as_str()) && !ctrl_rm && sbx_ex);
            assert!(h.disarmed_live.load(O));
            h.locked.notify_one();
            drain_cancel(&sub.task_tracker).await;
            assert!(h.dels.load(O) == 2 && active_exec(&sub, sid).await.is_none());
            let (u, a2) = (PodUid::parse("uid-bf-1")?, AttId::new());
            let (s2, cl) = seed_claim(p, st, "creating", a2).await;
            exec_q(p, "UPDATE sandbox_k8s_executions SET pod_uid='uid-bf-1', pod_ip='10.0.0.9'::INET, state='running' WHERE sandbox_id=$1 AND active", s2).await;
            let (g, ts, us) = (cl.generation, cl.updated_at, u.as_str());
            let (k, w2, d) = ((s2, g, a2, None), (Some(us), ts), DisOut::Disarmed);
            assert!(dis(k, (Some("uid-other"), ts)).await? != d && dis(k, (None, ts)).await? != d);
            let ow = own((s2, g, a2), (&u, ts), (sec(2), sec(3600))).await?;
            let rq = sql!(
                "SELECT activation_attempt_target_state, host(pod_ip), state FROM sandbox_k8s_executions WHERE sandbox_id=$1 AND active"
            );
            let r: (Option<String>, Option<String>, String) =
                sqlx::query_as(rq).bind(s2.as_uuid()).fetch_one(p).await?;
            assert!(
                matches!(ow, Own::Unmatched)
                    && r == (
                        Some("started".into()),
                        Some("10.0.0.9".into()),
                        "running".into()
                    )
            );
            let mut tx = p.begin().await?;
            assert!(pod_placement::claim_pod_materialization(&mut *tx, s2, g, Some(a2)).await?);
            tx.commit().await?;
            let mk = st
                .mark_failed_create_sandbox_deleting_for_cleanup(s2, g, a2, None, w2, dl2)
                .await?;
            assert!(
                mk == Dmo::AttemptNoLongerEligible
                    && sbx_lc(p, s2).await?.as_deref() == Some("creating")
            );
            assert!(!fg(s2, g, a2, Some((ts, None))).await?);
            assert!(dis(k, w2).await? != d && dis(k, (None, ts)).await? != d);
            assert!(dis(k, (Some(us), att_col(p, s2).await?.3)).await? == d);
            assert_eq!(active_exec(&sub, s2).await.flatten().as_deref(), Some(us));
            if case == "udel" {
                let (um, am) = (PodUid::parse("uid-bf-2")?, AttId::new());
                let (sm, cm) = seed_claim(p, st, "creating", am).await;
                let ow = own(
                    (sm, cm.generation, am),
                    (&um, cm.updated_at),
                    (sec(2), sec(1)),
                )
                .await?;
                sub.k8s.client =
                    scripted_kube_client(|_| kube_status(SC::INTERNAL_SERVER_ERROR, "500")).0;
                let dr = sub
                    .k8s_blocking_delete_sandbox_pod_if_uid(&cm.pod_name, &um)
                    .await;
                assert!(matches!(ow, Own::Owned(_)) && dr.is_err());
                assert_eq!(sbx_lc(p, sm).await?.as_deref(), Some("creating"));
            }
        }
        "tdel" => {
            let (ub, dts) = (h.lease_dl.lock().unwrap().expect("dl"), fg_del_times);
            assert!(!dts.is_empty() && dts.len() <= 2 && dts.iter().all(|&t| t <= ub));
            assert!(elapsed < ms(600) && exec_row.is_some() && !ctrl_rm && sbx_ex);
            let ae = AttId::new();
            let (se, ce) = seed_claim(p, st, "creating", ae).await;
            assert!(
                dis((se, ce.generation, ae, None), (None, ce.updated_at)).await?
                    == DisOut::Disarmed
            );
            exec_q(p, "UPDATE sandbox_k8s_executions SET activation_attempt_expires_at = NOW() - INTERVAL '1 second' WHERE sandbox_id = $1 AND active", se).await;
            let (tgt, orig, exp, _) = att_col(p, se).await?;
            assert!(sbx_lc(p, se).await?.as_deref() == Some("creating") && tgt.is_none() && exp);
            let sc = st
                .begin_activation_execution_row(se, AttId::new(), Target::Started)
                .await;
            assert!(sc.is_err() && att_col(p, se).await?.1 == orig);
        }
        "hsto" | "dfk" => {
            assert!(!ctrl_rm && sbx_ex && sbx_lc(p, sid).await?.as_deref() == Some("deleting"));
            if case == "dfk" {
                let (tr, tb, ar) = (Uuid::now_v7(), Uuid::now_v7(), AttId::new());
                let (sr, cr) = seed_claim(p, st, "restoring", ar).await;
                set_sbx_uuid(p, sr, true, tr).await;
                assert!(!del_uc(p, sr, Some(tr)).await);
                set_sbx_uuid(p, sr, true, tb).await;
                let (g, w) = (cr.generation, (None, cr.updated_at));
                assert!(dis((sr, g, ar, Some(tr)), w).await? == DisOut::UnmatchedOrSuperseded);
                assert!(dis((sr, g, ar, Some(tb)), w).await? == DisOut::Disarmed);
                assert!(att_col(p, sr).await?.0.is_none() && fg(sr, g, ar, None).await?);
                assert!(del_uc(p, sr, Some(tb)).await);
            }
            let eu = Some(exp_uid.as_str());
            if case == "hsto" {
                for i in 0..50 {
                    assert!(h.del_live.load(O) && i < 49);
                    if active_exec(&sub, sid).await.flatten().as_deref() == eu {
                        break;
                    }
                    sleep(ms(15)).await;
                }
            }
            drain_cancel(&sub.task_tracker).await;
            if case == "hsto" {
                let u = active_exec(&sub, sid).await.flatten();
                assert!(u.as_deref() == Some(exp_uid.as_str()) && h.dels.load(O) == 1);
            }
            let nid = NodeId::new();
            set_sbx_uuid(p, sid, false, nid.as_uuid()).await;
            exec_q(p, RUN_Q, sid).await;
            let aid = att_col(p, sid).await?.1.expect("armed");
            let rel = ingest::release_completed_activations(p, nid, rcpt(sid, 1, aid)).await?;
            assert!(rel.is_empty() && att_col(p, sid).await?.1.is_none());
            assert_eq!(sbx_lc(p, sid).await?.as_deref(), Some("deleting"));
            delete::delete_with_dependents(&mut *p.acquire().await?, sid).await?;
            assert!(sbx_lc(p, sid).await?.is_none());
        }
        "pdhg" => assert!(dels == 1 && !ctrl_rm && sbx_ex && active_uid == Some(exp_uid.as_str())),
        "409s" => {
            drain_cancel(&sub.task_tracker).await;
            let gp = h.get_paths.lock().unwrap().clone();
            assert!(
                gp.len() >= 2 && gp.iter().all(|x| x == &pod_wp) && !ctrl_rm && h.dels.load(O) >= 2
            );
            assert!(
                sbx_lc(p, sid).await?.is_some()
                    && active_exec(&sub, sid).await.flatten().as_deref() == Some(exp_uid.as_str())
            );
        }
        "409r" => {
            let gp = h.get_paths.lock().unwrap();
            assert!(
                dels == 1
                    && exec_row.is_none()
                    && !gp.is_empty()
                    && gp.iter().all(|x| x == &pod_wp)
            );
        }
        "ambp" => assert!(
            dels == 0
                && !ctrl_rm
                && exec_row.is_some()
                && att_col(p, sid).await?.0.is_none()
                && sbx_ex
        ),
        "slck" => {
            let (nid, rows, jh) = queued_receipt.expect("queued receipt");
            let _ = jh.await.expect("receipt task")?;
            drain_cancel(&sub.task_tracker).await;
            let rel = ingest::release_completed_activations;
            assert!(rel(p, nid, rows).await?.is_empty() && active_exec(&sub, sid).await.is_some());
            assert_ne!(sbx_lc(p, sid).await?.as_deref(), Some("started"));
            let (al, sh) = (AttId::new(), tokio_util::sync::CancellationToken::new());
            let (sl, cl) = seed_claim(p, st, "creating", al).await;
            set_sbx_uuid(p, sl, false, nid.as_uuid()).await;
            exec_q(p, RUN_Q, sl).await;
            let r = rel(p, nid, rcpt(sl, cl.generation, al.as_uuid())).await?;
            assert!(r.len() == 1 && sbx_lc(p, sl).await?.as_deref() == Some("started"));
            st.retry_revoke_failed_create_until_shutdown(
                (sl, cl.generation, al),
                None,
                (None, cl.updated_at),
                &sh,
            )
            .await;
            assert_eq!(sbx_lc(p, sl).await?.as_deref(), Some("deleting"));
        }
        "t429" => assert!(dels == 2 && exec_row.is_none() && ctrl_rm && !sbx_ex),
        "rphg" => {
            drain_cancel(&sub.task_tracker).await;
            assert!(dels == 0 && active_exec(&sub, sid).await.is_none());
        }
        _ => unreachable!(),
    }
    Ok(())
}
