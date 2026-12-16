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
use pplx_space_sandbox_store::{
    create::delete_failed_create_if_unclaimed as del_fc,
    delete::delete_with_dependents as del_deps, ingest::release_completed_activations as rel_acts,
    k8s_executions::pod_placement::claim_pod_materialization as claim_mat,
};
use pplx_space_sandbox_test_fixtures::insert_unplaced_k8s_sandbox as ins_sbx;
use pplx_space_sql_locator::sql;
use pplx_space_substrate::*;
use sqlx::PgPool;
use std::sync::{Arc, Mutex, atomic::*};
use std::time::{Duration, Instant};
use tokio::sync::{Notify, oneshot};
use tokio::time::{Instant as TInst, sleep, timeout};
use uuid::Uuid;
async fn sbx_lc(p: &PgPool, s: SandboxId) -> sqlx::Result<Option<String>> {
    let q = sqlx::query_scalar(sql!("SELECT lifecycle FROM sandboxes WHERE id = $1"));
    q.bind(s.as_uuid()).fetch_optional(p).await
}
async fn del_unclaimed(p: &PgPool, s: SandboxId, t: Option<Uuid>) -> bool {
    let mut c = p.acquire().await.unwrap();
    del_fc(&mut *c, s, t).await.unwrap()
}
async fn att_col(p: &PgPool, s: SandboxId) -> sqlx::Result<(Option<String>, Option<Uuid>, bool)> {
    let q = sql!(
        "SELECT activation_attempt_target_state, activation_attempt_id, COALESCE(NOW() >= activation_attempt_expires_at, FALSE) FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active"
    );
    sqlx::query_as(q).bind(s.as_uuid()).fetch_one(p).await
}
fn rcpt(s: SandboxId, g: i64, a: Uuid) -> serde_json::Value {
    serde_json::json!([{"sandbox_id": s.as_uuid(), "published_lifecycle": "started", "transition_receipt_kind": "activation_completed", "transition_receipt_execution_generation": g, "transition_receipt_activation_attempt_id": a, "transition_receipt_target_state": "started"}])
}
async fn seed_running_exec(p: &PgPool, s: SandboxId) {
    let q = sql!(
        "UPDATE sandbox_k8s_executions SET state = 'running', pod_ip = '10.0.0.42'::INET, activation_attempt_target_state = 'started', route_activation_id = COALESCE(route_activation_id, gen_random_uuid()) WHERE sandbox_id = $1 AND active"
    );
    sqlx::query(q).bind(s.as_uuid()).execute(p).await.unwrap();
}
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
async fn seed_claim(p: &PgPool, st: &K8sStore, lc: &str, att: AttId) -> (SandboxId, ExecRow) {
    let sid = SandboxId::new();
    ins_sbx(p, sid, lc).await.unwrap();
    (
        sid,
        st.begin_activation_execution_row(sid, att, Target::Started)
            .await
            .unwrap(),
    )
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
    let actor = ActorRef::new(
        UserId::from_uuid(Uuid::from_u128(16)),
        OrgId::from_uuid(Uuid::from_u128(1)),
        Email::parse("user@example.com")?,
    );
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
    ins_sbx(
        &db.pool,
        sid,
        if case == "dfk" {
            "restoring"
        } else {
            "creating"
        },
    )
    .await?;
    if case == "dfk" {
        set_sbx_uuid(&db.pool, sid, true, fork_tok).await;
    } else {
        let q = sql!(
            "UPDATE sandboxes SET placement = 'unplaced', active_node_id = NULL WHERE id = $1"
        );
        sqlx::query(q).bind(sid.as_uuid()).execute(&db.pool).await?;
        if case == "slck" {
            set_sbx_uuid(&db.pool, sid, false, lock_nid.as_uuid()).await;
        }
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
        del_times: Mutex<Option<Vec<Instant>>>,
    }
    let h = Arc::new(Hooks {
        del_times: Mutex::new(Some(vec![])),
        ..Default::default()
    });
    let (h_svc, pool) = (Arc::clone(&h), db.pool.clone());
    let hung_del = matches!(case, "hdel" | "udel");
    let hung_sw = matches!(case, "hsto" | "dfk" | "slck");
    let (client, _) = scripted_kube_client_async(move |req| {
        let (h, db_pool) = (Arc::clone(&h_svc), pool.clone());
        async move {
            match req.method {
                Method::POST => {
                    if case == "ambp" {
                        return kube_status(SC::SERVICE_UNAVAILABLE, "503");
                    }
                    if case == "rphg" {
                        h.get_seen.notify_one();
                        h.locked.notified().await;
                        return kube_status(SC::FORBIDDEN, "403");
                    }
                    let b = req.body.as_ref().unwrap();
                    let p = b["metadata"]["name"].as_str().unwrap().to_owned();
                    *h.pod_name.lock().unwrap() = Some(p.clone());
                    let mut pod = pod_with_uid(&p, &format!("{p}-uid"), false);
                    if case == "hsto" {
                        pod.spec.get_or_insert_default().node_name = Some("missing-node".into());
                        h.get_seen.notify_one();
                        h.locked.notified().await;
                    }
                    pod_reply(&pod)
                }
                Method::GET => {
                    if req.path.contains("/nodes/") {
                        return kube_status(SC::NOT_FOUND, "404");
                    }
                    if ((hung_sw && case != "hsto") || case == "tdel")
                        && h.gets.fetch_add(1, Ordering::SeqCst) == 0
                    {
                        if case == "tdel" {
                            sqlx::query(sql!("UPDATE sandbox_k8s_executions SET activation_attempt_expires_at = NOW() + INTERVAL '330 milliseconds' WHERE sandbox_id = $1 AND active")).bind(sid.as_uuid()).execute(&db_pool).await.unwrap();
                            *h.lease_dl.lock().unwrap() = Some(Instant::now() + ms(360));
                        }
                        h.get_seen.notify_one();
                        h.locked.notified().await;
                    }
                    let pod_name = h.pod_name.lock().unwrap().clone().expect("GET after POST");
                    h.get_paths.lock().unwrap().push(req.path.clone());
                    let uid = if case == "409r" && h.dels.load(Ordering::SeqCst) > 0 {
                        format!("{pod_name}-successor-uid")
                    } else {
                        format!("{pod_name}-uid")
                    };
                    pod_reply(&pod_with_uid(&pod_name, &uid, case == "udel" || hung_sw))
                }
                Method::DELETE => {
                    let cap = h.pod_name.lock().unwrap().clone().expect("DELETE");
                    let wp = format!("/api/v1/namespaces/space/pods/{cap}");
                    let wu = format!("{cap}-uid");
                    let b = req.body.as_ref();
                    let gu = b.and_then(|v| v["preconditions"]["uid"].as_str());
                    if req.path != wp || gu != Some(wu.as_str()) {
                        if case == "cdel" && h.dels.load(Ordering::SeqCst) > 0 {
                            return kube_status(SC::NOT_FOUND, "404");
                        }
                        panic!("DELETE mismatch: {} != {wp} / {gu:?} != {wu}", req.path);
                    }
                    let attempt = h.dels.fetch_add(1, Ordering::SeqCst);
                    if hung_del && attempt == 0 {
                        let (tgt, aid, exp) = att_col(&db_pool, sid).await.expect("row at DELETE");
                        h.disarmed_live
                            .store(aid.is_some() && tgt.is_none() && !exp, Ordering::SeqCst);
                    }
                    if (case == "pdhg") && attempt == 0 {
                        h.get_seen.notify_one();
                        h.locked.notified().await;
                        return kube_status(SC::OK, "OK");
                    }
                    if case == "cdel" && attempt == 0 {
                        h.get_seen.notify_one();
                        return std::future::pending::<KubeReply>().await;
                    } else if case == "cdel" {
                        return kube_status(SC::INTERNAL_SERVER_ERROR, "Err");
                    }
                    if hung_del && attempt == 0 {
                        std::future::pending::<KubeReply>().await
                    } else if hung_del {
                        h.locked.notified().await;
                        kube_status(SC::OK, "OK")
                    } else if case == "409s" || (case == "409r") {
                        kube_status(SC::CONFLICT, "409")
                    } else if case == "hsto" {
                        struct Live(Arc<Hooks>);
                        impl Drop for Live {
                            fn drop(&mut self) {
                                self.0.del_live.store(false, Ordering::SeqCst);
                            }
                        }
                        h.del_live.store(true, Ordering::SeqCst);
                        let _g = Live(Arc::clone(&h));
                        h.del_seen.notify_one();
                        std::future::pending::<KubeReply>().await
                    } else if hung_sw {
                        kube_status(SC::INTERNAL_SERVER_ERROR, "Err")
                    } else if case == "t429" && attempt == 0 {
                        kube_status(SC::TOO_MANY_REQUESTS, "429")
                    } else if case == "tdel" {
                        if let Some(v) = h.del_times.lock().unwrap().as_mut() {
                            v.push(Instant::now());
                        }
                        kube_status(SC::TOO_MANY_REQUESTS, "429")
                    } else {
                        kube_status(SC::OK, "OK")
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
    let cr_ms = if case == "udel" || hung_sw {
        10_000
    } else if case == "tdel" {
        80
    } else {
        120
    };
    let fc_ms = if case == "tdel" {
        1_200
    } else if case == "hsto" {
        120
    } else {
        500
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
            if case == "slck" { seed_running_exec(&pool, sid).await; }
            let mut tx = pool.begin().await.expect("begin lock tx");
            let aq = "SELECT 1 FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active FOR UPDATE";
            if matches!(case, "rphg" | "hsto") {
                lock_row(&mut tx, aq, sid).await;
            } else if case == "slck" {
                lock_row(&mut tx, "SELECT 1 FROM sandboxes WHERE id = $1 FOR UPDATE", sid).await;
                lock_row(&mut tx, aq, sid).await;
                let (gid, oa): (i64, Option<Uuid>) = sqlx::query_as(sql!("SELECT generation, activation_attempt_id FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active")).bind(sid.as_uuid()).fetch_one(&pool).await.unwrap();
                let rows = rcpt(sid, gid, oa.expect("attempt id"));
                let (pq_p, rq) = (pool.clone(), rows.clone());
                let jh = tokio::spawn(async move { rel_acts(&pq_p, lock_nid, rq).await });
                let pq = sql!("SELECT EXISTS (SELECT 1 FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid WHERE NOT l.granted AND a.datname = current_database())");
                for i in 0..500 {
                    if sqlx::query_scalar::<_, bool>(pq).fetch_one(&pool).await.unwrap() { break; }
                    assert!(!jh.is_finished() && i < 499);
                    sleep(ms(10)).await;
                }
                let _ = qr_tx.send((lock_nid, rows, jh));
            } else {
                lock_row(&mut tx, "SELECT 1 FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND pod_uid IS NOT NULL FOR UPDATE", sid).await;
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
            tokio::select! { biased; () = h.get_seen.notified() => {} r = sub.create_execution(request) => panic!("unexpected: {:?}", r.err()) }
        };
        timeout(sec(5), f).await.expect("pending DELETE");
        drain_cancel(&sub.task_tracker).await;
        let pn = h.pod_name.lock().unwrap().clone();
        let u = pn.as_deref().map(|n| format!("{n}-uid"));
        assert!(h.dels.load(Ordering::SeqCst) >= 2 && active_exec(&sub, sid).await.flatten() == u);
        return Ok(());
    }
    let t0 = Instant::now();
    let outcome = timeout(sec(5), sub.create_execution(request)).await;
    let elapsed = t0.elapsed();
    let fg_del_times = h.del_times.lock().unwrap().take().unwrap_or_default();
    let (mut lock_task, mut queued_receipt) = (lock_task, None);
    if case == "slck" {
        queued_receipt = Some(timeout(sec(5), qr_rx).await.unwrap().unwrap());
        sleep(ms(950)).await;
        if let Some((tx, lh)) = lock_task.take() {
            let _ = tx.send(());
            lh.await.unwrap();
        }
    } else if case == "hsto" {
        timeout(sec(3), h.del_seen.notified())
            .await
            .expect("bg DELETE");
    }
    let fk = (case == "dfk").then_some(fork_tok);
    let ctrl = if case == "rphg" {
        Ok(false)
    } else {
        timeout(sec(1), del_unclaimed(&db.pool, sid, fk)).await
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
    let active_uid = exec_row.as_ref().and_then(Option::as_deref);
    let pn = h.pod_name.lock().unwrap().clone();
    let exp_uid = pn.as_deref().map_or(String::new(), |n| format!("{n}-uid"));
    let pod_wp = format!(
        "/api/v1/namespaces/space/pods/{}",
        pn.as_deref().unwrap_or("")
    );
    let dels = h.dels.load(Ordering::SeqCst);
    if case == "t429" {
        assert!(matches!(err, SubstrateError::Timeout { .. }));
    } else {
        assert!(matches!(&err, SubstrateError::Failed { .. }));
        if !matches!(case, "ambp" | "rphg") {
            assert_eq!(
                ControllerError::from(err).status(),
                SC::INTERNAL_SERVER_ERROR
            );
        }
    }
    let (p, st, dl2) = (&db.pool, &sub.store, TInst::now() + sec(2));
    let dis = |k, w| st.disarm_created_pod_attempt(k, w, dl2);
    match case {
        "hdel" | "udel" => {
            assert!(dels >= 1 && active_uid == Some(exp_uid.as_str()) && !ctrl_rm && sbx_ex);
            assert!(h.disarmed_live.load(Ordering::SeqCst));
            h.locked.notify_one();
            drain_cancel(&sub.task_tracker).await;
            assert!(h.dels.load(Ordering::SeqCst) == 2 && active_exec(&sub, sid).await.is_none());
            let (u, att2) = (PodUid::parse("uid-bf-1")?, AttId::new());
            let (sid2, cl) = seed_claim(p, st, "creating", att2).await;
            let uq = sql!(
                "UPDATE sandbox_k8s_executions SET pod_uid = $2, pod_ip = '10.0.0.9'::INET, state = 'running' WHERE sandbox_id = $1 AND active"
            );
            let q = sqlx::query(uq).bind(sid2.as_uuid()).bind(u.as_str());
            q.execute(p).await?;
            let (g, ts, us) = (cl.generation, cl.updated_at, u.as_str());
            let k = (sid2, g, att2, None);
            assert_ne!(dis(k, (Some("uid-other"), ts)).await?, DisOut::Disarmed);
            assert_ne!(dis(k, (None, ts)).await?, DisOut::Disarmed);
            let ow = st
                .check_created_pod_cleanup_ownership((sid2, g, att2), (&u, ts), (sec(2), sec(3600)))
                .await?;
            let rq = sqlx::query_as(sql!(
                "SELECT activation_attempt_target_state, host(pod_ip), state FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active"
            ));
            let row: (Option<String>, Option<String>, String) =
                rq.bind(sid2.as_uuid()).fetch_one(p).await?;
            assert!(matches!(ow, Own::Unmatched) && row.0.as_deref() == Some("started"));
            assert!(row.1.as_deref() == Some("10.0.0.9") && row.2 == "running");
            let mut tx = p.begin().await?;
            assert!(claim_mat(&mut *tx, sid2, g, Some(att2)).await?);
            tx.commit().await?;
            let w2 = (Some(us), ts);
            let mk = st
                .mark_failed_create_sandbox_deleting_for_cleanup(sid2, g, att2, None, w2, dl2)
                .await?;
            assert!(
                mk == Dmo::AttemptNoLongerEligible
                    && sbx_lc(p, sid2).await?.as_deref() == Some("creating")
            );
            let cw = Some((ts, None));
            let fg = st.forget_pod_tracking_if_generation_and_attempt(sid2, g, att2, cw, None);
            assert!(!fg.await?);
            assert_ne!(dis(k, w2).await?, DisOut::Disarmed);
            assert_ne!(dis(k, (None, ts)).await?, DisOut::Disarmed);
            let q = sqlx::query_scalar(sql!(
                "SELECT updated_at FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active"
            ));
            let pt: time::OffsetDateTime = q.bind(sid2.as_uuid()).fetch_one(p).await?;
            assert_eq!(dis(k, (Some(us), pt)).await?, DisOut::Disarmed);
            assert_eq!(active_exec(&sub, sid2).await.flatten().as_deref(), Some(us));
            if case == "udel" {
                let (u_m, att_m) = (PodUid::parse("uid-bf-2")?, AttId::new());
                let (sid_m, cl_m) = seed_claim(p, st, "creating", att_m).await;
                let (km, wm) = ((sid_m, cl_m.generation, att_m), (&u_m, cl_m.updated_at));
                let ow = st
                    .check_created_pod_cleanup_ownership(km, wm, (sec(2), sec(1)))
                    .await?;
                sub.k8s.client =
                    scripted_kube_client(|_| kube_status(SC::INTERNAL_SERVER_ERROR, "500")).0;
                let dr = sub
                    .k8s_blocking_delete_sandbox_pod_if_uid(&cl_m.pod_name, &u_m)
                    .await;
                assert!(matches!(ow, Own::Owned(_)) && dr.is_err());
                assert_eq!(sbx_lc(p, sid_m).await?.as_deref(), Some("creating"));
            }
        }
        "tdel" => {
            let dl_ub = h.lease_dl.lock().unwrap().expect("dl");
            let dts = fg_del_times;
            assert!(!dts.is_empty() && dts.len() <= 2 && dts.iter().all(|&t| t <= dl_ub));
            assert!(elapsed < ms(600) && exec_row.is_some() && !ctrl_rm && sbx_ex);
            let att_e = AttId::new();
            let (sid_e, cl_e) = seed_claim(p, st, "creating", att_e).await;
            let k = (sid_e, cl_e.generation, att_e, None);
            assert_eq!(dis(k, (None, cl_e.updated_at)).await?, DisOut::Disarmed);
            let eq = sql!(
                "UPDATE sandbox_k8s_executions SET activation_attempt_expires_at = NOW() - INTERVAL '1 second' WHERE sandbox_id = $1 AND active"
            );
            sqlx::query(eq).bind(sid_e.as_uuid()).execute(p).await?;
            let (tgt, orig, exp) = att_col(p, sid_e).await?;
            assert!(sbx_lc(p, sid_e).await?.as_deref() == Some("creating") && tgt.is_none() && exp);
            let succ = st
                .begin_activation_execution_row(sid_e, AttId::new(), Target::Started)
                .await;
            assert!(succ.is_err() && att_col(p, sid_e).await?.1 == orig);
        }
        "hsto" | "dfk" => {
            assert!(!ctrl_rm && sbx_ex && sbx_lc(p, sid).await?.as_deref() == Some("deleting"));
            if case == "dfk" {
                let (tok_r, tok_b, att_r) = (Uuid::now_v7(), Uuid::now_v7(), AttId::new());
                let (sid_r, cl_r) = seed_claim(p, st, "restoring", att_r).await;
                set_sbx_uuid(p, sid_r, true, tok_r).await;
                assert!(!del_unclaimed(p, sid_r, Some(tok_r)).await);
                set_sbx_uuid(p, sid_r, true, tok_b).await;
                let (g, w) = (cl_r.generation, (None, cl_r.updated_at));
                let r1 = dis((sid_r, g, att_r, Some(tok_r)), w).await?;
                assert!(
                    r1 == DisOut::UnmatchedOrSuperseded
                        && att_col(p, sid_r).await?.0.as_deref() == Some("started")
                );
                assert_eq!(
                    dis((sid_r, g, att_r, Some(tok_b)), w).await?,
                    DisOut::Disarmed
                );
                st.forget_pod_tracking_if_generation_and_attempt(sid_r, g, att_r, None, None)
                    .await?;
                assert!(del_unclaimed(p, sid_r, Some(tok_b)).await);
            }
            if case == "hsto" {
                for i in 0..50 {
                    assert!(h.del_live.load(Ordering::SeqCst));
                    if active_exec(&sub, sid).await.flatten().as_deref() == Some(exp_uid.as_str()) {
                        break;
                    }
                    assert!(i < 49);
                    sleep(ms(15)).await;
                }
            }
            drain_cancel(&sub.task_tracker).await;
            if case == "hsto" {
                let u = active_exec(&sub, sid).await.flatten();
                assert!(
                    u.as_deref() == Some(exp_uid.as_str()) && h.dels.load(Ordering::SeqCst) == 1
                );
            }
            let nid = NodeId::new();
            set_sbx_uuid(p, sid, false, nid.as_uuid()).await;
            seed_running_exec(p, sid).await;
            let aid = att_col(p, sid).await?.1.expect("armed");
            let rel = rel_acts(p, nid, rcpt(sid, 1, aid)).await?;
            assert!(rel.is_empty() && att_col(p, sid).await?.1.is_none());
            assert_eq!(sbx_lc(p, sid).await?.as_deref(), Some("deleting"));
            del_deps(&mut *p.acquire().await?, sid).await?;
            assert!(sbx_lc(p, sid).await?.is_none());
        }
        "pdhg" => assert!(dels == 1 && !ctrl_rm && sbx_ex && active_uid == Some(exp_uid.as_str())),
        "409s" => {
            drain_cancel(&sub.task_tracker).await;
            let gp = h.get_paths.lock().unwrap().clone();
            assert!(gp.len() >= 2 && gp.iter().all(|x| x == &pod_wp) && !ctrl_rm);
            assert!(h.dels.load(Ordering::SeqCst) >= 2 && sbx_lc(p, sid).await?.is_some());
            let u = active_exec(&sub, sid).await.flatten();
            assert_eq!(u.as_deref(), Some(exp_uid.as_str()));
        }
        "409r" => {
            let gp = h.get_paths.lock().unwrap();
            assert!(dels == 1 && exec_row.is_none() && !gp.is_empty());
            assert!(gp.iter().all(|x| x == &pod_wp));
        }
        "ambp" => {
            let t = att_col(p, sid).await?.0;
            assert!(dels == 0 && !ctrl_rm && exec_row.is_some() && t.is_none() && sbx_ex);
        }
        "slck" => {
            let (nid, rows, jh) = queued_receipt.expect("queued receipt handle");
            assert!(jh.await.expect("queued receipt task")?.is_empty());
            drain_cancel(&sub.task_tracker).await;
            assert!(
                rel_acts(p, nid, rows).await?.is_empty() && active_exec(&sub, sid).await.is_some()
            );
            assert_ne!(sbx_lc(p, sid).await?.as_deref(), Some("started"));
            let att_l = AttId::new();
            let (sid_l, cl_l) = seed_claim(p, st, "creating", att_l).await;
            set_sbx_uuid(p, sid_l, false, nid.as_uuid()).await;
            seed_running_exec(p, sid_l).await;
            let r = rel_acts(p, nid, rcpt(sid_l, cl_l.generation, att_l.as_uuid())).await?;
            assert!(r.len() == 1 && sbx_lc(p, sid_l).await?.as_deref() == Some("started"));
            let sh = tokio_util::sync::CancellationToken::new();
            let k = (sid_l, cl_l.generation, att_l);
            let w_l = (None, cl_l.updated_at);
            st.retry_revoke_failed_create_until_shutdown(k, None, w_l, &sh)
                .await;
            assert_eq!(sbx_lc(p, sid_l).await?.as_deref(), Some("deleting"));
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
