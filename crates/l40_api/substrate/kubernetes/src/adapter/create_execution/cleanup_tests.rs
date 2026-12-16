use super::CreateExecutionRequest;
use crate::store::{
    CleanupDeletingMarkOutcome as Dmo, CreatedPodCleanupOwnership as Own, K8sStore,
};
use crate::{
    KubernetesSubstrate as K8sSub, metrics::sandbox::api::SandboxApiMetricIdentity,
    support::CancelGuard, test_fixtures::*,
};
use axum::http::{Method, StatusCode as SC};
use k8s_openapi::api::core::v1::Pod;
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
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, atomic::*},
    time::Duration,
};
use tokio::sync::{Notify, oneshot};
use tokio_util::task::TaskTracker;
use uuid::Uuid;
async fn sbx_lc(p: &PgPool, s: SandboxId) -> sqlx::Result<Option<String>> {
    sqlx::query_scalar(sql!("SELECT lifecycle FROM sandboxes WHERE id = $1"))
        .bind(s.as_uuid())
        .fetch_optional(p)
        .await
}
async fn del_unclaimed(p: &PgPool, s: SandboxId, t: Option<Uuid>) -> bool {
    let mut tx = p.begin().await.unwrap();
    let d = del_fc(&mut *tx, s, t).await.unwrap();
    tx.commit().await.unwrap();
    d
}
fn assert_500(e: SubstrateError) {
    assert!(
        matches!(e, SubstrateError::Failed { .. })
            && ControllerError::from(e).status() == SC::INTERNAL_SERVER_ERROR
    );
}
async fn seed_running_exec(p: &PgPool, s: SandboxId, t: bool) -> sqlx::Result<()> {
    let q = sql!(
        "UPDATE sandbox_k8s_executions SET state = 'running', pod_ip = '10.0.0.42'::INET, activation_attempt_target_state = CASE WHEN $2 THEN 'started' ELSE activation_attempt_target_state END, route_activation_id = COALESCE(route_activation_id, gen_random_uuid()) WHERE sandbox_id = $1 AND active"
    );
    sqlx::query(q)
        .bind(s.as_uuid())
        .bind(t)
        .execute(p)
        .await
        .map(|_| ())
}
async fn drain_cancel(tt: &TaskTracker) {
    tt.close();
    tokio::time::timeout(Duration::from_secs(10), tt.wait())
        .await
        .expect("drain");
}
async fn active_exec(s: &K8sSub, id: SandboxId) -> Option<Option<String>> {
    let e = s.store.active_execution_status(id).await.expect("exec");
    e.map(|e| e.pod_uid.map(|u| u.to_string()))
}
async fn set_sbx_uuid(p: &PgPool, s: SandboxId, lease: bool, u: Uuid) -> sqlx::Result<()> {
    let q = sql!(
        "UPDATE sandboxes SET restore_lease_token = CASE WHEN $3 THEN $2 ELSE restore_lease_token END, restore_lease_expires_at = CASE WHEN $3 THEN NOW() + INTERVAL '60 seconds' ELSE restore_lease_expires_at END, placement = CASE WHEN $3 THEN 'unplaced' ELSE placement END, active_node_id = CASE WHEN $3 THEN NULL ELSE $2 END WHERE id = $1"
    );
    sqlx::query(q)
        .bind(s.as_uuid())
        .bind(u)
        .bind(lease)
        .execute(p)
        .await
        .map(|_| ())
}
async fn lock_row(tx: &mut sqlx::Transaction<'_, sqlx::Postgres>, q: &'static str, s: SandboxId) {
    let _ = sqlx::query(sqlx::AssertSqlSafe(sql!(q)))
        .bind(s.as_uuid())
        .fetch_one(&mut **tx)
        .await
        .unwrap();
}
async fn seed_claim(
    p: &PgPool,
    st: &K8sStore,
    lc: &str,
    att: AttId,
) -> TestResult<(SandboxId, crate::store::SandboxExecutionRow)> {
    let sid = SandboxId::new();
    ins_sbx(p, sid, lc).await?;
    let r = st
        .begin_activation_execution_row(sid, att, Target::Started)
        .await?;
    Ok((sid, r))
}
fn pod_with_uid(name: &str, uid: &str, unsched: bool) -> Pod {
    let c = unsched.then(|| serde_json::json!([{"type": "PodScheduled", "status": "False", "reason": "Unschedulable"}]));
    serde_json::from_value(serde_json::json!({"apiVersion": "v1", "kind": "Pod", "metadata": {"name": name, "namespace": "space", "uid": uid, "resourceVersion": "1"}, "status": {"phase": "Pending", "conditions": c}})).expect("pod")
}
#[rstest::rstest]
#[tokio::test]
async fn failed_create_cleanup_bounds_delete_retries_throttling_and_bounds_store_write(
    #[values(
        "hdel", "udel", "tdel", "hsto", "pdhg", "cdel", "409s", "409r", "ambp", "dfk", "slck",
        "rphg"
    )]
    case: &'static str,
) -> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db_with_max_connections(5).await?;
    let (sec, ms) = (Duration::from_secs, Duration::from_millis);
    let (u, o) = (
        UserId::from_uuid(Uuid::from_u128(0x10)),
        OrgId::from_uuid(Uuid::from_u128(0x1)),
    );
    let actor = ActorRef::new(u, o, Email::parse("user@example.com")?);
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
    let init_lc = if case == "dfk" {
        "restoring"
    } else {
        "creating"
    };
    ins_sbx(&db.pool, sid, init_lc).await?;
    if init_lc == "creating" {
        sqlx::query(sql!(
            "UPDATE sandboxes SET placement = 'unplaced', active_node_id = NULL WHERE id = $1"
        ))
        .bind(sid.as_uuid())
        .execute(&db.pool)
        .await?;
    }
    if case == "dfk" {
        set_sbx_uuid(&db.pool, sid, true, fork_tok).await?;
    } else if matches!(case, "slck") {
        set_sbx_uuid(&db.pool, sid, false, lock_nid.as_uuid()).await?;
    }
    #[derive(Default)]
    struct Hooks {
        dels: AtomicUsize,
        gets: AtomicUsize,
        get_seen: Notify,
        locked: Notify,
        del_ok: AtomicBool,
        disarmed_live: AtomicBool,
        pod_name: Mutex<Option<String>>,
        get_paths: Mutex<Vec<String>>,
    }
    let h = Arc::new(Hooks::default());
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
                    pod_reply(&pod_with_uid(&p, &format!("{p}-uid"), false))
                }
                Method::GET => {
                    if hung_sw && h.gets.fetch_add(1, Ordering::SeqCst) == 0 {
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
                        let ok: bool = sqlx::query_scalar(sql!("SELECT activation_attempt_id IS NOT NULL AND activation_attempt_target_state IS NULL AND activation_attempt_expires_at > NOW() FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active")).bind(sid.as_uuid()).fetch_one(&db_pool).await.expect("row at DELETE");
                        h.disarmed_live.store(ok, Ordering::SeqCst);
                    }
                    if (case == "pdhg") && attempt == 0 {
                        h.get_seen.notify_one();
                        h.locked.notified().await;
                        h.del_ok.store(true, Ordering::SeqCst);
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
                    } else if hung_sw {
                        kube_status(SC::INTERNAL_SERVER_ERROR, "Err")
                    } else if case == "tdel" && attempt == 0 {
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
    } else {
        120
    };
    sub.budgets = crate::budgets::SubstrateBudgets {
        create_ready: ms(cr_ms),
        create_ready_phase_margin: ms(60),
        preserve_decision: ms(60),
        failed_create_cleanup: ms(400),
        post_cleanup_store_write: ms(120),
        ..sub.budgets
    };
    let (qr_tx, qr_rx) = oneshot::channel();
    let lock_task = if hung_sw || matches!(case, "pdhg" | "rphg") {
        let pool = db.pool.clone();
        let h = Arc::clone(&h);
        let (release_tx, release_rx) = oneshot::channel();
        let handle = tokio::spawn(async move {
            let mut release_rx = release_rx;
            tokio::select! {
                () = h.get_seen.notified() => {}
                _ = &mut release_rx => return,
            }
            let mut tx = pool.begin().await.expect("begin lock tx");
            if case == "rphg" {
                lock_row(&mut tx, "SELECT 1 FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active FOR UPDATE", sid).await;
            } else if case == "slck" {
                tx.rollback().await.unwrap();
                seed_running_exec(&pool, sid, true).await.unwrap();
                tx = pool.begin().await.unwrap();
                lock_row(
                    &mut tx,
                    "SELECT 1 FROM sandboxes WHERE id = $1 FOR UPDATE",
                    sid,
                )
                .await;
                let (gen_id, orig_att) = sqlx::query_as::<_, (i64, Option<Uuid>)>(sql!("SELECT generation, activation_attempt_id FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active")).bind(sid.as_uuid()).fetch_one(&pool).await.unwrap();
                let rows = serde_json::json!([{"sandbox_id": sid.as_uuid(), "published_lifecycle": "started", "transition_receipt_kind": "activation_completed", "transition_receipt_execution_generation": gen_id, "transition_receipt_activation_attempt_id": orig_att.expect("attempt id"), "transition_receipt_target_state": "started"}]);
                let (p_q, r_q) = (pool.clone(), rows.clone());
                let jh = tokio::spawn(async move { rel_acts(&p_q, lock_nid, r_q).await });
                tokio::time::timeout(sec(5), async {
                        let q = sql!("SELECT EXISTS (SELECT 1 FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid WHERE NOT l.granted AND a.datname = current_database())");
                        while !sqlx::query_scalar::<_, bool>(q).fetch_one(&pool).await.unwrap() {
                            assert!(!jh.is_finished());
                            tokio::time::sleep(ms(10)).await;
                        }
                    }).await.expect("queued receipt blocked");
                let _ = qr_tx.send((lock_nid, rows, jh));
            } else {
                lock_row(&mut tx, "SELECT 1 FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND pod_uid IS NOT NULL FOR UPDATE", sid).await;
            }
            h.locked.notify_one();
            let _ = release_rx.await;
            let _ = tx.rollback().await;
        });
        Some((release_tx, handle))
    } else {
        None
    };
    let request = CreateExecutionRequest {
        metric_identity: SandboxApiMetricIdentity::native("create"),
        sandbox_id: sid,
        actor: &actor,
        template_ref: &template_ref,
        resources: &resources,
        disk_io_limits: Default::default(),
        env: &BTreeMap::new(),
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
        tokio::time::timeout(sec(5), async {
                tokio::select! { biased; () = h.get_seen.notified() => {} r = sub.create_execution(request) => panic!("unexpected: {:?}", r.err()) }
            }).await.expect("pending DELETE");
        drain_cancel(&sub.task_tracker).await;
        let u = h
            .pod_name
            .lock()
            .unwrap()
            .as_deref()
            .map(|n| format!("{n}-uid"));
        assert!(h.dels.load(Ordering::SeqCst) >= 2 && active_exec(&sub, sid).await.flatten() == u);
        return Ok(());
    }
    let t0 = std::time::Instant::now();
    let outcome = tokio::time::timeout(sec(5), sub.create_execution(request)).await;
    let elapsed = t0.elapsed();

    let mut lock_task = lock_task;
    let queued_receipt = if case == "slck" {
        let qr = tokio::time::timeout(sec(5), qr_rx).await.unwrap().unwrap();
        if let Some((tx, h)) = lock_task.take() {
            let _ = tx.send(());
            h.await.unwrap();
        }
        Some(qr)
    } else {
        None
    };
    let ctrl = if case == "rphg" {
        Ok(false)
    } else {
        tokio::time::timeout(
            sec(1),
            del_unclaimed(&db.pool, sid, (case == "dfk").then_some(fork_tok)),
        )
        .await
    };
    if let Some((tx, h)) = lock_task {
        let _ = tx.send(());
        h.await.unwrap();
    }
    let err = outcome.expect("watchdog").err().expect("Err");
    let ctrl_rm = ctrl.expect("ctrl");
    assert!(elapsed < ms(if hung_del { 1_500 } else { 2_000 }));
    let exec_row = active_exec(&sub, sid).await;
    let sbx_ex = sbx_lc(&db.pool, sid).await?.is_some();
    let active_uid = exec_row.as_ref().and_then(Option::as_deref);
    let pn = h.pod_name.lock().unwrap().clone();
    let exp_uid = pn.as_deref().map_or(String::new(), |n| format!("{n}-uid"));
    let pod_wp = format!(
        "/api/v1/namespaces/space/pods/{}",
        pn.as_deref().unwrap_or("")
    );
    let dels = h.dels.load(Ordering::SeqCst);
    match case {
        "hdel" | "udel" => {
            assert_500(err);
            assert!(dels >= 1 && active_uid == Some(exp_uid.as_str()) && !ctrl_rm && sbx_ex);
            assert!(h.disarmed_live.load(Ordering::SeqCst));
            h.locked.notify_one();
            drain_cancel(&sub.task_tracker).await;
            assert!(h.dels.load(Ordering::SeqCst) == 2 && active_exec(&sub, sid).await.is_none());
            let (u, att2) = (PodUid::parse("uid-bf-1")?, AttId::new());
            let (sid2, cl) = seed_claim(&db.pool, &sub.store, "creating", att2).await?;
            sqlx::query(sql!("UPDATE sandbox_k8s_executions SET pod_uid = $2, pod_ip = '10.0.0.9'::INET, state = 'running' WHERE sandbox_id = $1 AND active")).bind(sid2.as_uuid()).bind(u.as_str()).execute(&db.pool).await?;
            let (st, g, ts, us) = (&sub.store, cl.generation, cl.updated_at, u.as_str());
            let dl2 = tokio::time::Instant::now() + sec(2);
            let disarm = |u_t, t| st.disarm_created_pod_attempt(sid2, g, att2, (u_t, t), dl2);
            assert!(!disarm(Some("uid-other"), ts).await? && !disarm(None, ts).await?);
            let short = st
                .check_created_pod_cleanup_ownership((sid2, g, att2), (&u, ts), (sec(2), sec(3600)))
                .await?;
            let row: (Option<String>, Option<String>, String) = sqlx::query_as(sql!("SELECT activation_attempt_target_state, host(pod_ip), state FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active")).bind(sid2.as_uuid()).fetch_one(&db.pool).await?;
            assert!(matches!(short, Own::Unmatched));
            assert!(
                row.0.as_deref() == Some("started")
                    && row.1.as_deref() == Some("10.0.0.9")
                    && row.2 == "running"
            );
            let mut tx = db.pool.begin().await?;
            assert!(claim_mat(&mut *tx, sid2, cl.generation, Some(att2)).await?);
            tx.commit().await?;
            let w2 = (Some(us), ts);
            let mk = st
                .mark_failed_create_sandbox_deleting_for_cleanup(sid2, g, att2, None, w2, dl2)
                .await?;
            let cw = Some((ts, None));
            let stale_f = st
                .forget_pod_tracking_if_generation_and_attempt(sid2, g, att2, cw, None)
                .await?;
            let lc2 = sbx_lc(&db.pool, sid2).await?;
            assert!(mk == Dmo::AttemptNoLongerEligible && lc2.as_deref() == Some("creating"));
            assert!(!stale_f && !disarm(Some(us), ts).await? && !disarm(None, ts).await?);
            let pt: time::OffsetDateTime = sqlx::query_scalar(sql!(
                "SELECT updated_at FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active"
            ))
            .bind(sid2.as_uuid())
            .fetch_one(&db.pool)
            .await?;
            let ok = disarm(Some(us), pt).await?;
            assert!(ok && active_exec(&sub, sid2).await.flatten().as_deref() == Some(us));
            if case == "udel" {
                let (u_m, att_m) = (PodUid::parse("uid-bf-2")?, AttId::new());
                let (sid_m, cl_m) = seed_claim(&db.pool, &sub.store, "creating", att_m).await?;
                let (km, wm) = ((sid_m, cl_m.generation, att_m), (&u_m, cl_m.updated_at));
                let ow = st
                    .check_created_pod_cleanup_ownership(km, wm, (sec(2), sec(1)))
                    .await?;
                let c5 = scripted_kube_client(|_| kube_status(SC::INTERNAL_SERVER_ERROR, "500")).0;
                sub.k8s.client = c5;
                let dr = sub
                    .k8s_blocking_delete_sandbox_pod_if_uid(&cl_m.pod_name, &u_m)
                    .await;
                let u_now = active_exec(&sub, sid_m).await.flatten();
                assert!(
                    matches!(ow, Own::Owned(_))
                        && dr.is_err()
                        && u_now.as_deref() == Some("uid-bf-2")
                );
            }
        }
        "tdel" => {
            assert!(matches!(err, SubstrateError::Timeout { .. }) && dels == 2 && !sbx_ex);
            assert!(exec_row.is_none() && ctrl_rm);
            let (ut, at, st) = (PodUid::parse("uid-td-lease")?, AttId::new(), &sub.store);
            let (st_id, clt) = seed_claim(&db.pool, st, "creating", at).await?;
            sqlx::query(sql!("UPDATE sandbox_k8s_executions SET activation_attempt_expires_at = NOW() + INTERVAL '350 milliseconds' WHERE sandbox_id = $1 AND active")).bind(st_id.as_uuid()).execute(&db.pool).await?;
            let mut ltx = db.pool.begin().await?;
            lock_row(
                &mut ltx,
                "SELECT 1 FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active FOR UPDATE",
                st_id,
            )
            .await;
            let rel = tokio::spawn(async move {
                tokio::time::sleep(ms(80)).await;
                let _ = ltx.rollback().await;
            });
            let (kt, wt) = ((st_id, clt.generation, at), (&ut, clt.updated_at));
            let Own::Owned(dl) = st
                .check_created_pod_cleanup_ownership(kt, wt, (ms(250), ms(150)))
                .await?
            else {
                panic!("owned")
            };
            rel.await.unwrap();
            let (c429, l429) = scripted_kube_client(|_| kube_status(SC::TOO_MANY_REQUESTS, "429"));
            sub.k8s.client = c429;
            let dt0 = std::time::Instant::now();
            let f = || crate::delete_sandbox_pod_if_uid(&sub.k8s, &clt.pod_name, &ut);
            let dr =
                tokio::time::timeout_at(dl, crate::pod_ops::retry_kube_throttling("td", f)).await;
            assert!(dr.is_err() && dt0.elapsed() < ms(350) && !l429.lock().unwrap().is_empty());
            tokio::time::sleep(ms(100)).await;
            let succ = st
                .begin_activation_execution_row(st_id, AttId::new(), Target::Started)
                .await;
            let own: Option<Uuid> = sqlx::query_scalar(sql!("SELECT activation_attempt_id FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active")).bind(st_id.as_uuid()).fetch_one(&db.pool).await?;
            assert!(succ.is_err() && own == Some(at.as_uuid()));
        }
        "hsto" | "dfk" => {
            assert_500(err);
            assert!(!ctrl_rm && sbx_ex);
            assert_eq!(sbx_lc(&db.pool, sid).await?.as_deref(), Some("deleting"));
            if case == "dfk" {
                let (tok_r, att_r) = (Uuid::now_v7(), AttId::new());
                let (sid_r, cl_r) = seed_claim(&db.pool, &sub.store, "restoring", att_r).await?;
                set_sbx_uuid(&db.pool, sid_r, true, tok_r).await?;
                assert!(!del_unclaimed(&db.pool, sid_r, Some(tok_r)).await);
                let (st, g) = (&sub.store, cl_r.generation);
                st.forget_pod_tracking_if_generation_and_attempt(sid_r, g, att_r, None, None)
                    .await?;
                assert!(del_unclaimed(&db.pool, sid_r, Some(tok_r)).await);
            } else if matches!(case, "hsto") {
                let (u3, att3) = (PodUid::parse("uid-cg-fb")?, AttId::new());
                let (sid3, cl3) = seed_claim(&db.pool, &sub.store, "creating", att3).await?;
                let mut ex_tx = db.pool.begin().await?;
                lock_row(&mut ex_tx, "SELECT 1 FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active FOR UPDATE", sid3).await;
                let (tt3, mut k8s3) = (TaskTracker::new(), sub.k8s.clone());
                let (c3, log3) =
                    scripted_kube_client(|_| kube_status(SC::INTERNAL_SERVER_ERROR, "500"));
                k8s3.client = c3;
                let p3 = cl3.pod_name.clone();
                let mut cg = CancelGuard::new(
                    sid3,
                    cl3.pod_name,
                    cl3.generation,
                    att3,
                    sub.cancel_tracker.clone(),
                    tt3.clone(),
                );
                cg.arm(k8s3, sub.store.clone(), Some(u3), cl3.updated_at);
                drop(cg);
                let w = async {
                    while sbx_lc(&db.pool, sid3).await.ok().flatten().as_deref() != Some("deleting")
                    {
                        tokio::time::sleep(ms(25)).await;
                    }
                };
                tokio::time::timeout(sec(3), w)
                    .await
                    .expect("deleting mark");
                let _ = ex_tx.rollback().await;
                drain_cancel(&tt3).await;
                {
                    let r = log3.lock().unwrap();
                    let u = r[0]
                        .body
                        .as_ref()
                        .and_then(|b| b["preconditions"]["uid"].as_str());
                    assert!(
                        r.len() == 1
                            && r[0].path == format!("/api/v1/namespaces/space/pods/{p3}")
                            && u == Some("uid-cg-fb")
                    );
                }
                assert_eq!(
                    active_exec(&sub, sid3).await.flatten().as_deref(),
                    Some("uid-cg-fb")
                );
            }
            drain_cancel(&sub.task_tracker).await;
            let nid = NodeId::new();
            set_sbx_uuid(&db.pool, sid, false, nid.as_uuid()).await?;
            seed_running_exec(&db.pool, sid, true).await?;
            let (gid, aid): (i64, Option<Uuid>) = sqlx::query_as(sql!("SELECT generation, activation_attempt_id FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active")).bind(sid.as_uuid()).fetch_one(&db.pool).await?;
            let rel = rel_acts(&db.pool, nid, serde_json::json!([{"sandbox_id": sid.as_uuid(), "published_lifecycle": "started", "transition_receipt_kind": "activation_completed", "transition_receipt_execution_generation": gid, "transition_receipt_activation_attempt_id": aid.expect("armed"), "transition_receipt_target_state": "started"}])).await?;
            let rem: Option<Uuid> = sqlx::query_scalar(sql!("SELECT activation_attempt_id FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active")).bind(sid.as_uuid()).fetch_one(&db.pool).await?;
            assert!(
                rel.is_empty()
                    && rem.is_none()
                    && sbx_lc(&db.pool, sid).await?.as_deref() == Some("deleting")
            );
            let mut tx = db.pool.begin().await?;
            del_deps(&mut *tx, sid).await?;
            tx.commit().await?;
            assert!(sbx_lc(&db.pool, sid).await?.is_none());
        }
        "pdhg" => {
            assert_500(err);
            let ok = h.del_ok.load(Ordering::SeqCst);
            assert!(dels == 1 && ok && !ctrl_rm && sbx_ex && active_uid == Some(exp_uid.as_str()));
        }
        "409s" => {
            assert_500(err);
            drain_cancel(&sub.task_tracker).await;
            let u_now = active_exec(&sub, sid).await.flatten();
            let (ex, n) = (
                sbx_lc(&db.pool, sid).await?.is_some(),
                h.dels.load(Ordering::SeqCst),
            );
            let gp = h.get_paths.lock().unwrap();
            assert!(gp.len() >= 2 && gp.iter().all(|p| p == &pod_wp));
            assert!(!ctrl_rm && n >= 2 && ex && u_now.as_deref() == Some(exp_uid.as_str()));
        }
        "409r" => {
            assert_500(err);
            let gp = h.get_paths.lock().unwrap();
            assert!(
                dels == 1
                    && exec_row.is_none()
                    && !gp.is_empty()
                    && gp.iter().all(|p| p == &pod_wp)
            );
        }
        "ambp" => {
            let target: Option<String> = sqlx::query_scalar(sql!("SELECT activation_attempt_target_state FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active")).bind(sid.as_uuid()).fetch_one(&db.pool).await?;
            assert!(matches!(err, SubstrateError::Failed { .. }) && dels == 0 && !ctrl_rm);
            assert!(exec_row.is_some() && target.is_none() && sbx_ex);
        }
        "slck" => {
            assert_500(err);
            let (nid, rows, jh) = queued_receipt.expect("queued receipt handle");
            assert!(jh.await.expect("queued receipt task")?.is_empty());
            drain_cancel(&sub.task_tracker).await;
            let rel = rel_acts(&db.pool, nid, rows).await?;
            let has = active_exec(&sub, sid).await.is_some();
            assert!(h.dels.load(Ordering::SeqCst) == 1 && rel.is_empty() && has);
            assert_ne!(sbx_lc(&db.pool, sid).await?.as_deref(), Some("started"));
        }
        "rphg" => {
            assert!(matches!(err, SubstrateError::Failed { .. }) && dels == 0);
            drain_cancel(&sub.task_tracker).await;
            assert!(active_exec(&sub, sid).await.is_none());
        }
        _ => unreachable!(),
    }
    Ok(())
}
