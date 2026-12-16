use super::CreateExecutionRequest;
use crate::metrics::sandbox::api::SandboxApiMetricIdentity;
use crate::store::{
    CleanupDeletingMarkOutcome as Dmo, CreatedPodCleanupOwnership as Own, K8sStore,
};
use crate::{KubernetesSubstrate as K8sSub, support::CancelGuard, test_fixtures::*};
use axum::http::{Method, StatusCode as SC};
use k8s_openapi::api::core::v1::{Pod, PodCondition as PC};
use pplx_space_accounts::{Email, NodeId, OrgId, UserId};
use pplx_space_k8s_ids::PodUid;
use pplx_space_net_common::NetworkPolicyV1;
use pplx_space_sandbox_model::{
    SandboxActivationAttemptId as AttId, SandboxId, SandboxTransitionTargetState as Target,
};
use pplx_space_sandbox_store::k8s_executions::pod_placement::claim_pod_materialization as claim_mat;
use pplx_space_sandbox_store::{
    create::delete_failed_create_if_unclaimed as del_fc,
    delete::delete_with_dependents as del_deps, ingest::release_completed_activations as rel_acts,
};
use pplx_space_sandbox_test_fixtures::insert_unplaced_k8s_sandbox as ins_sbx;
use pplx_space_sql_locator::sql;
use pplx_space_substrate::*;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{Notify, oneshot};
use tokio_util::task::TaskTracker;
use uuid::Uuid;
fn receipt_rows(s: SandboxId, g: i64, a: Uuid) -> serde_json::Value {
    serde_json::json!([{"sandbox_id": s.as_uuid(), "published_lifecycle": "started", "transition_receipt_kind": "activation_completed", "transition_receipt_execution_generation": g, "transition_receipt_activation_attempt_id": a, "transition_receipt_target_state": "started"}])
}
async fn sbx_lc(p: &PgPool, s: SandboxId) -> sqlx::Result<Option<String>> {
    let q = sql!("SELECT lifecycle FROM sandboxes WHERE id = $1");
    sqlx::query_scalar(q)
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
    sqlx::query(q).bind(s.as_uuid()).bind(t).execute(p).await?;
    Ok(())
}
async fn drain_cancel(tt: &TaskTracker) {
    tt.close();
    tokio::time::timeout(Duration::from_secs(10), tt.wait())
        .await
        .unwrap();
}
async fn active_exec(s: &K8sSub, id: SandboxId) -> Option<Option<String>> {
    let e = s.store.active_execution_status(id).await.expect("exec");
    e.map(|e| e.pod_uid.map(|u| u.to_string()))
}
async fn set_sbx_uuid(p: &PgPool, s: SandboxId, lease: bool, u: Uuid) -> sqlx::Result<()> {
    let q = if lease {
        sql!(
            "UPDATE sandboxes SET restore_lease_token = $2, restore_lease_expires_at = NOW() + INTERVAL '60 seconds', placement = 'unplaced', active_node_id = NULL WHERE id = $1"
        )
    } else {
        sql!("UPDATE sandboxes SET active_node_id = $2 WHERE id = $1")
    };
    sqlx::query(q).bind(s.as_uuid()).bind(u).execute(p).await?;
    Ok(())
}
async fn lock_row(tx: &mut sqlx::Transaction<'_, sqlx::Postgres>, q: &'static str, s: SandboxId) {
    sqlx::query(sqlx::AssertSqlSafe(sql!(q)))
        .bind(s.as_uuid())
        .fetch_one(&mut **tx)
        .await
        .unwrap();
}
type ExecRow = crate::store::SandboxExecutionRow;
async fn seed_claim(
    p: &PgPool,
    st: &K8sStore,
    lc: &str,
    att: AttId,
) -> TestResult<(SandboxId, ExecRow)> {
    let sid = SandboxId::new();
    ins_sbx(p, sid, lc).await?;
    let cl = st
        .begin_activation_execution_row(sid, att, Target::Started)
        .await?;
    Ok((sid, cl))
}
fn pod_with_uid(name: &str, uid: &str) -> Pod {
    serde_json::from_value(serde_json::json!({"apiVersion": "v1", "kind": "Pod", "metadata": {"name": name, "namespace": "space", "uid": uid, "resourceVersion": "1"}, "status": {"phase": "Running"}})).expect("pod")
}
#[tokio::test]
async fn failed_create_cleanup_bounds_delete_retries_throttling_and_bounds_store_write()
-> TestResult {
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum C {
        HungDel,
        UnschedDel,
        ThrottledDel,
        HungStore,
        PostDelHung,
        CancelDel,
        C409Same,
        C409Rep,
        AmbiguousPost,
        DiskFork,
        SandboxLock,
        RejPostHung,
    }
    let db = pplx_space_db_test_fixtures::pg_test_db_with_max_connections(5).await?;
    let (sec, ms) = (Duration::from_secs, Duration::from_millis);
    let actor = ActorRef::new(
        UserId::from_uuid(Uuid::from_u128(0x10)),
        OrgId::from_uuid(Uuid::from_u128(0x1)),
        Email::parse("user@example.com")?,
    );
    let tpl = pplx_space_template_model::TemplateName::parse("seed")?;
    let template_ref = TemplateRef {
        template: &tpl,
        content_hash: Some("sha256:seed"),
        boot_mode: CreateBootMode::Fallthrough,
        runtime: "fc",
    };
    let (resources, env) = (
        SandboxResources {
            vcpu: None,
            memory_mib: None,
            disk_mib: None,
        },
        BTreeMap::new(),
    );
    let (auto_lifecycle, template_policy) = (Default::default(), NetworkPolicyV1::default());
    use C::*;
    for case in [
        HungDel,
        UnschedDel,
        ThrottledDel,
        HungStore,
        PostDelHung,
        CancelDel,
        C409Same,
        C409Rep,
        AmbiguousPost,
        DiskFork,
        SandboxLock,
        RejPostHung,
    ] {
        let (sid, fork_tok) = (SandboxId::new(), Uuid::now_v7());
        let init_lc = if case == DiskFork {
            "restoring"
        } else {
            "creating"
        };
        ins_sbx(&db.pool, sid, init_lc).await?;
        if init_lc == "creating" {
            let q = sql!(
                "UPDATE sandboxes SET placement = 'unplaced', active_node_id = NULL WHERE id = $1"
            );
            sqlx::query(q).bind(sid.as_uuid()).execute(&db.pool).await?;
        }
        let lock_nid = NodeId::new();
        if case == DiskFork {
            set_sbx_uuid(&db.pool, sid, true, fork_tok).await?;
        } else if matches!(case, SandboxLock) {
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
        }
        let h = Arc::new(Hooks::default());
        let (h_svc, pool) = (Arc::clone(&h), db.pool.clone());
        let (hung_del, hung_sw) = (
            matches!(case, HungDel | UnschedDel),
            matches!(case, HungStore | DiskFork | SandboxLock),
        );
        let (client, _) = scripted_kube_client_async(move |req| {
            let (h, db_pool) = (Arc::clone(&h_svc), pool.clone());
            async move {
                match req.method {
                    Method::POST => {
                        if case == AmbiguousPost {
                            return kube_status(SC::SERVICE_UNAVAILABLE, "503");
                        }
                        if case == RejPostHung {
                            h.get_seen.notify_one();
                            h.locked.notified().await;
                            return kube_status(SC::FORBIDDEN, "403");
                        }
                        let pod_name = req
                            .body
                            .as_ref()
                            .and_then(|b| b["metadata"]["name"].as_str())
                            .unwrap()
                            .to_owned();
                        *h.pod_name.lock().unwrap() = Some(pod_name.clone());
                        let mut created = pod_with_uid(&pod_name, &format!("{pod_name}-uid"));
                        created.status.get_or_insert_default().phase = Some("Pending".into());
                        pod_reply(&created)
                    }
                    Method::GET => {
                        if hung_sw && h.gets.fetch_add(1, SeqCst) == 0 {
                            h.get_seen.notify_one();
                            h.locked.notified().await;
                        }
                        let pod_name = h.pod_name.lock().unwrap().clone().expect("GET after POST");
                        let uid = if case == C409Rep && h.dels.load(SeqCst) > 0 {
                            format!("{pod_name}-successor-uid")
                        } else {
                            format!("{pod_name}-uid")
                        };
                        let mut pending = pod_with_uid(&pod_name, &uid);
                        let st = pending.status.get_or_insert_default();
                        st.phase = Some("Pending".into());
                        if case == UnschedDel || hung_sw {
                            st.conditions = Some(vec![PC {
                                type_: "PodScheduled".into(),
                                status: "False".into(),
                                reason: Some("Unschedulable".into()),
                                ..Default::default()
                            }]);
                        }
                        pod_reply(&pending)
                    }
                    Method::DELETE => {
                        let cap = h
                            .pod_name
                            .lock()
                            .unwrap()
                            .clone()
                            .expect("DELETE after POST");
                        let (wp, wu) = (
                            format!("/api/v1/namespaces/space/pods/{cap}"),
                            format!("{cap}-uid"),
                        );
                        let gu = req
                            .body
                            .as_ref()
                            .and_then(|b| b["preconditions"]["uid"].as_str());
                        if req.path != wp || gu != Some(wu.as_str()) {
                            if case == CancelDel && h.dels.load(SeqCst) > 0 {
                                return kube_status(SC::NOT_FOUND, "404");
                            }
                            panic!("DELETE mismatch: {} != {wp} / {gu:?} != {wu}", req.path);
                        }
                        let attempt = h.dels.fetch_add(1, SeqCst);
                        if hung_del && attempt == 0 {
                            let ok: bool = sqlx::query_scalar(sql!("SELECT activation_attempt_id IS NOT NULL AND activation_attempt_target_state IS NULL AND activation_attempt_expires_at > NOW() FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active")).bind(sid.as_uuid()).fetch_one(&db_pool).await.expect("row at DELETE");
                            h.disarmed_live.store(ok, SeqCst);
                        }
                        if (case == PostDelHung) && attempt == 0 {
                            h.get_seen.notify_one();
                            h.locked.notified().await;
                            h.del_ok.store(true, SeqCst);
                            return kube_status(SC::OK, "OK");
                        }
                        if case == CancelDel {
                            if attempt == 0 {
                                h.get_seen.notify_one();
                                return std::future::pending::<KubeReply>().await;
                            }
                            return kube_status(SC::INTERNAL_SERVER_ERROR, "Err");
                        }
                        if hung_del && attempt == 0 {
                            std::future::pending::<KubeReply>().await
                        } else if hung_del {
                            h.locked.notified().await;
                            kube_status(SC::OK, "OK")
                        } else if case == C409Same || (case == C409Rep) {
                            kube_status(SC::CONFLICT, "409")
                        } else if case == SandboxLock {
                            kube_status(SC::INTERNAL_SERVER_ERROR, "Err")
                        } else if case == ThrottledDel && attempt == 0 {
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
        sub.budgets = crate::budgets::SubstrateBudgets {
            create_ready: ms(if case == UnschedDel || hung_sw {
                10_000
            } else {
                120
            }),
            create_ready_phase_margin: ms(60),
            preserve_decision: ms(60),
            failed_create_cleanup: ms(400),
            post_cleanup_store_write: ms(120),
            ..sub.budgets
        };
        let (qr_tx, qr_rx) = oneshot::channel();
        let lock_task = if hung_sw || matches!(case, PostDelHung | RejPostHung) {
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
                if case == RejPostHung {
                    lock_row(&mut tx, "SELECT 1 FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active FOR UPDATE", sid).await;
                } else if case == SandboxLock {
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
                    let rows = receipt_rows(sid, gen_id, orig_att.expect("attempt id"));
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
            env: &env,
            auto_lifecycle: &auto_lifecycle,
            network_policy_override: None,
            network_policy_generation: 1,
            template_network_policy: &template_policy,
            template_network_policy_generation: 1,
            restore_from: None,
            restore_lease_token: (case == DiskFork).then_some(fork_tok),
            wait_until_ready: false,
            command_ready_wait: None,
            volume_encryption: false,
            node_pool: None,
            client_id: None,
        };
        if case == CancelDel {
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
            assert!(h.dels.load(SeqCst) >= 2 && active_exec(&sub, sid).await.flatten() == u);
            continue;
        }
        let t0 = std::time::Instant::now();
        let outcome = tokio::time::timeout(sec(5), sub.create_execution(request)).await;

        let (queued_receipt, lock_task) = if case == SandboxLock {
            let qr = tokio::time::timeout(sec(5), qr_rx).await;
            if let Some((tx, h)) = lock_task {
                let _ = tx.send(());
                h.await.unwrap();
            }
            (Some(qr.expect("qr timeout").expect("qr handle")), None)
        } else {
            (None, lock_task)
        };
        let tok = (case == DiskFork).then_some(fork_tok);
        let ctrl = if case == RejPostHung {
            Ok(false)
        } else {
            tokio::time::timeout(sec(1), del_unclaimed(&db.pool, sid, tok)).await
        };
        if let Some((tx, h)) = lock_task {
            let _ = tx.send(());
            h.await.unwrap();
        }
        let (err, ctrl_rm) = (
            outcome.expect("watchdog").err().expect("Err"),
            ctrl.expect("ctrl"),
        );
        assert!(t0.elapsed() < ms(if hung_del { 900 } else { 2_000 }));
        let (exec_row, sbx_ex) = (
            active_exec(&sub, sid).await,
            sbx_lc(&db.pool, sid).await?.is_some(),
        );
        let active_uid = exec_row.as_ref().and_then(Option::as_deref);
        let pn = h.pod_name.lock().unwrap().clone();
        let exp_uid = pn.as_deref().map_or(String::new(), |n| format!("{n}-uid"));
        let dels = h.dels.load(SeqCst);
        match case {
            HungDel | UnschedDel => {
                assert_500(err);
                assert!(dels >= 1 && active_uid == Some(exp_uid.as_str()) && !ctrl_rm && sbx_ex);
                assert!(h.disarmed_live.load(SeqCst));
                h.locked.notify_one();
                drain_cancel(&sub.task_tracker).await;
                assert!(h.dels.load(SeqCst) == 2 && active_exec(&sub, sid).await.is_none());
                let (u, att2) = (PodUid::parse("uid-bf-1")?, AttId::new());
                let (sid2, cl) = seed_claim(&db.pool, &sub.store, "creating", att2).await?;
                let set_exec = |uid: Option<&str>, ip: Option<&str>, st: &str| {
                    sqlx::query(sql!("UPDATE sandbox_k8s_executions SET pod_uid = $2, pod_ip = $3::INET, state = $4 WHERE sandbox_id = $1 AND active"))
                        .bind(sid2.as_uuid()).bind(uid).bind(ip).bind(st).execute(&db.pool)
                };
                set_exec(Some(u.as_str()), Some("10.0.0.9"), "running").await?;
                let (st, k) = (&sub.store, (sid2, cl.generation, att2));
                let dl2 = tokio::time::Instant::now() + sec(2);
                let disarm = |u_t, ts| {
                    st.disarm_created_pod_attempt(sid2, cl.generation, att2, (u_t, ts), dl2)
                };
                assert!(
                    !disarm(Some("uid-other"), cl.updated_at).await?
                        && !disarm(None, cl.updated_at).await?
                );
                let short = st
                    .check_created_pod_cleanup_ownership(
                        k,
                        (&u, cl.updated_at),
                        (sec(2), sec(3600)),
                    )
                    .await?;
                let row: (Option<String>, Option<String>, String) = sqlx::query_as(sql!("SELECT activation_attempt_target_state, host(pod_ip), state FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active")).bind(sid2.as_uuid()).fetch_one(&db.pool).await?;
                assert!(matches!(short, Own::Unmatched));
                assert_eq!(
                    row,
                    (
                        Some("started".into()),
                        Some("10.0.0.9".into()),
                        "running".into()
                    )
                );
                let mut tx = db.pool.begin().await?;
                assert!(claim_mat(&mut *tx, sid2, cl.generation, Some(att2)).await?);
                tx.commit().await?;
                let (g, ts, us) = (cl.generation, cl.updated_at, u.as_str());
                let mk = st
                    .mark_failed_create_sandbox_deleting_for_cleanup(
                        sid2,
                        g,
                        att2,
                        None,
                        (Some(us), ts),
                        dl2,
                    )
                    .await?;
                let stale_f = st
                    .forget_pod_tracking_if_generation_and_attempt(
                        sid2,
                        g,
                        att2,
                        Some((ts, None)),
                        None,
                    )
                    .await?;
                assert!(
                    mk == Dmo::AttemptNoLongerEligible
                        && sbx_lc(&db.pool, sid2).await?.as_deref() == Some("creating")
                );
                assert!(!stale_f && !disarm(Some(us), ts).await? && !disarm(None, ts).await?);
                let pt: time::OffsetDateTime = sqlx::query_scalar(sql!(
                    "SELECT updated_at FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active"
                ))
                .bind(sid2.as_uuid())
                .fetch_one(&db.pool)
                .await?;
                assert!(
                    disarm(Some(us), pt).await?
                        && active_exec(&sub, sid2).await.flatten().as_deref() == Some(us)
                );
            }
            ThrottledDel => {
                assert!(matches!(err, SubstrateError::Timeout { .. }) && dels == 2 && !sbx_ex);
                assert!(exec_row.is_none() && ctrl_rm);
            }
            HungStore | DiskFork => {
                assert_500(err);
                assert!(!ctrl_rm && sbx_ex);
                assert_eq!(sbx_lc(&db.pool, sid).await?.as_deref(), Some("deleting"));
                if case == DiskFork {
                    let tok_r = Uuid::now_v7();
                    let (sid_r, _) =
                        seed_claim(&db.pool, &sub.store, "restoring", AttId::new()).await?;
                    set_sbx_uuid(&db.pool, sid_r, true, tok_r).await?;
                    assert!(!del_unclaimed(&db.pool, sid_r, Some(tok_r)).await);
                } else if matches!(case, HungStore) {
                    let (u3, att3) = (PodUid::parse("uid-cg-fb")?, AttId::new());
                    let (sid3, cl3) = seed_claim(&db.pool, &sub.store, "creating", att3).await?;
                    let mut ex_tx = db.pool.begin().await?;
                    lock_row(&mut ex_tx, "SELECT 1 FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active FOR UPDATE", sid3).await;
                    let (tt3, mut k8s3) = (TaskTracker::new(), sub.k8s.clone());
                    let (c3, log3) = scripted_kube_client(|r| {
                        assert_eq!(r.method, Method::DELETE);
                        kube_status(SC::OK, "OK")
                    });
                    k8s3.client = c3;
                    let (ct, st3, p3) = (
                        sub.cancel_tracker.clone(),
                        sub.store.clone(),
                        cl3.pod_name.clone(),
                    );
                    let mut cg =
                        CancelGuard::new(sid3, cl3.pod_name, cl3.generation, att3, ct, tt3.clone());
                    cg.arm(k8s3, st3, Some(u3), cl3.updated_at);
                    drop(cg);
                    tokio::time::timeout(sec(3), async {
                        while sbx_lc(&db.pool, sid3).await.ok().flatten().as_deref()
                            != Some("deleting")
                        {
                            tokio::time::sleep(ms(25)).await;
                        }
                    })
                    .await
                    .expect("deleting mark");
                    let _ = ex_tx.rollback().await;
                    drain_cancel(&tt3).await;
                    let r = &log3.lock().unwrap();
                    let uid = r[0]
                        .body
                        .as_ref()
                        .and_then(|b| b["preconditions"]["uid"].as_str());
                    assert_eq!(
                        (r.len(), r[0].path.as_str(), uid),
                        (
                            1,
                            format!("/api/v1/namespaces/space/pods/{p3}").as_str(),
                            Some("uid-cg-fb")
                        )
                    );
                }
                let nid = NodeId::new();
                set_sbx_uuid(&db.pool, sid, false, nid.as_uuid()).await?;
                seed_running_exec(&db.pool, sid, false).await?;
                let (gid, aid) = sqlx::query_as::<_, (i64, Option<Uuid>)>(sql!("SELECT generation, activation_attempt_id FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active")).bind(sid.as_uuid()).fetch_one(&db.pool).await?;
                let rows = receipt_rows(sid, gid, aid.expect("armed attempt"));
                let rel = rel_acts(&db.pool, nid, rows).await?;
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
            PostDelHung => {
                assert_500(err);
                assert!(
                    dels == 1
                        && h.del_ok.load(SeqCst)
                        && !ctrl_rm
                        && sbx_ex
                        && active_uid == Some(exp_uid.as_str())
                );
            }
            C409Same => {
                assert_500(err);
                drain_cancel(&sub.task_tracker).await;
                let (u_now, ex) = (
                    active_exec(&sub, sid).await.flatten(),
                    sbx_lc(&db.pool, sid).await?.is_some(),
                );
                assert!(
                    !ctrl_rm
                        && h.dels.load(SeqCst) >= 2
                        && ex
                        && u_now.as_deref() == Some(exp_uid.as_str())
                );
            }
            C409Rep => {
                assert_500(err);
                assert!(dels == 1 && exec_row.is_none());
            }
            AmbiguousPost => {
                let target: Option<String> = sqlx::query_scalar(sql!("SELECT activation_attempt_target_state FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active")).bind(sid.as_uuid()).fetch_one(&db.pool).await?;
                assert!(matches!(err, SubstrateError::Failed { .. }) && dels == 0 && !ctrl_rm);
                assert!(exec_row.is_some() && target.is_none() && sbx_ex);
            }
            SandboxLock => {
                assert_500(err);
                let (nid, rows, jh) = queued_receipt.expect("queued receipt handle");
                assert!(jh.await.expect("queued receipt task")?.is_empty());
                drain_cancel(&sub.task_tracker).await;
                let rel = rel_acts(&db.pool, nid, rows).await?;
                assert!(
                    h.dels.load(SeqCst) == 1
                        && rel.is_empty()
                        && active_exec(&sub, sid).await.is_some()
                );
                assert_ne!(sbx_lc(&db.pool, sid).await?.as_deref(), Some("started"));
            }
            RejPostHung => {
                assert!(matches!(err, SubstrateError::Failed { .. }) && dels == 0);
                drain_cancel(&sub.task_tracker).await;
                assert!(active_exec(&sub, sid).await.is_none());
            }
            CancelDel => unreachable!(),
        }
    }
    Ok(())
}
