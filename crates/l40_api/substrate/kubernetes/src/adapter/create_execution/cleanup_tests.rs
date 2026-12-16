use super::CreateExecutionRequest;
use crate::{
    KubernetesSubstrate as K8sSub,
    metrics::sandbox::api::SandboxApiMetricIdentity,
    store::CreatedPodCleanupOwnership,
    support::CancelGuard,
    test_fixtures::{
        KubeReply, kube_status, pod_reply, scripted_kube_client, scripted_kube_client_async,
        substrate_with_inventory_caches_and_pool as sub_with_pool,
    },
};
use axum::http::{Method, StatusCode as SC};
use k8s_openapi::api::core::v1::Pod;
use pplx_space_accounts::NodeId;
use pplx_space_k8s_ids::PodUid;
use pplx_space_net_common::NetworkPolicyV1;
use pplx_space_sandbox_model::{
    SandboxActivationAttemptId as AttId, SandboxId, SandboxTransitionTargetState as Target,
};
use pplx_space_sandbox_store::{
    create::delete_failed_create_if_unclaimed, delete::delete_with_dependents,
    ingest::release_completed_activations,
    k8s_executions::pod_placement::claim_pod_materialization,
};
use pplx_space_sandbox_test_fixtures::insert_unplaced_k8s_sandbox;
use pplx_space_sql_locator::sql;
use pplx_space_substrate::{
    ActorRef, ControllerError, CreateBootMode, SandboxResources, SubstrateAdapter, SubstrateError,
    TemplateRef,
};
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};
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
    let d = delete_failed_create_if_unclaimed(&mut *tx, s, t)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    d
}
fn assert_500(e: SubstrateError) {
    assert!(matches!(e, SubstrateError::Failed { .. }));
    assert_eq!(ControllerError::from(e).status(), SC::INTERNAL_SERVER_ERROR);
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
    let r = s.store.active_execution_status(id).await.expect("exec");
    r.map(|e| e.pod_uid.map(|u| u.to_string()))
}
async fn set_sbx_uuid(p: &PgPool, s: SandboxId, lease: bool, u: Uuid) -> sqlx::Result<()> {
    let q = if lease {
        sql!(
            "UPDATE sandboxes SET restore_lease_token = $2, restore_lease_expires_at = NOW() + INTERVAL '60 seconds' WHERE id = $1"
        )
    } else {
        sql!("UPDATE sandboxes SET active_node_id = $2 WHERE id = $1")
    };
    sqlx::query(q).bind(s.as_uuid()).bind(u).execute(p).await?;
    Ok(())
}
async fn lock_row(tx: &mut sqlx::Transaction<'_, sqlx::Postgres>, q: &'static str, s: SandboxId) {
    let q = sqlx::AssertSqlSafe(sql!(q));
    sqlx::query(q)
        .bind(s.as_uuid())
        .fetch_one(&mut **tx)
        .await
        .unwrap();
}
fn pod_with_uid(name: &str, uid: &str) -> Pod {
    serde_json::from_value(serde_json::json!({"apiVersion": "v1", "kind": "Pod", "metadata": {"name": name, "namespace": "space", "uid": uid, "resourceVersion": "1"}, "status": {"phase": "Running"}})).expect("pod")
}
#[tokio::test]
async fn failed_create_cleanup_bounds_delete_retries_throttling_and_bounds_store_write()
-> TestResult {
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum CleanupCase {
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
    let actor = ActorRef::new(
        pplx_space_accounts::UserId::from_uuid(Uuid::from_u128(0x10)),
        pplx_space_accounts::OrgId::from_uuid(Uuid::from_u128(0x1)),
        pplx_space_accounts::Email::parse("user@example.com")?,
    );
    let template = pplx_space_template_model::TemplateName::parse("seed")?;
    let template_ref = TemplateRef {
        template: &template,
        content_hash: Some("sha256:seed"),
        boot_mode: CreateBootMode::Fallthrough,
        runtime: "fc",
    };
    let resources = SandboxResources {
        vcpu: None,
        memory_mib: None,
        disk_mib: None,
    };
    let env = BTreeMap::new();
    let auto_lifecycle = pplx_space_auto_lifecycle::AutoLifecyclePolicy::default();
    let template_policy = NetworkPolicyV1::default();
    use CleanupCase::*;
    let cases = [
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
    ];
    for case in cases {
        let sandbox_id = SandboxId::new();
        let fork_tok = Uuid::now_v7();
        let init_lc = if case == DiskFork {
            "restoring"
        } else {
            "creating"
        };
        insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, init_lc).await?;
        let lock_nid = NodeId::new();
        if case == DiskFork {
            set_sbx_uuid(&db.pool, sandbox_id, true, fork_tok).await?;
        } else if matches!(case, SandboxLock) {
            set_sbx_uuid(&db.pool, sandbox_id, false, lock_nid.as_uuid()).await?;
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
        let (h_svc, db_pool_svc) = (Arc::clone(&h), db.pool.clone());
        let (hung_del, hung_sw) = (
            matches!(case, HungDel | UnschedDel),
            matches!(case, HungStore | DiskFork | SandboxLock),
        );
        let (client, _) = scripted_kube_client_async(move |req| {
            let (h, db_pool) = (Arc::clone(&h_svc), db_pool_svc.clone());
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
                        let b = req.body.as_ref();
                        let pod_name = b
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
                            let c = k8s_openapi::api::core::v1::PodCondition {
                                type_: "PodScheduled".into(),
                                status: "False".into(),
                                reason: Some("Unschedulable".into()),
                                ..Default::default()
                            };
                            st.conditions = Some(vec![c]);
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
                            let ok: bool = sqlx::query_scalar(sql!("SELECT activation_attempt_id IS NOT NULL AND activation_attempt_target_state IS NULL AND activation_attempt_expires_at > NOW() FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active")).bind(sandbox_id.as_uuid()).fetch_one(&db_pool).await.expect("row at DELETE");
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
        let mut substrate = sub_with_pool(vec![], vec![], db.pool.clone());
        substrate.k8s.client = client;
        let ms = Duration::from_millis;
        let cr = ms(if case == UnschedDel || hung_sw {
            10_000
        } else {
            120
        });
        substrate.budgets = crate::budgets::SubstrateBudgets {
            create_ready: cr,
            create_ready_phase_margin: ms(60),
            preserve_decision: ms(60),
            failed_create_cleanup: ms(400),
            post_cleanup_store_write: ms(120),
            ..substrate.budgets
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
                    lock_row(&mut tx, "SELECT 1 FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active FOR UPDATE", sandbox_id).await;
                } else if case == SandboxLock {
                    tx.rollback().await.unwrap();
                    seed_running_exec(&pool, sandbox_id, true).await.unwrap();
                    tx = pool.begin().await.unwrap();
                    lock_row(
                        &mut tx,
                        "SELECT 1 FROM sandboxes WHERE id = $1 FOR UPDATE",
                        sandbox_id,
                    )
                    .await;
                    let (gen_id, orig_att) = sqlx::query_as::<_, (i64, Option<Uuid>)>(sql!("SELECT generation, activation_attempt_id FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active")).bind(sandbox_id.as_uuid()).fetch_one(&pool).await.unwrap();
                    let rows = receipt_rows(sandbox_id, gen_id, orig_att.expect("attempt id"));
                    let (p_q, r_q) = (pool.clone(), rows.clone());
                    let jh = tokio::spawn(async move {
                        release_completed_activations(&p_q, lock_nid, r_q).await
                    });
                    tokio::time::timeout(Duration::from_secs(5), async {
                        let q = sql!("SELECT EXISTS (SELECT 1 FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid WHERE NOT l.granted AND a.datname = current_database())");
                        while !sqlx::query_scalar::<_, bool>(q).fetch_one(&pool).await.unwrap() {
                            assert!(!jh.is_finished());
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                    }).await.expect("queued receipt blocked");
                    let _ = qr_tx.send((lock_nid, rows, jh));
                } else {
                    lock_row(&mut tx, "SELECT 1 FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND pod_uid IS NOT NULL FOR UPDATE", sandbox_id).await;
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
            sandbox_id,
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
            tokio::time::timeout(Duration::from_secs(5), async {
                tokio::select! {
                    biased;
                    () = h.get_seen.notified() => {}
                    res = substrate.create_execution(request) => {
                        panic!("expected create_execution to wait on pending DELETE before cancellation, got err={:?}", res.err());
                    }
                }
            })
            .await
            .expect("create_execution never reached pending cleanup DELETE");
            drain_cancel(&substrate.task_tracker).await;
            assert!(h.dels.load(SeqCst) >= 2);
            assert_eq!(
                active_exec(&substrate, sandbox_id).await.flatten(),
                Some(
                    h.pod_name
                        .lock()
                        .unwrap()
                        .as_deref()
                        .map_or(String::new(), |n| format!("{n}-uid"))
                )
            );
            continue;
        }
        let started = std::time::Instant::now();
        let outcome =
            tokio::time::timeout(Duration::from_secs(5), substrate.create_execution(request)).await;
        let elapsed = started.elapsed();
        let (queued_receipt, lock_task) = if case == SandboxLock {
            let qr = tokio::time::timeout(Duration::from_secs(5), qr_rx).await;
            if let Some((tx, h)) = lock_task {
                let _ = tx.send(());
                h.await.unwrap();
            }
            let qr = qr
                .expect("queued receipt timeout")
                .expect("queued receipt handle");
            (Some(qr), None)
        } else {
            (None, lock_task)
        };
        let tok = (case == DiskFork).then_some(fork_tok);
        let ctrl = tokio::time::timeout(
            Duration::from_secs(1),
            del_unclaimed(&db.pool, sandbox_id, tok),
        )
        .await;
        if let Some((tx, h)) = lock_task {
            let _ = tx.send(());
            h.await.unwrap();
        }
        let outcome = outcome.expect("cleanup watchdog");
        let ctrl_rm = ctrl.expect("controller cleanup");
        let max_el = Duration::from_millis(if hung_del { 900 } else { 2_000 });
        assert!(elapsed < max_el, "cleanup took {elapsed:?} > {max_el:?}");
        let err = outcome.err().expect("failed create must return Err");
        let exec_row = active_exec(&substrate, sandbox_id).await;
        let active_uid = exec_row.as_ref().and_then(Option::as_deref);
        let sbx_ex = sbx_lc(&db.pool, sandbox_id).await?.is_some();
        let exp_uid = h
            .pod_name
            .lock()
            .unwrap()
            .as_deref()
            .map_or(String::new(), |n| format!("{n}-uid"));
        let dels = h.dels.load(SeqCst);
        match case {
            HungDel | UnschedDel => {
                assert_500(err);
                assert!(dels >= 1 && active_uid == Some(exp_uid.as_str()) && !ctrl_rm && sbx_ex);
                assert!(h.disarmed_live.load(SeqCst));
                h.locked.notify_one();
                drain_cancel(&substrate.task_tracker).await;
                assert!(
                    h.dels.load(SeqCst) == 2 && active_exec(&substrate, sandbox_id).await.is_none()
                );
                let (sid2, u, att2) = (SandboxId::new(), PodUid::parse("uid-bf-1")?, AttId::new());
                insert_unplaced_k8s_sandbox(&db.pool, sid2, "creating").await?;
                let cl = substrate
                    .store
                    .begin_activation_execution_row(sid2, att2, Target::Started)
                    .await?;
                let set_exec = |uid: Option<&str>, ip: Option<&str>, st: &str| {
                    sqlx::query(sql!("UPDATE sandbox_k8s_executions SET pod_uid = $2, pod_ip = $3::INET, state = $4 WHERE sandbox_id = $1 AND active"))
                        .bind(sid2.as_uuid()).bind(uid).bind(ip).bind(st).execute(&db.pool)
                };
                set_exec(Some(u.as_str()), Some("10.0.0.9"), "running").await?;
                let (st, k) = (&substrate.store, (sid2, cl.generation, att2));
                let sec = Duration::from_secs;
                let (b2, b3600) = (sec(2), sec(3600));
                let dl2 = tokio::time::Instant::now() + b2;
                let disarm = |u_t, ts| {
                    st.disarm_created_pod_attempt(sid2, cl.generation, att2, (u_t, ts), dl2)
                };
                assert!(
                    !disarm(Some("uid-other"), cl.updated_at).await?
                        && !disarm(None, cl.updated_at).await?
                );
                let short = st
                    .check_created_pod_cleanup_ownership(k, (&u, cl.updated_at), (b2, b3600))
                    .await?;
                let row: (Option<String>, Option<String>, String) = sqlx::query_as(sql!("SELECT activation_attempt_target_state, host(pod_ip), state FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active")).bind(sid2.as_uuid()).fetch_one(&db.pool).await?;
                assert!(matches!(short, CreatedPodCleanupOwnership::Unmatched));
                assert_eq!(
                    row,
                    (
                        Some("started".into()),
                        Some("10.0.0.9".into()),
                        "running".into()
                    )
                );
                let mut tx = db.pool.begin().await?;
                assert!(
                    claim_pod_materialization(&mut *tx, sid2, cl.generation, Some(att2)).await?
                );
                tx.commit().await?;
                let mk = st
                    .mark_failed_create_sandbox_deleting_for_cleanup(
                        sid2,
                        cl.generation,
                        att2,
                        None,
                        (Some(u.as_str()), cl.updated_at),
                        dl2,
                    )
                    .await?;
                assert!(
                    matches!(
                        mk,
                        crate::store::CleanupDeletingMarkOutcome::AttemptNoLongerEligible
                    ) && sbx_lc(&db.pool, sid2).await?.as_deref() == Some("creating")
                );
                assert!(
                    !disarm(Some(u.as_str()), cl.updated_at).await?
                        && !disarm(None, cl.updated_at).await?
                );
                let post_ts: time::OffsetDateTime = sqlx::query_scalar(sql!(
                    "SELECT updated_at FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active"
                ))
                .bind(sid2.as_uuid())
                .fetch_one(&db.pool)
                .await?;
                assert!(
                    disarm(Some(u.as_str()), post_ts).await?
                        && active_exec(&substrate, sid2).await.flatten().as_deref()
                            == Some(u.as_str())
                );
            }
            ThrottledDel => {
                assert!(matches!(err, SubstrateError::Timeout { .. }) && dels == 2 && !sbx_ex);
                assert!(exec_row.is_none() && ctrl_rm);
            }
            HungStore | DiskFork => {
                assert_500(err);
                assert!(!ctrl_rm && sbx_ex);
                assert_eq!(
                    sbx_lc(&db.pool, sandbox_id).await?.as_deref(),
                    Some("deleting")
                );
                if case == DiskFork {
                    let (sid_r, tok_r) = (SandboxId::new(), Uuid::now_v7());
                    insert_unplaced_k8s_sandbox(&db.pool, sid_r, "restoring").await?;
                    set_sbx_uuid(&db.pool, sid_r, true, tok_r).await?;
                    substrate
                        .store
                        .begin_activation_execution_row(sid_r, AttId::new(), Target::Started)
                        .await?;
                    assert!(!del_unclaimed(&db.pool, sid_r, Some(tok_r)).await);
                } else if matches!(case, HungStore) {
                    let (sid3, u3, att3) =
                        (SandboxId::new(), PodUid::parse("uid-cg-fb")?, AttId::new());
                    insert_unplaced_k8s_sandbox(&db.pool, sid3, "creating").await?;
                    let cl3 = substrate
                        .store
                        .begin_activation_execution_row(sid3, att3, Target::Started)
                        .await?;
                    let mut ex_tx = db.pool.begin().await?;
                    lock_row(&mut ex_tx, "SELECT 1 FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active FOR UPDATE", sid3).await;
                    let (tt3, mut k8s3) = (TaskTracker::new(), substrate.k8s.clone());
                    let (c3, log3) = scripted_kube_client(|r| {
                        assert_eq!(r.method, Method::DELETE);
                        kube_status(SC::OK, "OK")
                    });
                    k8s3.client = c3;
                    let (ct, st3, p3) = (
                        substrate.cancel_tracker.clone(),
                        substrate.store.clone(),
                        cl3.pod_name.clone(),
                    );
                    let mut cg =
                        CancelGuard::new(sid3, cl3.pod_name, cl3.generation, att3, ct, tt3.clone());
                    cg.arm(k8s3, st3, Some(u3), cl3.updated_at);
                    drop(cg);
                    tokio::time::timeout(Duration::from_secs(3), async {
                        while sbx_lc(&db.pool, sid3).await.ok().flatten().as_deref()
                            != Some("deleting")
                        {
                            tokio::time::sleep(Duration::from_millis(25)).await;
                        }
                    })
                    .await
                    .expect("deleting mark commits while lock blocks disarm");
                    let _ = ex_tx.rollback().await;
                    drain_cancel(&tt3).await;
                    let reqs = log3.lock().unwrap();
                    let uid = reqs[0]
                        .body
                        .as_ref()
                        .and_then(|b| b["preconditions"]["uid"].as_str());
                    assert_eq!(
                        (reqs.len(), reqs[0].path.as_str(), uid),
                        (
                            1,
                            format!("/api/v1/namespaces/space/pods/{p3}").as_str(),
                            Some("uid-cg-fb")
                        )
                    );
                }
                let nid = NodeId::new();
                set_sbx_uuid(&db.pool, sandbox_id, false, nid.as_uuid()).await?;
                seed_running_exec(&db.pool, sandbox_id, false).await?;
                let (gid, aid) = sqlx::query_as::<_, (i64, Option<Uuid>)>(sql!("SELECT generation, activation_attempt_id FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active")).bind(sandbox_id.as_uuid()).fetch_one(&db.pool).await?;
                let rows = receipt_rows(sandbox_id, gid, aid.expect("armed attempt"));
                let rel = release_completed_activations(&db.pool, nid, rows).await?;
                let rem: Option<Uuid> = sqlx::query_scalar(sql!("SELECT activation_attempt_id FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active")).bind(sandbox_id.as_uuid()).fetch_one(&db.pool).await?;
                assert!(
                    rel.is_empty()
                        && rem.is_none()
                        && sbx_lc(&db.pool, sandbox_id).await?.as_deref() == Some("deleting")
                );
                let mut tx = db.pool.begin().await?;
                delete_with_dependents(&mut *tx, sandbox_id).await?;
                tx.commit().await?;
                assert!(sbx_lc(&db.pool, sandbox_id).await?.is_none());
            }
            PostDelHung => {
                assert_500(err);
                assert!(dels == 1 && h.del_ok.load(SeqCst) && !ctrl_rm && sbx_ex);
                assert_eq!(active_uid, Some(exp_uid.as_str()));
            }
            C409Same => {
                assert_500(err);
                drain_cancel(&substrate.task_tracker).await;
                let u_now = active_exec(&substrate, sandbox_id).await.flatten();
                let ex = sbx_lc(&db.pool, sandbox_id).await?.is_some();
                assert!(!ctrl_rm && h.dels.load(SeqCst) >= 2 && ex);
                assert_eq!(u_now.as_deref(), Some(exp_uid.as_str()));
            }
            C409Rep => {
                assert_500(err);
                assert!(dels == 1 && exec_row.is_none());
            }
            AmbiguousPost => {
                let target: Option<String> = sqlx::query_scalar(sql!("SELECT activation_attempt_target_state FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active")).bind(sandbox_id.as_uuid()).fetch_one(&db.pool).await?;
                assert!(matches!(err, SubstrateError::Failed { .. }) && dels == 0 && !ctrl_rm);
                assert!(exec_row.is_some() && target.is_none() && sbx_ex);
            }
            SandboxLock => {
                assert_500(err);
                let (nid, rows, jh) = queued_receipt.expect("queued receipt handle");
                assert!(jh.await.expect("queued receipt task")?.is_empty());
                drain_cancel(&substrate.task_tracker).await;
                let rel = release_completed_activations(&db.pool, nid, rows).await?;
                assert!(h.dels.load(SeqCst) == 1 && rel.is_empty());
                assert!(active_exec(&substrate, sandbox_id).await.is_some());
                assert_ne!(
                    sbx_lc(&db.pool, sandbox_id).await?.as_deref(),
                    Some("started")
                );
            }
            RejPostHung => {
                assert!(matches!(err, SubstrateError::Failed { .. }) && dels == 0);
                drain_cancel(&substrate.task_tracker).await;
                assert!(active_exec(&substrate, sandbox_id).await.is_none());
            }
            CancelDel => unreachable!(),
        }
    }
    Ok(())
}
