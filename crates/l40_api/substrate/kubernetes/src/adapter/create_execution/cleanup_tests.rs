use std::collections::BTreeMap;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::time::Duration;

use axum::http::{Method, StatusCode};
use k8s_openapi::api::core::v1::Pod;
use pplx_space_k8s_ids::PodUid;
use pplx_space_net_common::NetworkPolicyV1;
use pplx_space_sandbox_model::{
    SandboxActivationAttemptId, SandboxId, SandboxTransitionTargetState,
};
use pplx_space_sandbox_store::{
    create::delete_failed_create_if_unclaimed, delete::delete_with_dependents,
    ingest::release_completed_activations,
};
use pplx_space_sandbox_test_fixtures::insert_unplaced_k8s_sandbox;
use pplx_space_sql_locator::sql;
use pplx_space_substrate::{
    ActorRef, ControllerError, CreateBootMode, SandboxResources, SubstrateAdapter, SubstrateError,
    TemplateRef,
};
use pplx_space_test_env::TestResult;
use tokio::sync::Notify;
use uuid::Uuid;

use super::CreateExecutionRequest;
use crate::metrics::sandbox::api::SandboxApiMetricIdentity;
use crate::test_fixtures::{
    KubeReply, kube_status, pod_reply, scripted_kube_client, scripted_kube_client_async,
    substrate_with_inventory_caches_and_pool,
};
use crate::{KubernetesSubstrate, store::CreatedPodCleanupOwnership, support::CancelGuard};

async fn begin_started(
    s: &KubernetesSubstrate,
    sid: SandboxId,
    att: SandboxActivationAttemptId,
) -> Result<crate::SandboxExecutionRow, SubstrateError> {
    s.store
        .begin_activation_execution_row(sid, att, SandboxTransitionTargetState::Started)
        .await
}
fn receipt_rows(sid: SandboxId, gen_id: i64, att: Uuid) -> serde_json::Value {
    serde_json::json!([{"sandbox_id": sid.as_uuid(), "published_lifecycle": "started", "transition_receipt_kind": "activation_completed", "transition_receipt_execution_generation": gen_id, "transition_receipt_activation_attempt_id": att, "transition_receipt_target_state": "started"}])
}
async fn sandbox_lifecycle(pool: &sqlx::PgPool, sid: SandboxId) -> sqlx::Result<String> {
    sqlx::query_scalar(sql!("SELECT lifecycle FROM sandboxes WHERE id = $1"))
        .bind(sid.as_uuid())
        .fetch_one(pool)
        .await
}
fn assert_demoted_500(err: SubstrateError) {
    assert!(
        matches!(err, SubstrateError::Failed { .. })
            && ControllerError::from(err).status() == StatusCode::INTERNAL_SERVER_ERROR
    );
}
async fn active_gen_att(pool: &sqlx::PgPool, sid: SandboxId) -> sqlx::Result<(i64, Option<Uuid>)> {
    sqlx::query_as(sql!("SELECT generation, activation_attempt_id FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active")).bind(sid.as_uuid()).fetch_one(pool).await
}
async fn seed_running_exec(
    pool: &sqlx::PgPool,
    sid: SandboxId,
    set_target: bool,
) -> sqlx::Result<()> {
    sqlx::query(sql!("UPDATE sandbox_k8s_executions SET state = 'running', pod_ip = '10.0.0.42'::INET, activation_attempt_target_state = CASE WHEN $2 THEN 'started' ELSE activation_attempt_target_state END, route_activation_id = COALESCE(route_activation_id, gen_random_uuid()) WHERE sandbox_id = $1 AND active")).bind(sid.as_uuid()).bind(set_target).execute(pool).await?;
    Ok(())
}
async fn drain_cancel(tt: &tokio_util::task::TaskTracker, msg: &str) {
    tt.close();
    tokio::time::timeout(Duration::from_secs(10), tt.wait())
        .await
        .expect(msg);
}
async fn has_exec(s: &KubernetesSubstrate, sid: SandboxId) -> bool {
    s.store
        .active_execution_status(sid)
        .await
        .expect("exec")
        .is_some()
}
async fn set_active_node(
    pool: &sqlx::PgPool,
    sid: SandboxId,
    node: pplx_space_accounts::NodeId,
) -> sqlx::Result<()> {
    sqlx::query(sql!(
        "UPDATE sandboxes SET active_node_id = $2 WHERE id = $1"
    ))
    .bind(sid.as_uuid())
    .bind(node.as_uuid())
    .execute(pool)
    .await?;
    Ok(())
}
async fn lock_row(tx: &mut sqlx::Transaction<'_, sqlx::Postgres>, q: &'static str, sid: SandboxId) {
    sqlx::query(sqlx::AssertSqlSafe(sql!(q)))
        .bind(sid.as_uuid())
        .fetch_one(&mut **tx)
        .await
        .expect("lock row");
}
fn pod_with_uid(name: &str, uid: &str) -> Pod {
    serde_json::from_value(serde_json::json!({"apiVersion": "v1", "kind": "Pod", "metadata": {"name": name, "namespace": "space", "uid": uid, "resourceVersion": "1"}, "status": {"phase": "Running"}})).expect("pod")
}

#[tokio::test]
async fn failed_create_cleanup_bounds_delete_retries_throttling_and_bounds_store_write()
-> TestResult {
    enum CleanupCase {
        HungDeleteBounded,
        UnschedulableHungDeleteDemoted,
        ThrottledDeleteRetried,
        HungStoreWriteBounded,
        PostDeleteHungStoreWriteBounded,
        CancelledDuringDeleteRejectedRetainsTracking,
        Conflict409SameUidRetainsOwnership,
        Conflict409ReplacedUidRetires,
        AmbiguousPostErrorPreservesClaim,
        DiskForkRestoringHungStoreWrite,
        SandboxRowLockOutlastsSyncBudgets,
        RejectedPostHungStoreRetiresInBackground,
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
    for case in [
        HungDeleteBounded,
        UnschedulableHungDeleteDemoted,
        ThrottledDeleteRetried,
        HungStoreWriteBounded,
        PostDeleteHungStoreWriteBounded,
        CancelledDuringDeleteRejectedRetainsTracking,
        Conflict409SameUidRetainsOwnership,
        Conflict409ReplacedUidRetires,
        AmbiguousPostErrorPreservesClaim,
        DiskForkRestoringHungStoreWrite,
        SandboxRowLockOutlastsSyncBudgets,
        RejectedPostHungStoreRetiresInBackground,
    ] {
        let sandbox_id = SandboxId::new();
        let fork_tok = Uuid::now_v7();
        let is_disk_fork = matches!(case, DiskForkRestoringHungStoreWrite);
        let init_lc = if is_disk_fork {
            "restoring"
        } else {
            "creating"
        };
        insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, init_lc).await?;
        let sandbox_lock_node_id = pplx_space_accounts::NodeId::new();
        if is_disk_fork {
            sqlx::query(sql!("UPDATE sandboxes SET restore_lease_token = $2, restore_lease_expires_at = NOW() + INTERVAL '60 seconds' WHERE id = $1")).bind(sandbox_id.as_uuid()).bind(fork_tok).execute(&db.pool).await?;
        } else if matches!(case, SandboxRowLockOutlastsSyncBudgets) {
            set_active_node(&db.pool, sandbox_id, sandbox_lock_node_id).await?;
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
        let (is_hung_delete, is_unschedulable, is_throttled_delete, is_sandbox_row_lock) = (
            matches!(case, HungDeleteBounded | UnschedulableHungDeleteDemoted),
            matches!(case, UnschedulableHungDeleteDemoted),
            matches!(case, ThrottledDeleteRetried),
            matches!(case, SandboxRowLockOutlastsSyncBudgets),
        );
        let (is_hung_store_write, is_post_delete_hung_store_write, is_cancelled_delete) = (
            matches!(
                case,
                HungStoreWriteBounded
                    | DiskForkRestoringHungStoreWrite
                    | SandboxRowLockOutlastsSyncBudgets
            ),
            matches!(case, PostDeleteHungStoreWriteBounded),
            matches!(case, CancelledDuringDeleteRejectedRetainsTracking),
        );
        let (is_409_same, is_409_replaced, is_ambiguous_post, is_rejected_post_hung) = (
            matches!(case, Conflict409SameUidRetainsOwnership),
            matches!(case, Conflict409ReplacedUidRetires),
            matches!(case, AmbiguousPostErrorPreservesClaim),
            matches!(case, RejectedPostHungStoreRetiresInBackground),
        );
        let (client, _) = scripted_kube_client_async(move |req| {
            let (h, db_pool) = (Arc::clone(&h_svc), db_pool_svc.clone());
            async move {
                match req.method {
                    Method::POST => {
                        if is_ambiguous_post {
                            return kube_status(
                                StatusCode::SERVICE_UNAVAILABLE,
                                "ServiceUnavailable",
                            );
                        }
                        if is_rejected_post_hung {
                            h.get_seen.notify_one();
                            h.locked.notified().await;
                            return kube_status(StatusCode::FORBIDDEN, "Forbidden");
                        }
                        let pod_name = req
                            .body
                            .as_ref()
                            .and_then(|b| b["metadata"]["name"].as_str())
                            .map(str::to_owned)
                            .expect("POST pod name");
                        *h.pod_name.lock().unwrap() = Some(pod_name.clone());
                        let mut created = pod_with_uid(&pod_name, &format!("{pod_name}-uid"));
                        created.status.get_or_insert_default().phase = Some("Pending".into());
                        pod_reply(&created)
                    }
                    Method::GET => {
                        if is_hung_store_write && h.gets.fetch_add(1, Ordering::SeqCst) == 0 {
                            h.get_seen.notify_one();
                            h.locked.notified().await;
                        }
                        let pod_name = h.pod_name.lock().unwrap().clone().expect("GET after POST");
                        let uid = if is_409_replaced && h.dels.load(Ordering::SeqCst) > 0 {
                            format!("{pod_name}-successor-uid")
                        } else {
                            format!("{pod_name}-uid")
                        };
                        let mut pending = pod_with_uid(&pod_name, &uid);
                        let st = pending.status.get_or_insert_default();
                        st.phase = Some("Pending".into());
                        if is_unschedulable || is_hung_store_write {
                            st.conditions = Some(vec![k8s_openapi::api::core::v1::PodCondition {
                                type_: "PodScheduled".into(),
                                status: "False".into(),
                                reason: Some("Unschedulable".into()),
                                ..Default::default()
                            }]);
                        }
                        pod_reply(&pending)
                    }
                    Method::DELETE => {
                        let captured = h
                            .pod_name
                            .lock()
                            .unwrap()
                            .clone()
                            .expect("DELETE after POST");
                        let (want_path, want_uid) = (
                            format!("/api/v1/namespaces/space/pods/{captured}"),
                            format!("{captured}-uid"),
                        );
                        let got_uid = req
                            .body
                            .as_ref()
                            .and_then(|b| b["preconditions"]["uid"].as_str());
                        let target_ok = req.path == want_path && got_uid == Some(want_uid.as_str());
                        if !target_ok {
                            if is_cancelled_delete && h.dels.load(Ordering::SeqCst) > 0 {
                                return kube_status(StatusCode::NOT_FOUND, "NotFound");
                            }
                            panic!(
                                "DELETE target mismatch: path={} (want {want_path}) uid={got_uid:?} (want {want_uid})",
                                req.path
                            );
                        }
                        let attempt = h.dels.fetch_add(1, Ordering::SeqCst);
                        if is_hung_delete && attempt == 0 {
                            let ok: bool = sqlx::query_scalar(sql!("SELECT activation_attempt_id IS NOT NULL AND activation_attempt_target_state IS NULL AND activation_attempt_expires_at > NOW() FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active")).bind(sandbox_id.as_uuid()).fetch_one(&db_pool).await.expect("row at DELETE");
                            h.disarmed_live.store(ok, Ordering::SeqCst);
                        }
                        if is_post_delete_hung_store_write && attempt == 0 {
                            h.get_seen.notify_one();
                            h.locked.notified().await;
                            h.del_ok.store(true, Ordering::SeqCst);
                            return kube_status(StatusCode::OK, "Success");
                        }
                        if is_cancelled_delete {
                            if attempt == 0 {
                                h.get_seen.notify_one();
                                return std::future::pending::<KubeReply>().await;
                            }
                            return kube_status(StatusCode::INTERNAL_SERVER_ERROR, "InternalError");
                        }
                        if is_hung_delete && attempt == 0 {
                            std::future::pending::<KubeReply>().await
                        } else if is_hung_delete {
                            kube_status(StatusCode::OK, "Success")
                        } else if is_409_same || is_409_replaced {
                            kube_status(StatusCode::CONFLICT, "Conflict")
                        } else if is_sandbox_row_lock {
                            kube_status(StatusCode::INTERNAL_SERVER_ERROR, "InternalError")
                        } else if is_throttled_delete && attempt == 0 {
                            kube_status(StatusCode::TOO_MANY_REQUESTS, "TooManyRequests")
                        } else {
                            kube_status(StatusCode::OK, "Success")
                        }
                    }
                    other => panic!("unexpected method {other}"),
                }
            }
        });

        let mut substrate =
            substrate_with_inventory_caches_and_pool(vec![], vec![], db.pool.clone());
        substrate.k8s.client = client;
        let create_ready = Duration::from_millis(if is_unschedulable || is_hung_store_write {
            10_000
        } else {
            120
        });
        substrate.budgets = crate::budgets::SubstrateBudgets {
            create_ready,
            create_ready_phase_margin: Duration::from_millis(60),
            preserve_decision: Duration::from_millis(60),
            failed_create_cleanup: Duration::from_millis(400),
            post_cleanup_store_write: Duration::from_millis(120),
            ..substrate.budgets
        };

        let (qr_tx, qr_rx) = tokio::sync::oneshot::channel();
        let lock_task = if is_hung_store_write
            || is_post_delete_hung_store_write
            || is_rejected_post_hung
        {
            let pool = db.pool.clone();
            let h = Arc::clone(&h);
            let (release_tx, release_rx) = tokio::sync::oneshot::channel();
            let handle = tokio::spawn(async move {
                let mut release_rx = release_rx;
                tokio::select! {
                    () = h.get_seen.notified() => {}
                    _ = &mut release_rx => return,
                }
                let mut tx = pool.begin().await.expect("begin lock tx");
                if is_rejected_post_hung {
                    lock_row(&mut tx, "SELECT 1 FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active FOR UPDATE", sandbox_id).await;
                } else if is_sandbox_row_lock {
                    tx.rollback().await.expect("rollback");
                    seed_running_exec(&pool, sandbox_id, true)
                        .await
                        .expect("seed");
                    tx = pool.begin().await.expect("begin");
                    lock_row(
                        &mut tx,
                        "SELECT 1 FROM sandboxes WHERE id = $1 FOR UPDATE",
                        sandbox_id,
                    )
                    .await;
                    let (gen_id, orig_att) = active_gen_att(&pool, sandbox_id)
                        .await
                        .expect("read active exec");
                    let rows = receipt_rows(sandbox_id, gen_id, orig_att.expect("attempt id"));
                    let (p_q, r_q) = (pool.clone(), rows.clone());
                    let jh = tokio::spawn(async move {
                        release_completed_activations(&p_q, sandbox_lock_node_id, r_q).await
                    });
                    tokio::time::timeout(Duration::from_secs(5), async {
                        while !sqlx::query_scalar::<_, bool>(sql!("SELECT EXISTS (SELECT 1 FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid WHERE NOT l.granted AND a.datname = current_database())")).fetch_one(&pool).await.expect("poll pg_locks") {
                            assert!(!jh.is_finished(), "queued receipt exited before blocking");
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                    }).await.expect("queued receipt did not block on sandboxes row lock");
                    let _ = qr_tx.send((sandbox_lock_node_id, rows, jh));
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
            restore_lease_token: is_disk_fork.then_some(fork_tok),
            wait_until_ready: false,
            command_ready_wait: None,
            volume_encryption: false,
            node_pool: None,
            client_id: None,
        };
        if is_cancelled_delete {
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
            drain_cancel(
                &substrate.task_tracker,
                "CancelGuard completes after rejected background DELETE",
            )
            .await;
            assert!(
                h.dels.load(Ordering::SeqCst) >= 2,
                "CancelGuard must issue a background DELETE after foreground cancellation"
            );
            let active_exec = substrate.store.active_execution_status(sandbox_id).await?;
            let expected_uid = format!(
                "{}-uid",
                h.pod_name
                    .lock()
                    .unwrap()
                    .as_deref()
                    .expect("captured pod name")
            );
            assert_eq!(
                active_exec
                    .as_ref()
                    .and_then(|e| e.pod_uid.as_ref().map(PodUid::as_str)),
                Some(expected_uid.as_str()),
                "cancelled create whose background DELETE is rejected must retain active execution tracking"
            );
            continue;
        }
        let started = std::time::Instant::now();
        let outcome =
            tokio::time::timeout(Duration::from_secs(5), substrate.create_execution(request)).await;
        let elapsed = started.elapsed();

        let (queued_receipt, lock_task) = if is_sandbox_row_lock {
            let qr = tokio::time::timeout(Duration::from_secs(5), qr_rx).await;
            if let Some((release_tx, handle)) = lock_task {
                let _ = release_tx.send(());
                handle.await.expect("lock holder task panicked");
            }
            let qr = qr
                .unwrap_or_else(|_| {
                    panic!(
                        "timed out waiting for queued receipt; watchdog={:?}",
                        outcome.as_ref().map(|r| r.as_ref().err())
                    )
                })
                .expect("queued receipt handle");
            (Some(qr), None)
        } else {
            (None, lock_task)
        };
        let controller_cleanup_result = tokio::time::timeout(Duration::from_millis(250), async {
            let mut tx = db.pool.begin().await?;
            let d = delete_failed_create_if_unclaimed(&mut *tx, sandbox_id, None).await?;
            tx.commit().await?;
            Ok::<_, pplx_space_postgres_pool::DbError>(d)
        })
        .await;

        if let Some((release_tx, handle)) = lock_task {
            let _ = release_tx.send(());
            handle.await.expect("lock holder task panicked");
        }

        let outcome = outcome.expect("cleanup watchdog");
        let controller_removed = controller_cleanup_result.expect("controller cleanup")?;
        let max_el = Duration::from_millis(if is_hung_delete { 900 } else { 2_000 });
        assert!(elapsed < max_el, "cleanup took {elapsed:?} > {max_el:?}");
        let err = outcome.err().expect("failed create must return Err");
        let active_exec = substrate.store.active_execution_status(sandbox_id).await?;
        let active_uid = active_exec
            .as_ref()
            .and_then(|e| e.pod_uid.as_ref().map(PodUid::as_str));
        let sandbox_row_exists: bool =
            sqlx::query_scalar(sql!("SELECT EXISTS(SELECT 1 FROM sandboxes WHERE id = $1)"))
                .bind(sandbox_id.as_uuid())
                .fetch_one(&db.pool)
                .await?;
        let expected_uid = h
            .pod_name
            .lock()
            .unwrap()
            .as_deref()
            .map(|n| format!("{n}-uid"))
            .unwrap_or_default();
        let dels = h.dels.load(Ordering::SeqCst);
        match case {
            HungDeleteBounded | UnschedulableHungDeleteDemoted => {
                assert_demoted_500(err);
                assert!(
                    dels >= 1
                        && h.disarmed_live.load(Ordering::SeqCst)
                        && !controller_removed
                        && sandbox_row_exists
                );
                drain_cancel(
                    &substrate.task_tracker,
                    "cancel guard retries unconfirmed inline DELETE",
                )
                .await;
                assert!(
                    h.dels.load(Ordering::SeqCst) == 2 && !has_exec(&substrate, sandbox_id).await
                );
                let (sid2, u, att2) = (
                    SandboxId::new(),
                    PodUid::parse("uid-bf-1")?,
                    SandboxActivationAttemptId::new(),
                );
                insert_unplaced_k8s_sandbox(&db.pool, sid2, "creating").await?;
                let cl = begin_started(&substrate, sid2, att2).await?;
                let set_exec = |uid: Option<&str>, ip: Option<&str>, st: &str| {
                    sqlx::query(sql!("UPDATE sandbox_k8s_executions SET pod_uid = $2, pod_ip = $3::INET, state = $4 WHERE sandbox_id = $1 AND active"))
                        .bind(sid2.as_uuid()).bind(uid).bind(ip).bind(st).execute(&db.pool)
                };
                set_exec(Some(u.as_str()), Some("10.0.0.9"), "running").await?;
                let (st, k) = (&substrate.store, (sid2, cl.generation, att2));
                let short = st
                    .check_created_pod_cleanup_ownership(
                        k,
                        (&u, cl.updated_at),
                        (Duration::from_secs(2), Duration::from_secs(3600)),
                    )
                    .await?;
                let row: (Option<String>, Option<String>, String) = sqlx::query_as(sql!("SELECT activation_attempt_target_state, host(pod_ip), state FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active")).bind(sid2.as_uuid()).fetch_one(&db.pool).await?;
                assert!(
                    matches!(short, CreatedPodCleanupOwnership::Unmatched)
                        && row
                            == (
                                Some("started".into()),
                                Some("10.0.0.9".into()),
                                "running".into()
                            )
                );
                set_exec(None, None, "created").await?;
                let own = st
                    .check_created_pod_cleanup_ownership(
                        k,
                        (&u, cl.updated_at),
                        (Duration::from_secs(2), Duration::from_secs(1)),
                    )
                    .await?;
                let got_u = st
                    .active_execution_status(sid2)
                    .await?
                    .and_then(|e| e.pod_uid);
                assert!(matches!(own, CreatedPodCleanupOwnership::Owned(_)) && got_u == Some(u));
            }
            ThrottledDeleteRetried => {
                assert!(
                    matches!(err, SubstrateError::Timeout { .. })
                        && dels == 2
                        && active_exec.is_none()
                        && controller_removed
                        && !sandbox_row_exists
                );
            }
            HungStoreWriteBounded | DiskForkRestoringHungStoreWrite => {
                assert_demoted_500(err);
                assert!(!controller_removed && sandbox_row_exists);
                assert_eq!(sandbox_lifecycle(&db.pool, sandbox_id).await?, "deleting");
                if matches!(case, HungStoreWriteBounded) {
                    let (sid3, u3, att3) = (
                        SandboxId::new(),
                        PodUid::parse("uid-cg-fb")?,
                        SandboxActivationAttemptId::new(),
                    );
                    insert_unplaced_k8s_sandbox(&db.pool, sid3, "creating").await?;
                    let cl3 = begin_started(&substrate, sid3, att3).await?;
                    let mut ex_tx = db.pool.begin().await?;
                    lock_row(&mut ex_tx, "SELECT 1 FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active FOR UPDATE", sid3).await;
                    let (tt3, mut k8s3) =
                        (tokio_util::task::TaskTracker::new(), substrate.k8s.clone());
                    let (c3, log3) = scripted_kube_client(|req| {
                        assert_eq!(req.method, Method::DELETE);
                        kube_status(StatusCode::OK, "Success")
                    });
                    k8s3.client = c3;
                    let (ct, st3) = (substrate.cancel_tracker.clone(), substrate.store.clone());
                    let mut cg =
                        CancelGuard::new(sid3, cl3.pod_name, cl3.generation, att3, ct, tt3.clone());
                    cg.arm(k8s3, st3, Some(u3), cl3.updated_at);
                    drop(cg);
                    tokio::time::timeout(Duration::from_secs(6), async {
                        while sandbox_lifecycle(&db.pool, sid3).await.unwrap_or_default()
                            != "deleting"
                        {
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                    })
                    .await
                    .expect(
                        "cancel guard deleting mark commits while execution lock blocks disarm",
                    );
                    let _ = ex_tx.rollback().await;
                    drain_cancel(&tt3, "fallback cancel guard completes").await;
                    assert_eq!(log3.lock().unwrap().len(), 1);
                }
                let node_id = pplx_space_accounts::NodeId::new();
                sqlx::query(sql!(
                    "UPDATE sandboxes SET active_node_id = $2 WHERE id = $1"
                ))
                .bind(sandbox_id.as_uuid())
                .bind(node_id.as_uuid())
                .execute(&db.pool)
                .await?;
                seed_running_exec(&db.pool, sandbox_id, false).await?;
                let (gen_id, att_id) = active_gen_att(&db.pool, sandbox_id).await?;
                let att_id = att_id.expect("armed attempt before receipt");
                let rows = receipt_rows(sandbox_id, gen_id, att_id);
                let released = release_completed_activations(&db.pool, node_id, rows).await?;
                assert!(released.is_empty());
                let rem: Option<Uuid> = sqlx::query_scalar(sql!("SELECT activation_attempt_id FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active")).bind(sandbox_id.as_uuid()).fetch_one(&db.pool).await?;
                assert!(
                    rem.is_none() && sandbox_lifecycle(&db.pool, sandbox_id).await? == "deleting"
                );
                let mut tx = db.pool.begin().await?;
                delete_with_dependents(&mut *tx, sandbox_id).await?;
                tx.commit().await?;
                assert!(
                    pplx_space_sandbox_store::get(&db.pool, sandbox_id)
                        .await?
                        .is_none()
                );
            }
            PostDeleteHungStoreWriteBounded => {
                assert_demoted_500(err);
                assert!(
                    dels == 1
                        && h.del_ok.load(Ordering::SeqCst)
                        && active_uid == Some(expected_uid.as_str())
                        && !controller_removed
                        && sandbox_row_exists
                );
            }
            Conflict409SameUidRetainsOwnership => {
                assert_demoted_500(err);
                assert!(
                    dels >= 1
                        && active_uid == Some(expected_uid.as_str())
                        && !controller_removed
                        && sandbox_row_exists
                );
            }
            Conflict409ReplacedUidRetires => {
                assert_demoted_500(err);
                assert!(dels == 1 && active_exec.is_none());
            }
            AmbiguousPostErrorPreservesClaim => {
                let target: Option<String> = sqlx::query_scalar(sql!(
                    "SELECT activation_attempt_target_state FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active"
                ))
                .bind(sandbox_id.as_uuid())
                .fetch_one(&db.pool)
                .await?;
                assert!(
                    matches!(err, SubstrateError::Failed { .. })
                        && dels == 0
                        && active_exec.is_some()
                        && target.is_none()
                        && !controller_removed
                        && sandbox_row_exists
                );
            }
            SandboxRowLockOutlastsSyncBudgets => {
                assert_demoted_500(err);
                let (node_id, rows, jh) = queued_receipt.expect("queued receipt handle");
                assert!(
                    jh.await.expect("queued receipt task")?.is_empty(),
                    "queued receipt winning sandboxes lock first must not publish started"
                );
                drain_cancel(&substrate.task_tracker, "cancel guard retry completes").await;
                assert!(
                    h.dels.load(Ordering::SeqCst) == 1 && has_exec(&substrate, sandbox_id).await
                );
                assert!(
                    release_completed_activations(&db.pool, node_id, rows)
                        .await?
                        .is_empty()
                );
                assert_ne!(sandbox_lifecycle(&db.pool, sandbox_id).await?, "started");
            }
            RejectedPostHungStoreRetiresInBackground => {
                assert!(matches!(err, SubstrateError::Failed { .. }) && dels == 0);
                drain_cancel(
                    &substrate.task_tracker,
                    "cancel guard retires rejected POST claim",
                )
                .await;
                assert!(!has_exec(&substrate, sandbox_id).await);
            }
            CancelledDuringDeleteRejectedRetainsTracking => unreachable!(),
        }
    }
    Ok(())
}
