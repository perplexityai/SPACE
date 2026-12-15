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
use pplx_space_sandbox_model::SandboxId;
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
    KubeReply, kube_status, pod_reply, scripted_kube_client_async,
    substrate_with_inventory_caches_and_pool,
};

fn pod_with_uid(name: &str, uid: &str) -> Pod {
    serde_json::from_value(serde_json::json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {
            "name": name,
            "namespace": "space",
            "uid": uid,
            "resourceVersion": "1"
        },
        "status": { "phase": "Running" }
    }))
    .expect("valid pod fixture")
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
        pplx_space_accounts::Email::parse("user@example.com".to_string())?,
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

    for case in [
        CleanupCase::HungDeleteBounded,
        CleanupCase::UnschedulableHungDeleteDemoted,
        CleanupCase::ThrottledDeleteRetried,
        CleanupCase::HungStoreWriteBounded,
        CleanupCase::PostDeleteHungStoreWriteBounded,
        CleanupCase::CancelledDuringDeleteRejectedRetainsTracking,
        CleanupCase::Conflict409SameUidRetainsOwnership,
        CleanupCase::Conflict409ReplacedUidRetires,
        CleanupCase::AmbiguousPostErrorPreservesClaim,
        CleanupCase::DiskForkRestoringHungStoreWrite,
        CleanupCase::SandboxRowLockOutlastsSyncBudgets,
        CleanupCase::RejectedPostHungStoreRetiresInBackground,
    ] {
        let sandbox_id = SandboxId::new();
        let fork_tok = Uuid::now_v7();
        let is_disk_fork = matches!(case, CleanupCase::DiskForkRestoringHungStoreWrite);
        insert_unplaced_k8s_sandbox(
            &db.pool,
            sandbox_id,
            if is_disk_fork {
                "restoring"
            } else {
                "creating"
            },
        )
        .await?;
        let sandbox_lock_node_id = pplx_space_accounts::NodeId::new();
        if is_disk_fork {
            sqlx::query(sql!(
                "UPDATE sandboxes SET restore_lease_token = $2, restore_lease_expires_at = NOW() + INTERVAL '60 seconds' WHERE id = $1"
            ))
            .bind(sandbox_id.as_uuid())
            .bind(fork_tok)
            .execute(&db.pool)
            .await?;
        } else if matches!(case, CleanupCase::SandboxRowLockOutlastsSyncBudgets) {
            sqlx::query(sql!(
                "UPDATE sandboxes SET active_node_id = $2 WHERE id = $1"
            ))
            .bind(sandbox_id.as_uuid())
            .bind(sandbox_lock_node_id.as_uuid())
            .execute(&db.pool)
            .await?;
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
        use CleanupCase as CC;
        let is_hung_delete = matches!(
            case,
            CC::HungDeleteBounded | CC::UnschedulableHungDeleteDemoted
        );
        let is_unschedulable = matches!(case, CC::UnschedulableHungDeleteDemoted);
        let is_throttled_delete = matches!(case, CC::ThrottledDeleteRetried);
        let is_sandbox_row_lock = matches!(case, CC::SandboxRowLockOutlastsSyncBudgets);
        let is_hung_store_write = matches!(
            case,
            CC::HungStoreWriteBounded
                | CC::DiskForkRestoringHungStoreWrite
                | CC::SandboxRowLockOutlastsSyncBudgets
        );
        let is_post_delete_hung_store_write = matches!(case, CC::PostDeleteHungStoreWriteBounded);
        let is_cancelled_delete = matches!(case, CC::CancelledDuringDeleteRejectedRetainsTracking);
        let is_409_same = matches!(case, CC::Conflict409SameUidRetainsOwnership);
        let is_409_replaced = matches!(case, CC::Conflict409ReplacedUidRetires);
        let is_ambiguous_post = matches!(case, CC::AmbiguousPostErrorPreservesClaim);
        let is_rejected_post_hung = matches!(case, CC::RejectedPostHungStoreRetiresInBackground);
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
                                message: Some("0/1 nodes are available".into()),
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
                        let want_path = format!("/api/v1/namespaces/space/pods/{captured}");
                        let want_uid = format!("{captured}-uid");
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
                            let (attempt_id, target_state, lease_live): (
                                Option<Uuid>,
                                Option<String>,
                                Option<bool>,
                            ) = sqlx::query_as(sql!(
                                "SELECT activation_attempt_id, activation_attempt_target_state, \
                                 activation_attempt_expires_at > NOW() \
                                 FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active"
                            ))
                            .bind(sandbox_id.as_uuid())
                            .fetch_one(&db_pool)
                            .await
                            .expect("active execution row at DELETE start");
                            h.disarmed_live.store(
                                attempt_id.is_some()
                                    && target_state.is_none()
                                    && lease_live == Some(true),
                                Ordering::SeqCst,
                            );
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
                        if is_hung_delete {
                            std::future::pending::<KubeReply>().await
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
            substrate_with_inventory_caches_and_pool(Vec::new(), Vec::new(), db.pool.clone());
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
                    sqlx::query(sql!(
                        "SELECT 1 FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active FOR UPDATE"
                    ))
                    .bind(sandbox_id.as_uuid())
                    .fetch_one(&mut *tx)
                    .await
                    .expect("lock execution row before rejected POST");
                } else if is_sandbox_row_lock {
                    sqlx::query(sql!(
                        "UPDATE sandbox_k8s_executions
                            SET state = 'running',
                                pod_ip = '10.0.0.42'::INET,
                                activation_attempt_target_state = 'started',
                                route_activation_id = COALESCE(route_activation_id, gen_random_uuid())
                          WHERE sandbox_id = $1 AND active"
                    ))
                    .bind(sandbox_id.as_uuid())
                    .execute(&mut *tx)
                    .await
                    .expect("seed eligible execution before locking sandbox");
                    tx.commit().await.expect("commit eligible execution seed");
                    tx = pool.begin().await.expect("begin sandbox lock tx");
                    sqlx::query(sql!("SELECT 1 FROM sandboxes WHERE id = $1 FOR UPDATE"))
                        .bind(sandbox_id.as_uuid())
                        .fetch_one(&mut *tx)
                        .await
                        .expect("lock sandbox row");
                    let (gen_id, orig_att): (i64, Option<Uuid>) = sqlx::query_as(sql!(
                        "SELECT generation, activation_attempt_id FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active"
                    ))
                    .bind(sandbox_id.as_uuid())
                    .fetch_one(&pool)
                    .await
                    .expect("read active execution for queued receipt");
                    let rows = serde_json::json!([{
                        "sandbox_id": sandbox_id.as_uuid(),
                        "published_lifecycle": "started",
                        "transition_receipt_kind": "activation_completed",
                        "transition_receipt_execution_generation": gen_id,
                        "transition_receipt_activation_attempt_id": orig_att.expect("attempt id"),
                        "transition_receipt_target_state": "started"
                    }]);
                    let (p_q, r_q) = (pool.clone(), rows.clone());
                    let jh = tokio::spawn(async move {
                        pplx_space_sandbox_store::ingest::release_completed_activations(
                            &p_q,
                            sandbox_lock_node_id,
                            r_q,
                        )
                        .await
                    });
                    tokio::time::timeout(Duration::from_secs(5), async {
                        loop {
                            let waiting: bool = sqlx::query_scalar(sql!(
                                "SELECT EXISTS (SELECT 1 FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid WHERE NOT l.granted AND a.datname = current_database())"
                            ))
                            .fetch_one(&pool)
                            .await
                            .expect("poll pg_locks");
                            if waiting {
                                break;
                            }
                            assert!(!jh.is_finished(), "queued receipt exited before blocking on sandboxes lock");
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                    })
                    .await
                    .expect("queued receipt did not block on sandboxes row lock");
                    let _ = qr_tx.send((sandbox_lock_node_id, rows, jh));
                } else {
                    sqlx::query(sql!(
                        "SELECT 1 FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND pod_uid IS NOT NULL FOR UPDATE"
                    ))
                    .bind(sandbox_id.as_uuid())
                    .fetch_one(&mut *tx)
                    .await
                    .expect("lock execution row after metadata persistence");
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
            substrate.task_tracker.close();
            tokio::time::timeout(Duration::from_secs(5), substrate.task_tracker.wait())
                .await
                .expect("CancelGuard cleanup task must complete after rejected background DELETE");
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

        let queued_receipt = if is_sandbox_row_lock {
            Some(qr_rx.await.expect("queued receipt handle"))
        } else {
            None
        };
        let lock_task = if is_sandbox_row_lock {
            if let Some((release_tx, handle)) = lock_task {
                let _ = release_tx.send(());
                handle.await.expect("lock holder task panicked");
            }
            None
        } else {
            lock_task
        };
        let controller_cleanup_result = tokio::time::timeout(Duration::from_millis(250), async {
            let mut tx = db.pool.begin().await?;
            let d = pplx_space_sandbox_store::create::delete_failed_create_if_unclaimed(
                &mut *tx, sandbox_id, None,
            )
            .await?;
            tx.commit().await?;
            Ok::<bool, pplx_space_postgres_pool::DbError>(d)
        })
        .await;

        if let Some((release_tx, handle)) = lock_task {
            let _ = release_tx.send(());
            handle.await.expect("lock holder task panicked");
        }

        let outcome = outcome.expect("failed-create cleanup must finish before watchdog deadline");
        let controller_removed = controller_cleanup_result.expect(
            "controller delete_failed_create_if_unclaimed must not block on adapter lock",
        )?;
        let max_elapsed = Duration::from_millis(if is_hung_delete { 900 } else { 2_000 });
        assert!(
            elapsed < max_elapsed,
            "failed-create cleanup exceeded {max_elapsed:?} (elapsed={elapsed:?})"
        );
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
            CleanupCase::HungDeleteBounded | CleanupCase::UnschedulableHungDeleteDemoted => {
                assert!(
                    matches!(err, SubstrateError::Failed { .. })
                        && ControllerError::from(err).status() == StatusCode::INTERNAL_SERVER_ERROR
                );
                assert!(
                    dels == 1
                        && active_uid == Some(expected_uid.as_str())
                        && h.disarmed_live.load(Ordering::SeqCst)
                        && !controller_removed
                        && sandbox_row_exists
                );
                let (sid2, u) = (SandboxId::new(), PodUid::parse("uid-bf-1")?);
                let att2 = pplx_space_sandbox_model::SandboxActivationAttemptId::new();
                insert_unplaced_k8s_sandbox(&db.pool, sid2, "creating").await?;
                let cl = substrate
                    .store
                    .begin_activation_execution_row(
                        sid2,
                        att2,
                        pplx_space_sandbox_model::SandboxTransitionTargetState::Started,
                    )
                    .await?;
                let set_exec = |uid: Option<&str>, ip: Option<&str>, st: &str| {
                    sqlx::query(sql!("UPDATE sandbox_k8s_executions SET pod_uid = $2, pod_ip = $3::INET, state = $4 WHERE sandbox_id = $1 AND active"))
                        .bind(sid2.as_uuid()).bind(uid).bind(ip).bind(st).execute(&db.pool)
                };
                set_exec(Some(u.as_str()), Some("10.0.0.9"), "running").await?;
                let short = substrate
                    .store
                    .check_created_pod_cleanup_ownership(
                        (sid2, cl.generation, att2),
                        (&u, cl.updated_at),
                        (Duration::from_secs(2), Duration::from_secs(3600)),
                    )
                    .await?;
                let row: (Option<String>, Option<String>, String) = sqlx::query_as(sql!("SELECT activation_attempt_target_state, host(pod_ip), state FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active")).bind(sid2.as_uuid()).fetch_one(&db.pool).await?;
                assert!(
                    matches!(short, crate::store::CreatedPodCleanupOwnership::Unmatched)
                        && row
                            == (
                                Some("started".into()),
                                Some("10.0.0.9".into()),
                                "running".into()
                            )
                );
                set_exec(None, None, "created").await?;
                let own = substrate
                    .store
                    .check_created_pod_cleanup_ownership(
                        (sid2, cl.generation, att2),
                        (&u, cl.updated_at),
                        (Duration::from_secs(2), Duration::from_secs(1)),
                    )
                    .await?;
                let st2 = substrate.store.active_execution_status(sid2).await?;
                assert!(
                    matches!(own, crate::store::CreatedPodCleanupOwnership::Owned(_))
                        && st2.and_then(|e| e.pod_uid) == Some(u)
                );
            }
            CleanupCase::ThrottledDeleteRetried => {
                assert!(
                    matches!(err, SubstrateError::Timeout { .. })
                        && dels == 2
                        && active_exec.is_none()
                        && controller_removed
                        && !sandbox_row_exists
                );
            }
            CleanupCase::HungStoreWriteBounded | CleanupCase::DiskForkRestoringHungStoreWrite => {
                assert!(
                    matches!(err, SubstrateError::Failed { .. })
                        && ControllerError::from(err).status() == StatusCode::INTERNAL_SERVER_ERROR
                        && !controller_removed
                        && sandbox_row_exists
                );
                let lc: String =
                    sqlx::query_scalar(sql!("SELECT lifecycle FROM sandboxes WHERE id = $1"))
                        .bind(sandbox_id.as_uuid())
                        .fetch_one(&db.pool)
                        .await?;
                assert_eq!(lc, "deleting");
                let node_id = pplx_space_accounts::NodeId::new();
                sqlx::query(sql!(
                    "UPDATE sandboxes SET active_node_id = $2 WHERE id = $1"
                ))
                .bind(sandbox_id.as_uuid())
                .bind(node_id.as_uuid())
                .execute(&db.pool)
                .await?;
                sqlx::query(sql!(
                    "UPDATE sandbox_k8s_executions
                        SET state = 'running',
                            pod_ip = '10.0.0.42'::INET,
                            route_activation_id = COALESCE(route_activation_id, gen_random_uuid())
                      WHERE sandbox_id = $1 AND active"
                ))
                .bind(sandbox_id.as_uuid())
                .execute(&db.pool)
                .await?;
                let (gen_id, att_id): (i64, Option<Uuid>) = sqlx::query_as(sql!(
                    "SELECT generation, activation_attempt_id FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active"
                ))
                .bind(sandbox_id.as_uuid())
                .fetch_one(&db.pool)
                .await?;
                let att_id = att_id.expect("armed attempt before receipt");
                let rows = serde_json::json!([{
                    "sandbox_id": sandbox_id.as_uuid(),
                    "published_lifecycle": "started",
                    "transition_receipt_kind": "activation_completed",
                    "transition_receipt_execution_generation": gen_id,
                    "transition_receipt_activation_attempt_id": att_id,
                    "transition_receipt_target_state": "started"
                }]);
                let released = pplx_space_sandbox_store::ingest::release_completed_activations(
                    &db.pool, node_id, rows,
                )
                .await?;
                assert!(released.is_empty());
                let remaining_att: Option<Uuid> = sqlx::query_scalar(sql!(
                    "SELECT activation_attempt_id FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active"
                ))
                .bind(sandbox_id.as_uuid())
                .fetch_one(&db.pool)
                .await?;
                assert!(remaining_att.is_none());
                let lc_after_receipt: String =
                    sqlx::query_scalar(sql!("SELECT lifecycle FROM sandboxes WHERE id = $1"))
                        .bind(sandbox_id.as_uuid())
                        .fetch_one(&db.pool)
                        .await?;
                assert_eq!(lc_after_receipt, "deleting");
                let mut tx = db.pool.begin().await?;
                pplx_space_sandbox_store::delete::delete_with_dependents(&mut *tx, sandbox_id)
                    .await?;
                tx.commit().await?;
                assert!(
                    pplx_space_sandbox_store::get(&db.pool, sandbox_id)
                        .await?
                        .is_none()
                );
            }
            CleanupCase::PostDeleteHungStoreWriteBounded => {
                assert!(
                    matches!(err, SubstrateError::Failed { .. })
                        && ControllerError::from(err).status() == StatusCode::INTERNAL_SERVER_ERROR
                );
                assert!(
                    dels == 1
                        && h.del_ok.load(Ordering::SeqCst)
                        && active_uid == Some(expected_uid.as_str())
                        && !controller_removed
                        && sandbox_row_exists
                );
            }
            CleanupCase::Conflict409SameUidRetainsOwnership => {
                assert!(
                    matches!(err, SubstrateError::Failed { .. })
                        && ControllerError::from(err).status() == StatusCode::INTERNAL_SERVER_ERROR
                        && dels == 1
                        && active_uid == Some(expected_uid.as_str())
                        && !controller_removed
                        && sandbox_row_exists
                );
            }
            CleanupCase::Conflict409ReplacedUidRetires => {
                assert!(
                    matches!(err, SubstrateError::Failed { .. })
                        && ControllerError::from(err).status() == StatusCode::INTERNAL_SERVER_ERROR
                        && dels == 1
                        && active_exec.is_none()
                );
            }
            CleanupCase::AmbiguousPostErrorPreservesClaim => {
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
            CleanupCase::SandboxRowLockOutlastsSyncBudgets => {
                assert!(
                    matches!(err, SubstrateError::Failed { .. })
                        && ControllerError::from(err).status() == StatusCode::INTERNAL_SERVER_ERROR
                );
                let (node_id, rows, jh) = queued_receipt.expect("queued receipt handle");
                assert!(
                    jh.await.expect("queued receipt task")?.is_empty(),
                    "queued receipt winning sandboxes lock first must not publish started"
                );
                substrate.task_tracker.close();
                tokio::time::timeout(Duration::from_secs(10), substrate.task_tracker.wait())
                    .await
                    .expect("cancel guard retry completes after sandbox lock release");
                assert_eq!(h.dels.load(Ordering::SeqCst), 1);
                assert!(
                    substrate
                        .store
                        .active_execution_status(sandbox_id)
                        .await?
                        .is_some()
                );
                // Control: post-cleanup receipt also cannot publish started.
                assert!(
                    pplx_space_sandbox_store::ingest::release_completed_activations(
                        &db.pool, node_id, rows,
                    )
                    .await?
                    .is_empty()
                );
                let lc: String =
                    sqlx::query_scalar(sql!("SELECT lifecycle FROM sandboxes WHERE id = $1"))
                        .bind(sandbox_id.as_uuid())
                        .fetch_one(&db.pool)
                        .await?;
                assert_ne!(lc, "started");
            }
            CleanupCase::RejectedPostHungStoreRetiresInBackground => {
                assert!(matches!(err, SubstrateError::Failed { .. }) && dels == 0);
                substrate.task_tracker.close();
                tokio::time::timeout(Duration::from_secs(10), substrate.task_tracker.wait())
                    .await
                    .expect("cancel guard retires rejected POST claim after lock release");
                assert!(
                    substrate
                        .store
                        .active_execution_status(sandbox_id)
                        .await?
                        .is_none()
                );
            }
            CleanupCase::CancelledDuringDeleteRejectedRetainsTracking => unreachable!(),
        }
    }
    Ok(())
}
