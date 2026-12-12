use std::collections::BTreeMap;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};

use axum::http::{Method, Request, Response, StatusCode};
use kube::client::Body;
use kube::runtime::watcher::Event;
use pplx_space_net_common::NetworkPolicyV1;
use pplx_space_sandbox_test_fixtures::insert_unplaced_k8s_sandbox;
use pplx_space_substrate::{ActorRef, CreateBootMode, SandboxResources, TemplateRef};
use pplx_space_test_env::TestResult;
use sqlx::postgres::PgPoolOptions;
use tokio::sync::Notify;
use tower::service_fn;

use super::*;
use crate::metrics::sandbox::api::SandboxApiMetricIdentity;
use crate::test_fixtures::{
    KubeReply, kube_status, pod_reply, scripted_kube_client_async,
    substrate_with_inventory_caches_and_pool, substrate_with_store_client_proxy_port_and_pod,
};

fn pod_with_uid(name: &str, uid: &str) -> Pod {
    serde_json::from_value(serde_json::json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": { "name": name, "namespace": "space", "uid": uid, "resourceVersion": "1" },
        "status": { "phase": "Running" }
    }))
    .expect("valid pod fixture")
}

fn json_response(status: StatusCode, body: serde_json::Value) -> Response<Body> {
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(&body).expect("json body")))
        .expect("http response")
}

fn status_json(code: u16, reason: &str) -> serde_json::Value {
    serde_json::json!({
        "kind": "Status",
        "apiVersion": "v1",
        "status": "Failure",
        "reason": reason,
        "code": code,
    })
}

enum ScriptedGet {
    Reply(StatusCode, serde_json::Value),
    Hang,
}

struct DeleteConfirmHarness {
    substrate: KubernetesSubstrate,
    writer: sandbox_pod_view::SandboxPodWriter,
    publisher: pod_reflector::PodEventPublisher,
    delete_seen: Arc<Notify>,
    gets: Arc<AtomicUsize>,
    get_notifies: Arc<Mutex<Vec<Arc<Notify>>>>,
}

fn build_confirm_harness(
    seeded: Vec<Pod>,
    delete_pod: Pod,
    get_replies: Vec<ScriptedGet>,
    blocking_delete_timeout: Duration,
) -> Result<DeleteConfirmHarness, Box<dyn std::error::Error + Send + Sync>> {
    let delete_seen = Arc::new(Notify::new());
    let gets = Arc::new(AtomicUsize::new(0));
    let get_notifies: Arc<Mutex<Vec<Arc<Notify>>>> = Arc::new(Mutex::new(Vec::new()));
    let queue = Arc::new(Mutex::new(get_replies));

    let delete_seen_svc = Arc::clone(&delete_seen);
    let gets_svc = Arc::clone(&gets);
    let get_notifies_svc = Arc::clone(&get_notifies);
    let svc = service_fn(move |req: Request<Body>| {
        let delete_seen = Arc::clone(&delete_seen_svc);
        let gets = Arc::clone(&gets_svc);
        let get_notifies = Arc::clone(&get_notifies_svc);
        let queue = Arc::clone(&queue);
        let delete_pod = delete_pod.clone();
        async move {
            match *req.method() {
                Method::DELETE => {
                    delete_seen.notify_one();
                    Ok::<_, std::convert::Infallible>(json_response(
                        StatusCode::OK,
                        serde_json::to_value(&delete_pod).expect("pod json"),
                    ))
                }
                Method::GET => {
                    let idx = gets.fetch_add(1, Ordering::SeqCst);
                    if let Some(n) = get_notifies.lock().expect("notifies").get(idx).cloned() {
                        n.notify_one();
                    }
                    let next = queue.lock().expect("response queue").remove(0);
                    match next {
                        ScriptedGet::Reply(status, body) => Ok(json_response(status, body)),
                        ScriptedGet::Hang => std::future::pending().await,
                    }
                }
                ref other => panic!("unexpected method {other}"),
            }
        }
    });

    let pool = PgPoolOptions::new()
        .acquire_timeout(Duration::from_millis(1))
        .connect_lazy("postgres://postgres@127.0.0.1:1/postgres")?;
    let mut substrate = substrate_with_store_client_proxy_port_and_pod(
        pool,
        Client::new(svc, "space"),
        DEFAULT_SANDBOX_PROXY_PORT,
        None,
    );
    let (pod_store, _, writer) = sandbox_pod_view::seeded_sandbox_pod_cache(seeded);
    let (pod_events, publisher) = pod_reflector::PodEvents::new();
    substrate.pod_store = pod_store;
    substrate.pod_events = pod_events;
    substrate.k8s.k8s_blocking_delete_timeout = blocking_delete_timeout;
    Ok(DeleteConfirmHarness {
        substrate,
        writer,
        publisher,
        delete_seen,
        gets,
        get_notifies,
    })
}

async fn wait_subscriber(publisher: &pod_reflector::PodEventPublisher) {
    const MAX_YIELDS: usize = 1_000;
    for _ in 0..MAX_YIELDS {
        if publisher.receiver_count() > 0 {
            tokio::task::yield_now().await;
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("reflector subscriber did not register within {MAX_YIELDS} yields");
}

fn emit(
    writer: &mut sandbox_pod_view::SandboxPodWriter,
    publisher: &pod_reflector::PodEventPublisher,
    ev: Event<SandboxPodView>,
) {
    writer.apply_watcher_event(&ev);
    publisher.record_watcher_event(&ev);
}

#[tokio::test(start_paused = true)]
async fn early_reflector_wakeup_near_deadline_clamps_get_and_does_not_stack_deadline_get()
-> TestResult {
    // Case 1: Wake up 500ms before the 3s deadline (>= 200ms RTT floor, < 2s fallback GET):
    // clamps early GET to 500ms and does not stack a second deadline GET.
    let pod_name = "space-sbx-near-deadline-g1";
    let expected_uid = PodUid::parse("target-uid-1")?;
    let target = pod_with_uid(pod_name, expected_uid.as_str());
    let mut h = build_confirm_harness(
        vec![target.clone()],
        target.clone(),
        vec![ScriptedGet::Hang],
        Duration::from_secs(3),
    )?;

    let started = Instant::now();
    let del = h
        .substrate
        .k8s_blocking_delete_sandbox_pod_if_uid(pod_name, &expected_uid);
    let drv = async {
        h.delete_seen.notified().await;
        wait_subscriber(&h.publisher).await;
        tokio::time::sleep(Duration::from_millis(2500)).await;
        emit(&mut h.writer, &h.publisher, Event::Delete(target.into()));
    };
    let (outcome, ()) = tokio::join!(del, drv);
    assert_eq!(outcome?, K8sBlockingDeleteOutcome::TimedOut);
    assert_eq!(
        h.gets.load(Ordering::SeqCst),
        1,
        "clamped early GET that hits deadline must not stack a second deadline GET"
    );
    assert_eq!(
        started.elapsed(),
        Duration::from_secs(3),
        "early GET near deadline must clamp to remaining budget instead of adding a full 2s overrun"
    );

    // Case 2: Wake up 50ms before the 3s deadline (< 200ms RTT floor):
    // skips the doomed sub-RTT early GET, waits until `deadline`, and issues the single final GET.
    let target = pod_with_uid(pod_name, expected_uid.as_str());
    let mut h = build_confirm_harness(
        vec![target.clone()],
        target.clone(),
        vec![ScriptedGet::Reply(
            StatusCode::NOT_FOUND,
            status_json(404, "NotFound"),
        )],
        Duration::from_secs(3),
    )?;
    let started = Instant::now();
    let del = h
        .substrate
        .k8s_blocking_delete_sandbox_pod_if_uid(pod_name, &expected_uid);
    let drv = async {
        h.delete_seen.notified().await;
        wait_subscriber(&h.publisher).await;
        tokio::time::sleep(Duration::from_millis(2950)).await;
        emit(&mut h.writer, &h.publisher, Event::Delete(target.into()));
    };
    let (outcome, ()) = tokio::join!(del, drv);
    assert_eq!(outcome?, K8sBlockingDeleteOutcome::Deleted);
    assert_eq!(
        h.gets.load(Ordering::SeqCst),
        1,
        "sub-RTT wakeup must skip early GET and issue only the single final deadline GET"
    );
    assert_eq!(
        started.elapsed(),
        Duration::from_secs(3),
        "sub-RTT wakeup must wait until deadline before issuing the final GET"
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn inconclusive_early_get_retries_once_after_backoff_then_caps_to_deadline() -> TestResult {
    enum Case {
        Transient429Recovers,
        TransientTimeoutRecovers,
        Sustained429SleepsToDeadline,
    }
    for case in [
        Case::Transient429Recovers,
        Case::TransientTimeoutRecovers,
        Case::Sustained429SleepsToDeadline,
    ] {
        let pod_name = "space-sbx-inconclusive-g1";
        let expected_uid = PodUid::parse("target-uid-1")?;
        let target = pod_with_uid(pod_name, expected_uid.as_str());
        let (replies, expected_outcome, expected_gets, max_elapsed, min_elapsed) = match case {
            Case::Transient429Recovers => (
                vec![
                    ScriptedGet::Reply(
                        StatusCode::TOO_MANY_REQUESTS,
                        status_json(429, "TooManyRequests"),
                    ),
                    ScriptedGet::Reply(StatusCode::NOT_FOUND, status_json(404, "NotFound")),
                ],
                K8sBlockingDeleteOutcome::Deleted,
                2,
                Duration::from_secs(2),
                K8S_BLOCKING_DELETE_INCONCLUSIVE_BACKOFF,
            ),
            Case::TransientTimeoutRecovers => (
                vec![
                    ScriptedGet::Hang,
                    ScriptedGet::Reply(StatusCode::NOT_FOUND, status_json(404, "NotFound")),
                ],
                K8sBlockingDeleteOutcome::Deleted,
                2,
                Duration::from_secs(4),
                K8S_BLOCKING_DELETE_FALLBACK_GET_TIMEOUT + K8S_BLOCKING_DELETE_INCONCLUSIVE_BACKOFF,
            ),
            Case::Sustained429SleepsToDeadline => (
                vec![
                    ScriptedGet::Reply(
                        StatusCode::TOO_MANY_REQUESTS,
                        status_json(429, "TooManyRequests"),
                    ),
                    ScriptedGet::Reply(
                        StatusCode::TOO_MANY_REQUESTS,
                        status_json(429, "TooManyRequests"),
                    ),
                    ScriptedGet::Reply(StatusCode::NOT_FOUND, status_json(404, "NotFound")),
                ],
                K8sBlockingDeleteOutcome::Deleted,
                3,
                Duration::from_secs(31),
                Duration::from_secs(30),
            ),
        };
        let mut h = build_confirm_harness(
            vec![target.clone()],
            target.clone(),
            replies,
            Duration::from_secs(30),
        )?;

        let started = Instant::now();
        let del = h
            .substrate
            .k8s_blocking_delete_sandbox_pod_if_uid(pod_name, &expected_uid);
        let drv = async {
            h.delete_seen.notified().await;
            wait_subscriber(&h.publisher).await;
            emit(&mut h.writer, &h.publisher, Event::Delete(target.into()));
        };
        let (outcome, ()) = tokio::join!(del, drv);
        assert_eq!(outcome?, expected_outcome);
        assert_eq!(h.gets.load(Ordering::SeqCst), expected_gets);
        let elapsed = started.elapsed();
        assert!(
            elapsed >= min_elapsed && elapsed <= max_elapsed,
            "elapsed {elapsed:?} outside [{min_elapsed:?}, {max_elapsed:?}]"
        );
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn flapping_stale_uids_stop_at_early_get_cap_and_sleep_to_deadline() -> TestResult {
    let pod_name = "space-sbx-flap-g1";
    let expected_uid = PodUid::parse("target-uid-1")?;
    let target = pod_with_uid(pod_name, expected_uid.as_str());
    let target_val = serde_json::to_value(&target)?;
    let mut h = build_confirm_harness(
        vec![],
        target.clone(),
        vec![
            ScriptedGet::Reply(StatusCode::OK, target_val.clone()),
            ScriptedGet::Reply(StatusCode::OK, target_val.clone()),
            ScriptedGet::Reply(StatusCode::OK, target_val),
            ScriptedGet::Reply(StatusCode::NOT_FOUND, status_json(404, "NotFound")),
        ],
        Duration::from_secs(30),
    )?;
    let notifies: Vec<Arc<Notify>> = (0..K8S_BLOCKING_DELETE_MAX_EARLY_GETS)
        .map(|_| Arc::new(Notify::new()))
        .collect();
    *h.get_notifies.lock().expect("notifies") = notifies.clone();

    let started = Instant::now();
    let del = h
        .substrate
        .k8s_blocking_delete_sandbox_pod_if_uid(pod_name, &expected_uid);
    let drv = async {
        h.delete_seen.notified().await;
        for (idx, notify) in notifies.iter().enumerate() {
            wait_subscriber(&h.publisher).await;
            let stale = pod_with_uid(pod_name, &format!("stale-uid-{idx}"));
            emit(&mut h.writer, &h.publisher, Event::Apply(stale.into()));
            notify.notified().await;
        }
        // Emit one more distinct stale UID after hitting the early-GET cap.
        wait_subscriber(&h.publisher).await;
        let extra = pod_with_uid(pod_name, "stale-uid-overflow");
        emit(&mut h.writer, &h.publisher, Event::Apply(extra.into()));
    };
    let (outcome, ()) = tokio::join!(del, drv);
    assert_eq!(outcome?, K8sBlockingDeleteOutcome::Deleted);
    assert_eq!(
        h.gets.load(Ordering::SeqCst),
        K8S_BLOCKING_DELETE_MAX_EARLY_GETS + 1,
        "early GETs must stop at K8S_BLOCKING_DELETE_MAX_EARLY_GETS before the single deadline GET"
    );
    assert_eq!(started.elapsed(), Duration::from_secs(30));
    Ok(())
}

#[tokio::test]
async fn failed_create_cleanup_bounds_delete_retries_throttling_and_bounds_store_write()
-> TestResult {
    enum CleanupCase {
        HungDeleteBounded,
        ThrottledDeleteRetried,
        HungStoreWriteBounded,
    }

    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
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
        CleanupCase::ThrottledDeleteRetried,
        CleanupCase::HungStoreWriteBounded,
    ] {
        let sandbox_id = SandboxId::new();
        insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "creating").await?;
        let delete_attempts = Arc::new(AtomicUsize::new(0));
        let delete_attempts_svc = Arc::clone(&delete_attempts);
        let first_get_seen = Arc::new(Notify::new());
        let first_get_seen_svc = Arc::clone(&first_get_seen);
        let lock_acquired = Arc::new(Notify::new());
        let lock_acquired_svc = Arc::clone(&lock_acquired);
        let get_calls = Arc::new(AtomicUsize::new(0));
        let get_calls_svc = Arc::clone(&get_calls);

        let is_hung_delete = matches!(case, CleanupCase::HungDeleteBounded);
        let is_throttled_delete = matches!(case, CleanupCase::ThrottledDeleteRetried);
        let is_hung_store_write = matches!(case, CleanupCase::HungStoreWriteBounded);
        let (client, _) = scripted_kube_client_async(move |req| {
            let delete_attempts = Arc::clone(&delete_attempts_svc);
            let first_get_seen = Arc::clone(&first_get_seen_svc);
            let lock_acquired = Arc::clone(&lock_acquired_svc);
            let get_calls = Arc::clone(&get_calls_svc);
            async move {
                match req.method {
                    Method::POST => {
                        let pod_name = format!("space-sbx-{sandbox_id}-g1");
                        let created = serde_json::from_value::<Pod>(serde_json::json!({
                            "apiVersion": "v1",
                            "kind": "Pod",
                            "metadata": {
                                "name": pod_name,
                                "namespace": "space",
                                "uid": format!("{pod_name}-uid"),
                                "resourceVersion": "1"
                            },
                            "status": { "phase": "Pending" }
                        }))
                        .expect("valid pod");
                        pod_reply(&created)
                    }
                    Method::GET => {
                        // The first GET runs inside readiness wait, strictly after
                        // `remember_fenced_pod_metadata` has committed `pod_uid`.
                        // Synchronize the FOR UPDATE row lock here so it can neither
                        // deadlock metadata persistence nor arrive after cleanup.
                        if is_hung_store_write && get_calls.fetch_add(1, Ordering::SeqCst) == 0 {
                            first_get_seen.notify_one();
                            lock_acquired.notified().await;
                        }
                        let pod_name = format!("space-sbx-{sandbox_id}-g1");
                        let pending = serde_json::from_value::<Pod>(serde_json::json!({
                            "apiVersion": "v1",
                            "kind": "Pod",
                            "metadata": {
                                "name": pod_name,
                                "namespace": "space",
                                "uid": format!("{pod_name}-uid"),
                                "resourceVersion": "1"
                            },
                            "status": { "phase": "Pending" }
                        }))
                        .expect("valid pod");
                        pod_reply(&pending)
                    }
                    Method::DELETE => {
                        let attempt = delete_attempts.fetch_add(1, Ordering::SeqCst);
                        if is_hung_delete {
                            std::future::pending::<KubeReply>().await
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
        substrate.budgets = crate::budgets::SubstrateBudgets {
            create_ready: Duration::from_millis(120),
            create_ready_phase_margin: Duration::from_millis(60),
            preserve_decision: Duration::from_millis(60),
            failed_create_cleanup: Duration::from_millis(400),
            post_cleanup_store_write: Duration::from_millis(120),
            ..substrate.budgets
        };

        // Hold an exclusive row lock on `sandbox_k8s_executions` once the first
        // post-create readiness GET fires (after `remember_fenced_pod_metadata`
        // has committed) so `forget_created_pod_tracking` blocks past
        // `post_cleanup_store_write`.
        let lock_task = if is_hung_store_write {
            let pool = db.pool.clone();
            let first_get_seen = Arc::clone(&first_get_seen);
            let lock_acquired = Arc::clone(&lock_acquired);
            let (release_tx, release_rx) = tokio::sync::oneshot::channel();
            let handle = tokio::spawn(async move {
                let mut release_rx = release_rx;
                tokio::select! {
                    () = first_get_seen.notified() => {}
                    _ = &mut release_rx => return,
                }
                let mut tx = pool.begin().await.expect("begin lock tx");
                sqlx::query(
                    "SELECT 1 FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND pod_uid IS NOT NULL FOR UPDATE",
                )
                .bind(sandbox_id.as_uuid())
                .fetch_one(&mut *tx)
                .await
                .expect("lock execution row after metadata persistence");
                lock_acquired.notify_one();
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
            wait_until_ready: false,
            command_ready_wait: None,
            volume_encryption: false,
            node_pool: None,
            client_id: None,
        };
        let started = std::time::Instant::now();
        let outcome =
            tokio::time::timeout(Duration::from_secs(5), substrate.create_execution(request)).await;
        let elapsed = started.elapsed();

        if let Some((release_tx, handle)) = lock_task {
            let _ = release_tx.send(());
            let _ = handle.await;
        }

        let outcome = outcome.expect("failed-create cleanup must finish before watchdog deadline");
        assert!(
            elapsed < Duration::from_secs(2),
            "failed-create cleanup must stay bounded by its cleanup budgets (elapsed={elapsed:?})"
        );
        let err = outcome.err().expect("failed create must return Err");
        let row_still_active = substrate
            .store
            .active_execution_status(sandbox_id)
            .await?
            .is_some();
        match case {
            CleanupCase::HungDeleteBounded => {
                assert!(
                    matches!(err, SubstrateError::Failed { .. }),
                    "hung cleanup DELETE must demote Timeout to non-retryable Failed, got {err:?}"
                );
                assert_eq!(delete_attempts.load(Ordering::SeqCst), 1);
                assert!(!row_still_active);
            }
            CleanupCase::ThrottledDeleteRetried => {
                assert!(
                    matches!(err, SubstrateError::Timeout { .. }),
                    "throttled cleanup DELETE that succeeds on retry must return Timeout, got {err:?}"
                );
                assert_eq!(delete_attempts.load(Ordering::SeqCst), 2);
                assert!(!row_still_active);
            }
            CleanupCase::HungStoreWriteBounded => {
                assert!(
                    matches!(err, SubstrateError::Timeout { .. }),
                    "hung post-cleanup store write must return bounded Timeout, got {err:?}"
                );
                assert_eq!(
                    delete_attempts.load(Ordering::SeqCst),
                    0,
                    "timed-out store retirement must bail before issuing pod DELETE"
                );
                assert!(
                    row_still_active,
                    "timed-out store retirement must leave execution row active for reconciliation"
                );
            }
        }
    }
    Ok(())
}
