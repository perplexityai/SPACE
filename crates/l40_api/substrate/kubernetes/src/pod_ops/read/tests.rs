use std::sync::atomic::{AtomicUsize, Ordering};

use axum::http::{Method, StatusCode};
use rstest::rstest;
use sqlx::PgPool;
use tokio::sync::Notify;

use super::*;
use crate::support::{delete_can_skip_runtime_cleanup, is_nodemgr_unreachable};
use crate::test_fixtures::{
    KubeLog, KubeReply, kube_status, pod_reply, scripted_kube_client, scripted_kube_client_async,
};
use crate::test_substrate::{TEST_SANDBOX_NAMESPACE, substrate_with_pod_cache_feed};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

fn lazy_pool() -> PgPool {
    PgPool::connect_lazy("postgres://localhost/unused").expect("lazy pool parses URL")
}

fn pod_path(pod_name: &str) -> String {
    format!("/api/v1/namespaces/{TEST_SANDBOX_NAMESPACE}/pods/{pod_name}")
}

fn pod_get_count(log: &KubeLog, pod_name: &str) -> usize {
    let want = pod_path(pod_name);
    log.lock()
        .unwrap()
        .iter()
        .filter(|req| req.method == Method::GET && req.path == want)
        .count()
}

fn sandbox_pod(
    pod_name: &str,
    uid: &str,
    phase: &str,
    pod_ip: Option<&str>,
    node_name: Option<&str>,
    unschedulable: Option<&str>,
) -> Pod {
    let conditions = unschedulable.map(|message| {
        vec![serde_json::json!({
            "type": "PodScheduled",
            "status": "False",
            "reason": "Unschedulable",
            "message": message,
        })]
    });
    serde_json::from_value(serde_json::json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {
            "name": pod_name,
            "namespace": TEST_SANDBOX_NAMESPACE,
            "uid": uid,
        },
        "spec": {
            "nodeName": node_name,
        },
        "status": {
            "phase": phase,
            "podIP": pod_ip,
            "conditions": conditions,
        }
    }))
    .expect("valid pod fixture")
}

#[tokio::test]
async fn healthy_watch_trusts_pending_pod_while_settled_only_awaits_or_falls_back() {
    let pending = sandbox_pod("pod-a", "uid-a", "Pending", None, None, None);
    let deleted_pending = sandbox_pod("pod-del", "uid-del", "Pending", None, None, None);
    let running = sandbox_pod("pod-a", "uid-a", "Running", Some("10.244.0.12"), None, None);
    let running_for_api = running.clone();
    let (client, log) = scripted_kube_client(move |req| {
        if req.method == Method::GET && req.path == pod_path("pod-a") {
            pod_reply(&running_for_api)
        } else {
            kube_status(StatusCode::NOT_FOUND, "NotFound")
        }
    });
    let (mut substrate, mut feed) = substrate_with_pod_cache_feed(
        lazy_pool(),
        client,
        9090,
        vec![pending, deleted_pending],
        true,
    );
    substrate.budgets.reflector_wait = Duration::from_millis(25);

    // `SettledOrHealthyWatch` trusts the cached Pending pod in zero GETs.
    let observed = substrate
        .read_sandbox_pod("pod-a")
        .await
        .expect("cached Pending read succeeds")
        .expect("cached Pending pod is present");
    assert_eq!(observed.pod_ip(), None);
    assert_eq!(pod_get_count(&log, "pod-a"), 0);

    // Restore-annotation reads (`read_sandbox_pod_settled_bounded`) never trust
    // a deleted cached Pending pod, and filter fallback GETs by `expected_uid`.
    assert!(
        substrate
            .read_sandbox_pod_settled_bounded("pod-del", Some("uid-del"), "restore pod")
            .await
            .expect("deleted cached Pending restore pod confirms 404")
            .is_none()
    );
    assert_eq!(pod_get_count(&log, "pod-del"), 1);
    assert!(
        substrate
            .read_sandbox_pod_settled_bounded("pod-a", Some("uid-stale"), "restore pod")
            .await
            .expect("mismatched UID restore read succeeds")
            .is_none()
    );

    // Without a settling event, `SettledOnly` falls back to one bounded GET.
    let settled_via_get = substrate
        .read_sandbox_pod_settled("pod-a")
        .await
        .expect("settled fallback GET succeeds")
        .expect("pod exists on apiserver");
    assert_eq!(settled_via_get.pod_ip(), Some("10.244.0.12"));
    assert_eq!(pod_get_count(&log, "pod-a"), 2);

    // When the reflector delivers the IP while `SettledOnly` is waiting on
    // `pod_events`, it resolves from cache with zero additional GETs.
    substrate.budgets.reflector_wait = Duration::from_secs(5);
    let subscribed = feed.subscribed();
    let subscribed_wait = subscribed.notified();
    tokio::pin!(subscribed_wait);
    subscribed_wait.as_mut().enable();

    let reader_substrate = substrate.clone();
    let reader =
        tokio::spawn(async move { reader_substrate.read_sandbox_pod_settled("pod-a").await });
    subscribed_wait.await;
    feed.apply(running);

    let settled_via_event = reader
        .await
        .expect("reader joins")
        .expect("event-settled read succeeds")
        .expect("settled pod returned");
    assert_eq!(settled_via_event.pod_ip(), Some("10.244.0.12"));
    assert_eq!(pod_get_count(&log, "pod-a"), 2);
}

#[tokio::test]
async fn degraded_or_relisting_watch_bypasses_pending_cache_and_aborts_in_flight_wait() {
    let pending = sandbox_pod("pod-b", "uid-b", "Pending", None, None, None);
    let running = sandbox_pod("pod-b", "uid-b", "Running", Some("10.244.0.21"), None, None);
    let running_for_api = running.clone();
    let (client, log) = scripted_kube_client(move |req| {
        if req.method == Method::GET && req.path == pod_path("pod-b") {
            pod_reply(&running_for_api)
        } else {
            kube_status(StatusCode::NOT_FOUND, "NotFound")
        }
    });
    let (mut substrate, mut feed) =
        substrate_with_pod_cache_feed(lazy_pool(), client, 9090, vec![pending.clone()], true);
    // Large reflector_wait proves degraded/relisting paths skip waiting rather
    // than burning `reflector_wait` before issuing their fallback GET.
    substrate.budgets.reflector_wait = Duration::from_secs(30);

    // An in-flight `SettledOnly` wait aborts immediately when the watch faults.
    let subscribed = feed.subscribed();
    let subscribed_wait = subscribed.notified();
    tokio::pin!(subscribed_wait);
    subscribed_wait.as_mut().enable();

    let waiter_substrate = substrate.clone();
    let waiter =
        tokio::spawn(async move { waiter_substrate.read_sandbox_pod_settled("pod-b").await });
    subscribed_wait.await;
    feed.mark_watch_error();

    let after_fault = tokio::time::timeout(Duration::from_secs(2), waiter)
        .await
        .expect("watch fault wakes await_cached immediately")
        .expect("waiter task succeeds")
        .expect("fallback GET succeeds")
        .expect("pod returned");
    assert_eq!(after_fault.pod_ip(), Some("10.244.0.21"));
    assert_eq!(pod_get_count(&log, "pod-b"), 1);

    // While faulted, `SettledOrHealthyWatch` also bypasses the cached Pending pod.
    let faulted_read = substrate
        .read_sandbox_pod("pod-b")
        .await
        .expect("faulted read falls back to GET")
        .expect("pod returned");
    assert_eq!(faulted_read.pod_ip(), Some("10.244.0.21"));
    assert_eq!(pod_get_count(&log, "pod-b"), 2);

    // A live Apply on the resumed watch restores health; Pending is trusted in 0 GETs.
    feed.apply(pending.clone());
    assert!(substrate.pod_reflector_watch_healthy());
    let recovered_read = substrate
        .read_sandbox_pod("pod-b")
        .await
        .expect("recovered cache read succeeds")
        .expect("Pending pod returned from cache");
    assert_eq!(recovered_read.pod_ip(), None);
    assert_eq!(pod_get_count(&log, "pod-b"), 2);

    // Mid-relist (`Init` .. before `InitDone`) disables cache trust until `InitDone`.
    feed.start_relist();
    feed.relist_apply(pending.clone());
    assert!(!substrate.pod_reflector_watch_healthy());
    let mid_relist = substrate
        .read_sandbox_pod("pod-b")
        .await
        .expect("mid-relist read falls back to GET")
        .expect("pod returned");
    assert_eq!(mid_relist.pod_ip(), Some("10.244.0.21"));
    assert_eq!(pod_get_count(&log, "pod-b"), 3);

    feed.finish_relist();
    assert!(substrate.pod_reflector_watch_healthy());
    let post_relist = substrate
        .read_sandbox_pod("pod-b")
        .await
        .expect("post-relist cache read succeeds")
        .expect("Pending pod trusted after InitDone");
    assert_eq!(post_relist.pod_ip(), None);
    assert_eq!(pod_get_count(&log, "pod-b"), 3);
}

#[test]
fn bound_pending_pod_with_stale_unschedulable_condition_is_not_unschedulable() {
    let unbound = SandboxPodView::from(sandbox_pod(
        "pod-unbound",
        "uid-1",
        "Pending",
        None,
        None,
        Some("0/3 nodes are available"),
    ));
    assert_eq!(
        unbound_unschedulable_message(&unbound),
        Some("0/3 nodes are available")
    );
    assert!(pod_status_is_settled(&unbound));

    let bound_stale = SandboxPodView::from(sandbox_pod(
        "pod-bound",
        "uid-2",
        "Pending",
        None,
        Some("worker-node-1"),
        Some("0/3 nodes are available"),
    ));
    assert_eq!(unbound_unschedulable_message(&bound_stale), None);
    assert!(
        !pod_status_is_settled(&bound_stale),
        "a bound Pending pod without an IP is still settling even if kube-scheduler's old condition lingers"
    );
}

#[tokio::test]
async fn fetch_sandbox_pod_bounded_coalesces_concurrent_gets_and_isolates_short_caller_deadlines() {
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let entered_for_api = Arc::clone(&entered);
    let release_for_api = Arc::clone(&release);
    let get_calls = Arc::new(AtomicUsize::new(0));
    let get_calls_for_api = Arc::clone(&get_calls);
    let pending_initial = sandbox_pod(
        "pod-coalesce",
        "uid-coalesce",
        "Pending",
        None,
        None,
        Some("0/3 nodes are available"),
    );
    let running_replacement = sandbox_pod(
        "pod-coalesce",
        "uid-replacement",
        "Running",
        Some("10.244.0.77"),
        None,
        None,
    );

    let (client, _log) = scripted_kube_client_async(move |req| {
        let entered = Arc::clone(&entered_for_api);
        let release = Arc::clone(&release_for_api);
        let get_calls = Arc::clone(&get_calls_for_api);
        let pending_initial = pending_initial.clone();
        let running_replacement = running_replacement.clone();
        async move {
            if req.method == Method::GET && req.path == pod_path("pod-coalesce") {
                let call = get_calls.fetch_add(1, Ordering::SeqCst);
                if call == 0 {
                    entered.notify_waiters();
                    release.notified().await;
                    pod_reply(&pending_initial)
                } else {
                    pod_reply(&running_replacement)
                }
            } else {
                kube_status(StatusCode::TOO_MANY_REQUESTS, "TooManyRequests")
            }
        }
    });

    let (mut substrate, _feed) =
        substrate_with_pod_cache_feed(lazy_pool(), client, 9090, Vec::new(), false);
    substrate.budgets.readiness_pod_get = Duration::from_secs(5);

    let entered_wait = entered.notified();
    tokio::pin!(entered_wait);
    entered_wait.as_mut().enable();

    let s1 = substrate.clone();
    let caller_a = tokio::spawn(async move {
        s1.fetch_sandbox_pod_bounded(
            "pod-coalesce",
            None,
            CacheTrustPolicy::SettledOrHealthyWatch,
            "caller a",
        )
        .await
    });
    entered_wait.await;

    let s2 = substrate.clone();
    let caller_b = tokio::spawn(async move {
        s2.get_pod_for_resolution(
            "pod-coalesce",
            None,
            ResolutionGetKind::CoalescedFallback {
                expected_uid: Some("uid-coalesce"),
                policy: CacheTrustPolicy::SettledOrHealthyWatch,
            },
            "caller b",
        )
        .await
    });

    let s3 = substrate.clone();
    let caller_c = tokio::spawn(async move {
        s3.get_pod_for_resolution(
            "pod-coalesce",
            None,
            ResolutionGetKind::CoalescedFallback {
                expected_uid: Some("uid-replacement"),
                policy: CacheTrustPolicy::SettledOrHealthyWatch,
            },
            "caller c",
        )
        .await
    });

    let s4 = substrate.clone();
    let caller_d = tokio::spawn(async move {
        s4.get_pod_for_resolution(
            "pod-coalesce",
            None,
            ResolutionGetKind::CoalescedFallback {
                expected_uid: Some("uid-coalesce"),
                policy: CacheTrustPolicy::SettledOnly,
            },
            "caller d",
        )
        .await
    });

    // Lifecycle confirmation GETs issue a fresh bounded GET rather than joining
    // an earlier pre-verification coalesced GET that is still in flight.
    let fresh = substrate
        .get_pod_for_resolution(
            "pod-coalesce",
            None,
            ResolutionGetKind::FreshConfirmation,
            "verify terminal pod",
        )
        .await
        .expect("fresh confirmation succeeds");
    let PodGet::Observed(Some(fresh_pod)) = fresh else {
        panic!("expected fresh confirmation pod, got {fresh:?}");
    };
    assert_eq!(fresh_pod.uid(), Some("uid-replacement"));
    assert_eq!(fresh_pod.pod_ip(), Some("10.244.0.77"));

    // A coalesced caller with a shorter deadline detaches when its own budget
    // expires without cancelling the shared in-flight GET.
    let short = substrate
        .coalesced_pod_get("pod-coalesce", Instant::now() + Duration::from_millis(5))
        .await;
    assert!(matches!(
        short,
        Err(CoalescedPodGetError::CallerDeadlineElapsed)
    ));

    release.notify_waiters();

    let pod_a = caller_a
        .await
        .expect("caller a joins")
        .expect("caller a succeeds")
        .expect("pod found");
    let PodGet::Observed(Some(pod_b)) = caller_b
        .await
        .expect("caller b joins")
        .expect("caller b succeeds")
    else {
        panic!("expected coalesced fallback pod");
    };
    let PodGet::Observed(Some(pod_c)) = caller_c
        .await
        .expect("caller c joins")
        .expect("caller c succeeds")
    else {
        panic!("expected reconfirmed replacement pod");
    };
    let PodGet::Observed(Some(pod_d)) = caller_d
        .await
        .expect("caller d joins")
        .expect("caller d succeeds")
    else {
        panic!("expected settled-only reconfirmed pod");
    };
    assert_eq!(pod_a.pod_ip(), None);
    assert_eq!(pod_b.pod_ip(), None);
    assert_eq!(pod_c.uid(), Some("uid-replacement"));
    assert_eq!(pod_c.pod_ip(), Some("10.244.0.77"));
    assert_eq!(pod_d.pod_ip(), Some("10.244.0.77"));
    assert_eq!(
        get_calls.load(Ordering::SeqCst),
        4,
        "coalesced callers share call #1, FreshConfirmation issues call #2, and UID-mismatch + SettledOnly unsettled joins each reconfirm once"
    );
}

#[derive(Clone, Copy, Debug)]
enum FaultReply {
    Status(StatusCode, &'static str),
    Hang,
}

#[rstest]
#[case::too_many_requests(
    FaultReply::Status(StatusCode::TOO_MANY_REQUESTS, "TooManyRequests"),
    true
)]
#[case::request_timeout(
    FaultReply::Status(StatusCode::REQUEST_TIMEOUT, "RequestTimeout"),
    true
)]
#[case::service_unavailable(
    FaultReply::Status(StatusCode::SERVICE_UNAVAILABLE, "ServiceUnavailable"),
    true
)]
#[case::timed_out_hang(FaultReply::Hang, true)]
#[case::unprocessable_entity(
    FaultReply::Status(StatusCode::UNPROCESSABLE_ENTITY, "Invalid"),
    false
)]
#[tokio::test(start_paused = true)]
async fn fetch_sandbox_pod_bounded_maps_transient_and_timeout_to_kube_marked_unavailable(
    #[case] reply: FaultReply,
    #[case] expect_unavailable: bool,
) {
    let (client, _log) = scripted_kube_client(move |_req| match reply {
        FaultReply::Status(code, reason) => kube_status(code, reason),
        FaultReply::Hang => KubeReply::Hang,
    });
    let (mut substrate, _feed) =
        substrate_with_pod_cache_feed(lazy_pool(), client, 9090, Vec::new(), false);
    substrate.budgets.readiness_pod_get = Duration::from_secs(5);

    let err = substrate
        .fetch_sandbox_pod_bounded(
            "pod-fault",
            None,
            CacheTrustPolicy::SettledOrHealthyWatch,
            "failed to query K8s pod",
        )
        .await
        .expect_err("faulted pod GET fails");

    if expect_unavailable {
        assert!(
            matches!(&err, SubstrateError::KubeApiUnavailable { message } if message.contains("Kubernetes API")),
            "expected KubeApiUnavailable, got {err:?}"
        );
        assert!(
            !is_nodemgr_unreachable(&err),
            "apiserver brownout/timeout must not classify as node-mgr unreachable: {err:?}"
        );
        assert!(
            !delete_can_skip_runtime_cleanup(&err),
            "apiserver brownout/timeout must propagate rather than skipping runtime cleanup: {err:?}"
        );
        assert!(
            !crate::execution::wake_failure_should_revert_to_suspended(
                Some(&err),
                crate::pod_ops::WakeDispatchStatus::NotDispatched,
            ),
            "KubeApiUnavailable must keep restoring state rather than reverting to suspended: {err:?}"
        );
        assert!(
            crate::execution::wake_failure_should_release_restore_lease(
                Some(&err),
                crate::pod_ops::WakeDispatchStatus::NotDispatched,
            ),
            "pre-Wake KubeApiUnavailable must expire the owned restore lease: {err:?}"
        );
        assert!(
            !crate::execution::wake_failure_should_release_restore_lease(
                Some(&err),
                crate::pod_ops::WakeDispatchStatus::MayHaveLanded,
            ),
            "dispatched Wake must retain restore lease ownership on KubeApiUnavailable: {err:?}"
        );
    } else {
        assert!(
            matches!(err, SubstrateError::Failed { .. }),
            "non-transient 4xx must surface as Failed, got {err:?}"
        );
    }

    let fresh_err = substrate
        .get_pod_for_resolution(
            "pod-fault",
            None,
            ResolutionGetKind::FreshConfirmation,
            "failed to verify terminal Kubernetes sandbox pod",
        )
        .await
        .expect_err("faulted fresh confirmation GET fails");
    assert_eq!(
        matches!(&fresh_err, SubstrateError::KubeApiUnavailable { message } if message.contains("Kubernetes API")),
        expect_unavailable,
        "fresh confirmation GET error classification mismatch: {fresh_err:?}"
    );

    let readiness = substrate
        .get_pod_for_resolution(
            "pod-fault",
            Some(Instant::now() + Duration::from_secs(10)),
            ResolutionGetKind::CoalescedFallback {
                expected_uid: None,
                policy: CacheTrustPolicy::SettledOnly,
            },
            "failed to query K8s pod",
        )
        .await;
    match (reply, expect_unavailable) {
        (FaultReply::Hang, true) => {
            assert!(
                matches!(readiness, Ok(PodGet::TimedOut)),
                "readiness slice hang must yield TimedOut, got {readiness:?}"
            );
        }
        (FaultReply::Status(_, _), true) => {
            let readiness_err = readiness.expect_err("transient readiness status fails slice");
            assert!(
                pplx_space_substrate::create_wait_should_preserve_node_work(&readiness_err),
                "transient readiness GET failure must preserve Timeout semantics, got {readiness_err:?}"
            );
        }
        (_, false) => {
            assert!(
                matches!(readiness, Err(SubstrateError::Failed { .. })),
                "non-transient readiness 4xx must surface as Failed, got {readiness:?}"
            );
        }
    }

    // A bounded uncached read fails fast on the same budget.
    if matches!(reply, FaultReply::Hang) {
        let fallback = tokio::time::timeout(
            Duration::from_secs(60),
            substrate.read_sandbox_pod_uncached_bounded("pod-fault"),
        )
        .await
        .expect("the bounded uncached pod GET outlived its budget");
        let err = fallback.expect_err("a hung pod GET answers");
        assert!(err.to_string().contains("timed out"), "{err}");
    }
}

#[tokio::test]
async fn unfenced_teardown_settled_resolver_rechecks_lagging_pending_cache() -> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    pplx_space_sandbox_test_fixtures::insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "started")
        .await?;

    let temp_store = K8sStore::new(
        db.pool.clone(),
        TEST_SANDBOX_NAMESPACE.to_string(),
        pplx_space_substrate::ActivationClientAttribution::Enabled,
    );
    let exec_row = temp_store.ensure_active_execution_row(sandbox_id).await?;
    let pod_uid = Uuid::now_v7().to_string();
    temp_store
        .persist_pod_metadata(sandbox_id, exec_row.generation, Some(&pod_uid), None, None)
        .await?;

    let pod_name = exec_row.pod_name.clone();
    let lagging_pending = sandbox_pod(&pod_name, &pod_uid, "Pending", None, None, None);
    let live_running = sandbox_pod(
        &pod_name,
        &pod_uid,
        "Running",
        Some("10.244.0.99"),
        None,
        None,
    );
    let live_for_api = Arc::new(std::sync::Mutex::new(live_running.clone()));
    let api_pod = Arc::clone(&live_for_api);
    let expected_path = pod_path(&pod_name);
    let (client, log) = scripted_kube_client(move |req| {
        if req.method == Method::GET && req.path == expected_path {
            pod_reply(&api_pod.lock().expect("pod mutex"))
        } else {
            kube_status(StatusCode::NOT_FOUND, "NotFound")
        }
    });

    let (mut substrate, mut feed) =
        substrate_with_pod_cache_feed(db.pool.clone(), client, 9090, vec![lagging_pending], true);
    substrate.budgets.reflector_wait = Duration::from_millis(10);

    // Ordinary `resolve_pod_instance` trusts the healthy reflector's Pending
    // entry without hitting the apiserver.
    assert!(substrate.resolve_pod_instance(sandbox_id).await?.is_none());
    assert_eq!(pod_get_count(&log, &pod_name), 0);

    // Settled resolution (`confirmed_unfenced_runtime`) falls back to a bounded
    // GET so a lagging Pending cache entry cannot hide an already-assigned pod IP.
    let want_ip = PodIp::parse("10.244.0.99")?;
    let resolved = substrate
        .resolve_pod_instance_settled(sandbox_id)
        .await?
        .expect("settled resolver observes live Running pod");
    assert_eq!(resolved.ip, want_ip);
    assert_eq!(pod_get_count(&log, &pod_name), 1);

    // Once `deletionTimestamp` is set, ordinary and wake-settled lookups exclude
    // the terminating pod while teardown-settled lookup keeps its live IP only
    // when the UID still matches the tracked execution.
    let mut deleting = live_running;
    let ts_epoch =
        k8s_openapi::apimachinery::pkg::apis::meta::v1::Time(jiff::Timestamp::UNIX_EPOCH);
    deleting.metadata.deletion_timestamp = Some(ts_epoch);
    *live_for_api.lock().expect("pod mutex") = deleting.clone();
    feed.apply(deleting.clone());
    assert!(substrate.resolve_pod_instance(sandbox_id).await?.is_none());
    assert!(
        substrate
            .resolve_pod_ip_settled(sandbox_id)
            .await?
            .is_none()
    );
    let settled = substrate.resolve_pod_instance_settled(sandbox_id).await?;
    assert_eq!(settled.map(|p| p.ip), Some(want_ip));
    deleting.metadata.uid = Some("stale-other-uid".to_string());
    *live_for_api.lock().expect("pod mutex") = deleting.clone();
    feed.apply(deleting);
    assert!(
        substrate
            .resolve_pod_instance_settled(sandbox_id)
            .await?
            .is_none()
    );
    let uq = pplx_space_sql_locator::sql!(
        "UPDATE sandbox_k8s_executions SET pod_uid = NULL, state = 'created' WHERE sandbox_id = $1"
    );
    sqlx::query(uq)
        .bind(sandbox_id.as_uuid())
        .execute(&db.pool)
        .await?;
    assert!(
        substrate
            .resolve_pod_instance_settled(sandbox_id)
            .await?
            .is_none()
    );
    Ok(())
}

#[tokio::test]
async fn missing_pod_cleanup_refusal_surfaces_retryable_contention_instead_of_absent() -> TestResult
{
    const CONCURRENT_UID: &str = "concurrent-uid-b";
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    pplx_space_sandbox_test_fixtures::insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "started")
        .await?;
    let store = K8sStore::new(
        db.pool.clone(),
        TEST_SANDBOX_NAMESPACE.to_string(),
        pplx_space_substrate::ActivationClientAttribution::Enabled,
    );
    let exec = store.ensure_active_execution_row(sandbox_id).await?;
    store
        .persist_pod_metadata(sandbox_id, exec.generation, None, Some("10.244.0.10"), None)
        .await?;

    let (store_for_api, gets, generation) = (
        store.clone(),
        Arc::new(AtomicUsize::new(0)),
        exec.generation,
    );
    let (client, _log) = scripted_kube_client_async(move |req| {
        let (store_for_api, gets) = (store_for_api.clone(), Arc::clone(&gets));
        async move {
            if req.method == Method::GET && gets.fetch_add(1, Ordering::SeqCst) == 1 {
                store_for_api
                    .persist_pod_metadata(
                        sandbox_id,
                        generation,
                        Some(CONCURRENT_UID),
                        Some("10.244.0.99"),
                        None,
                    )
                    .await
                    .expect("concurrent pod UID write succeeds before cleanup commits");
            }
            kube_status(StatusCode::NOT_FOUND, "NotFound")
        }
    });

    let (mut substrate, _feed) =
        substrate_with_pod_cache_feed(db.pool.clone(), client, 9090, Vec::new(), true);
    substrate.budgets.reflector_wait = Duration::from_millis(10);

    let err = substrate
        .resolve_pod_instance_settled(sandbox_id)
        .await
        .expect_err("refused missing-pod cleanup must not report absence");
    assert!(
        matches!(err, SubstrateError::LockContention { .. }),
        "got {err:?}"
    );
    assert!(!delete_can_skip_runtime_cleanup(&err));
    let active = store.active_execution_status(sandbox_id).await?.unwrap();
    assert_eq!(
        active.pod_uid.as_ref().map(PodUid::as_str),
        Some(CONCURRENT_UID)
    );
    macro_rules! step { [$($t:tt)*] => { $($t)* }; }
    step![use crate::test_fixtures as kt; let (nj, pn) = (r#"{"apiVersion":"v1","kind":"Node","metadata":{"name":"n1","uid":"n1-uid"},"status":{"addresses":[{"type":"InternalIP","address":"10.0.0.1"}]}}"#, exec.pod_name.as_str()); for ip in ["10.244.0.99", "10.244.0.10"] { store.persist_pod_metadata(sandbox_id, generation, Some("u-a"), Some("10.244.0.10"), None).await?; let (ap, st2) = (sandbox_pod(pn, "u-a", "Running", Some(ip), Some("n1"), None), store.clone()); let (c2, _) = scripted_kube_client_async(move |req| { let (st2, ap) = (st2.clone(), ap.clone()); async move { if req.method == Method::GET { st2.persist_pod_metadata(sandbox_id, generation, Some("u-b"), Some("10.244.0.55"), None).await.unwrap(); pod_reply(&ap) } else { kube_status(StatusCode::NOT_FOUND, "NotFound") } } }); let (mut sub, (obs_tx, obs_rx), tgt) = (kt::substrate_with_inventory_caches_and_pool(vec![], vec![serde_json::from_str(nj)?], db.pool.clone()), tokio::sync::watch::channel(Some(SandboxPodView::from(sandbox_pod("s", "s", "Running", None, Some("n1"), None)))), PodProxyWaitTarget { generation, pod_name: pn, pod_uid: None }); sub.k8s.client = c2; let prm = sub.readiness_fallback_gate.acquire_until(Instant::now() + Duration::from_secs(2)).await.unwrap(); assert!(sub.resolve_pod_instance_inner(sandbox_id, ReadinessLookupMode::ImmediateGetFallback { deadline: Instant::now() + Duration::from_secs(2), bypass_settled_cache: false, for_terminal_or_absent: false, skipped_cached: None, permit: &prm, target: &tgt, observed: &obs_tx }, None, CacheTrustPolicy::SettledOnly).await?.is_none() && obs_rx.borrow().is_none()); } pplx_space_sandbox_store::k8s_executions::materialize::record_pod_metadata_on_node(&db.pool, sandbox_id, generation, Some("u-b"), None, Some("u-b"), Some("10.244.0.55"), Some("n1")).await?; let (g_enter, g_rel, g_cnt, p_old, p_new) = (Arc::new(tokio::sync::Notify::new()), Arc::new(tokio::sync::Notify::new()), Arc::new(AtomicUsize::new(0)), sandbox_pod(pn, "u-b", "Running", Some("10.244.0.55"), Some("n1"), None), sandbox_pod(pn, "u-b", "Running", Some("10.244.0.88"), Some("n1"), None)); let (ge2, gr2, gc2) = (Arc::clone(&g_enter), Arc::clone(&g_rel), Arc::clone(&g_cnt)); let (cc, _) = scripted_kube_client_async(move |req| { let (ge, gr, gc, po, pn2) = (Arc::clone(&ge2), Arc::clone(&gr2), Arc::clone(&gc2), p_old.clone(), p_new.clone()); async move { if req.method == Method::GET { if gc.fetch_add(1, Ordering::SeqCst) == 0 { ge.notify_one(); gr.notified().await; pod_reply(&po) } else { pod_reply(&pn2) } } else { kube_status(StatusCode::NOT_FOUND, "NotFound") } } }); let mut csub = kt::substrate_with_inventory_caches_and_pool(vec![], vec![serde_json::from_str(nj)?], db.pool.clone()); csub.k8s.client = cc; csub.budgets.reflector_wait = Duration::ZERO; let csub = Arc::new(csub); let ge_w = g_enter.notified(); tokio::pin!(ge_w); let s1 = Arc::clone(&csub); let mut f1 = tokio::spawn(async move { s1.resolve_pod_ip(sandbox_id).await }); tokio::select! { _ = &mut ge_w => {} r = &mut f1 => return Err(format!("f1 exited before GET: {:?}", r??).into()), _ = tokio::time::sleep(Duration::from_secs(5)) => return Err("timed out waiting for f1 GET".into()) }; store.persist_pod_metadata(sandbox_id, generation, Some("u-b"), Some("10.244.0.88"), None).await?; let (s2, p_key, j_dl) = (Arc::clone(&csub), pn.to_owned(), Instant::now() + Duration::from_secs(5)); let f2 = tokio::spawn(async move { s2.resolve_pod_ip(sandbox_id).await }); while csub.pod_get_coalescer.live_joiners(&p_key) == 0 { assert!(Instant::now() < j_dl && !f2.is_finished()); tokio::task::yield_now().await; } g_rel.notify_waiters(); let (r1, r2) = (f1.await??, f2.await??); assert!(r1.expect("pre-refresh owner").to_string() == "10.244.0.55" && r2.expect("fresh reconfirm").to_string() == "10.244.0.88" && g_cnt.load(Ordering::SeqCst) == 2 && store.active_execution_status(sandbox_id).await?.unwrap().pod_ip.as_deref() == Some("10.244.0.88")); let (lp, mut ltx, ap) = (sqlx::postgres::PgPoolOptions::new().max_connections(2).after_connect(|c, _| Box::pin(async move { sqlx::query(pplx_space_sql_locator::sql!("SET lock_timeout = '40ms'")).execute(c).await?; Ok(()) })).connect(&db.database_url).await?, db.pool.begin().await?, sandbox_pod(pn, "u-b", "Running", Some("10.244.0.66"), Some("n1"), None)); let (_, (c3, _), (obs_tx, obs_rx), tgt) = (pplx_space_sandbox_store::k8s_executions::runtime_attribution::lock_tracked_pod(&mut *ltx, sandbox_id, generation).await?, scripted_kube_client(move |req| if req.method == Method::GET { pod_reply(&ap) } else { kube_status(StatusCode::NOT_FOUND, "NotFound") }), tokio::sync::watch::channel(Some(SandboxPodView::from(sandbox_pod("s", "s", "Running", None, Some("n1"), None)))), PodProxyWaitTarget { generation, pod_name: pn, pod_uid: None }); let mut sub = kt::substrate_with_inventory_caches_and_pool(vec![], vec![serde_json::from_str(nj)?], lp); sub.k8s.client = c3; let prm = sub.readiness_fallback_gate.acquire_until(Instant::now() + Duration::from_secs(2)).await.unwrap(); let m_err = sub.resolve_pod_instance_inner(sandbox_id, ReadinessLookupMode::ImmediateGetFallback { deadline: Instant::now() + Duration::from_secs(2), bypass_settled_cache: false, for_terminal_or_absent: false, skipped_cached: None, permit: &prm, target: &tgt, observed: &obs_tx }, None, CacheTrustPolicy::SettledOnly).await.expect_err("metadata persist failure must propagate"); assert!(matches!(m_err, SubstrateError::Failed { .. }) && obs_rx.borrow().is_none(), "got {m_err:?}"); drop(ltx);];
    Ok(())
}
