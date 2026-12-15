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

#[test]
fn scheduling_gated_unbound_pod_is_not_rejected_as_unschedulable() {
    let mut gated_pod = sandbox_pod(
        "pod-gated",
        "uid-gated",
        "Pending",
        None,
        None,
        Some("0/3 nodes are available"),
    );
    gated_pod.spec.get_or_insert_default().scheduling_gates =
        Some(vec![k8s_openapi::api::core::v1::PodSchedulingGate {
            name: "kueue.x-k8s.io/topology".to_string(),
        }]);
    let gated = SandboxPodView::from(gated_pod);
    assert!(gated.has_scheduling_gates());
    assert_eq!(unbound_unschedulable_message(&gated), None);
    assert!(
        !pod_status_is_settled(&gated),
        "a scheduling-gated Pending pod must stay unsettled while waiting for Kueue admission"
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
    let live_for_api = live_running.clone();
    let expected_path = pod_path(&pod_name);
    let (client, log) = scripted_kube_client(move |req| {
        if req.method == Method::GET && req.path == expected_path {
            pod_reply(&live_for_api)
        } else {
            kube_status(StatusCode::NOT_FOUND, "NotFound")
        }
    });

    let (mut substrate, _feed) =
        substrate_with_pod_cache_feed(db.pool.clone(), client, 9090, vec![lagging_pending], true);
    substrate.budgets.reflector_wait = Duration::from_millis(10);

    // Ordinary `resolve_pod_instance` trusts the healthy reflector's Pending
    // entry without hitting the apiserver.
    assert!(substrate.resolve_pod_instance(sandbox_id).await?.is_none());
    assert_eq!(pod_get_count(&log, &pod_name), 0);

    // Settled resolution (`confirmed_unfenced_runtime`, `wake` legacy binding)
    // falls back to a bounded GET so a lagging Pending cache entry cannot hide
    // an already-assigned pod IP.
    let resolved = substrate
        .resolve_pod_instance_settled(sandbox_id)
        .await?
        .expect("settled resolver observes live Running pod");
    assert_eq!(resolved.ip, PodIp::parse("10.244.0.99")?);
    assert_eq!(pod_get_count(&log, &pod_name), 1);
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
    Ok(())
}
type SeededExec = (
    pplx_space_db_test_fixtures::TestDb,
    SandboxId,
    (i64, String),
);
async fn seeded_exec(uid: &str, ip: Option<&str>) -> TestResult<(SeededExec, K8sStore)> {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sbx = SandboxId::new();
    pplx_space_sandbox_test_fixtures::insert_unplaced_k8s_sandbox(&db.pool, sbx, "started").await?;
    let attr = pplx_space_substrate::ActivationClientAttribution::Disabled;
    let store = K8sStore::new(db.pool.clone(), TEST_SANDBOX_NAMESPACE.to_string(), attr);
    let ex = store.ensure_active_execution_row(sbx).await?;
    store
        .persist_pod_metadata(sbx, ex.generation, Some(uid), ip, None)
        .await?;
    Ok(((db, sbx, (ex.generation, ex.pod_name)), store))
}
#[tokio::test]
async fn teardown_settled_keeps_only_tracked_deleting_pod_while_ip_resolution_drops_it()
-> TestResult {
    use pplx_space_sandbox_test_fixtures::matrix::stored_lifecycle as set_lc;
    let ((db, sbx, (_, pod_name)), store) = seeded_exec("tracked-uid", Some("10.244.0.77")).await?;
    let live_pod = |u, ip| sandbox_pod(&pod_name, u, "Running", Some(ip), Some("worker-t"), None);
    let mut deleting = live_pod("tracked-uid", "10.244.0.77");
    let now_ts = k8s_openapi::jiff::Timestamp::now();
    deleting.metadata.deletion_timestamp =
        Some(k8s_openapi::apimachinery::pkg::apis::meta::v1::Time(now_ts));
    let mut foreign_deleting = deleting.clone();
    foreign_deleting.metadata.uid = Some("other-uid".to_string());
    let api_pod = Arc::new(std::sync::Mutex::new(foreign_deleting.clone()));
    let api_c = Arc::clone(&api_pod);
    let (client, _) = scripted_kube_client(move |_| pod_reply(&api_c.lock().unwrap()));
    let (mut sub, mut feed) =
        substrate_with_pod_cache_feed(db.pool.clone(), client, 9090, vec![deleting.clone()], true);
    sub.budgets.reflector_wait = Duration::from_millis(5);
    let settled_ip = || sub.resolve_pod_ip_settled(sbx);
    let inst_ip = || async {
        Ok::<_, SubstrateError>(sub.resolve_pod_instance_settled(sbx).await?.map(|p| p.ip))
    };
    let ip77 = Some(PodIp::parse("10.244.0.77")?);
    assert_eq!((inst_ip().await?, settled_ip().await?), (ip77, None));
    let r0 = store.active_execution_status(sbx).await?.unwrap();
    assert!(!r0.pod_node_placed && r0.k8s_node_name.is_none());
    feed.apply(foreign_deleting);
    assert!(inst_ip().await?.is_none());
    set_lc(&db.pool, sbx, "deleting").await?;
    let set_live = |f: &mut crate::test_substrate::PodCacheFeed, p: Pod| {
        *api_pod.lock().unwrap() = p.clone();
        f.apply(p);
    };
    set_live(&mut feed, live_pod("tracked-uid", "10.244.0.77"));
    assert_eq!(settled_ip().await?, ip77);
    set_live(&mut feed, live_pod("replacement-live-uid", "10.244.0.88"));
    let rep = sub.resolve_pod_instance_settled(sbx).await?.unwrap();
    let ip88 = PodIp::parse("10.244.0.88")?;
    assert_eq!((rep.ip, rep.node_name.as_deref()), (ip88, Some("worker-t")));
    let r1 = store.active_execution_status(sbx).await?.unwrap();
    assert!(!r1.pod_node_placed && r1.k8s_node_name.is_none());
    use pplx_space_sql_locator::sql;
    let cq = sql!("UPDATE sandbox_k8s_executions SET pod_uid = NULL WHERE sandbox_id = $1");
    sqlx::query(cq).bind(sbx).execute(&db.pool).await?;
    set_live(&mut feed, deleting);
    assert_eq!(inst_ip().await?, ip77);
    let ((db2, sbx2, (g2, pn2)), st2) = seeded_exec("tracked-uid", Some("10.244.0.77")).await?;
    let st2_c = st2.clone();
    let pn2_c = pn2.clone();
    let (client2, _) = scripted_kube_client_async(move |_| {
        let (sc, pn) = (st2_c.clone(), pn2_c.clone());
        async move {
            sc.persist_pod_metadata(sbx2, g2, Some("tracked-uid"), Some("10.244.0.99"), None)
                .await
                .unwrap();
            let pod = sandbox_pod(
                &pn,
                "tracked-uid",
                "Running",
                Some("10.244.0.77"),
                None,
                None,
            );
            pod_reply(&pod)
        }
    });
    let (mut sub2, _) =
        substrate_with_pod_cache_feed(db2.pool.clone(), client2, 9090, vec![], true);
    sub2.budgets.reflector_wait = Duration::from_millis(5);
    let race = sub2.resolve_pod_instance_settled(sbx2).await;
    assert!(matches!(race, Err(SubstrateError::LockContention { .. })));
    Ok(())
}

#[tokio::test]
async fn settled_ip_resolution_refuses_pod_when_fenced_metadata_race_loses() -> TestResult {
    use crate::store::PlacementRetryDisposition as Disp;
    use crate::store::PodTrackingCleanupCause::ExplicitTeardown;
    use pplx_space_sandbox_test_fixtures::matrix::stored_lifecycle as set_lc;
    use pplx_space_sql_locator::sql;
    let ((db, sbx, (g, pod_name)), store) = seeded_exec("uid-old", Some("10.244.0.10")).await?;
    let unplaced = |n: &str, u, ip| sandbox_pod(n, u, "Running", Some(ip), None, None);
    let store_c = store.clone();
    let (client, _) = scripted_kube_client_async(move |_| {
        let (sc, pn) = (store_c.clone(), pod_name.clone());
        async move {
            let f = sc.forget_pod_tracking_if_generation(sbx, g, ExplicitTeardown);
            let _ = f.await;
            pod_reply(&unplaced(&pn, "uid-new", "10.244.0.88"))
        }
    });
    let (mut sub, _) = substrate_with_pod_cache_feed(db.pool.clone(), client, 9090, vec![], true);
    sub.budgets.reflector_wait = Duration::from_millis(5);
    let ip0 = sub.resolve_pod_ip_settled(sbx).await?;
    let gone = store.active_execution_status(sbx).await?.is_none();
    assert_eq!((ip0, gone), (None, true));
    let ((db2, sbx2, (g2, name2)), st2) = seeded_exec("uid-same", None).await?;
    let fp = sandbox_pod(&name2, "uid-f", "Pending", None, None, Some("nf"));
    let mut up = sandbox_pod(&name2, "uid-same", "Pending", None, None, None);
    let upg_k = SandboxPodKey::RuntimeUpgradeOperationId.as_str().to_owned();
    let ann = up.metadata.annotations.get_or_insert_default();
    ann.insert(upg_k, "op-1".into());
    let p99 = unplaced(&name2, "uid-same", "10.244.0.99");
    let ph = Arc::new(AtomicUsize::new(0));
    let c_a = (db2.pool.clone(), pod_path(&name2), st2);
    let mut bp = p99.clone();
    bp.spec.get_or_insert_with(Default::default).node_name = Some("worker-miss".into());
    let bv = SandboxPodView::from(bp.clone());
    let c_b = (Arc::clone(&ph), fp, up, (p99, bp));
    let (client2, _) = scripted_kube_client_async(move |req| {
        let ((p2, path2, sc), (ph, fp, up, (mut p99, bp))) = (c_a.clone(), c_b.clone());
        async move {
            let cur_ph = ph.load(Ordering::SeqCst);
            if req.path != path2 {
                if cur_ph == 7 {
                    let nj = serde_json::json!({"apiVersion":"v1","kind":"Node","metadata":{"name":"worker-miss","uid":"u"}});
                    return KubeReply::Json(StatusCode::OK, nj);
                }
                return kube_status(StatusCode::SERVICE_UNAVAILABLE, "ServiceUnavailable");
            }
            if cur_ph == 0 {
                return pod_reply(&fp);
            }
            if cur_ph < 3 {
                let ip = ["10.244.0.55", "10.244.0.56"][cur_ph - 1];
                let mf = sc.persist_pod_metadata(sbx2, g2, Some("uid-same"), Some(ip), None);
                mf.await.unwrap();
                set_lc(&p2, sbx2, "stopped").await.unwrap();
                return pod_reply(&up);
            }
            if cur_ph == 5 {
                ph.store(6, Ordering::SeqCst);
                let cq = sql!(
                    "UPDATE sandbox_k8s_executions SET state = 'creating', pod_uid = NULL, pod_ip = NULL, updated_at = updated_at + INTERVAL '1 ms' WHERE sandbox_id = $1"
                );
                sqlx::query(cq).bind(sbx2).execute(&p2).await.unwrap();
                return pod_reply(&p99);
            }
            if cur_ph == 6 {
                return kube_status(StatusCode::NOT_FOUND, "NotFound");
            }
            if cur_ph == 4 {
                p99 = bp;
            }
            let q = sql!(
                "UPDATE sandbox_k8s_executions SET updated_at = updated_at + INTERVAL '1 ms' WHERE sandbox_id = $1"
            );
            sqlx::query(q).bind(sbx2).execute(&p2).await.unwrap();
            pod_reply(&p99)
        }
    });
    let p2c = db2.pool.clone();
    let (mut sub2, _) = substrate_with_pod_cache_feed(p2c, client2, 9090, vec![], true);
    sub2.budgets.reflector_wait = Duration::from_millis(5);
    assert_eq!(sub2.resolve_pod_ip_settled(sbx2).await?, None);
    let rq = sql!(
        "UPDATE sandbox_k8s_executions SET pod_uid = NULL, pod_ip = NULL WHERE sandbox_id = $1"
    );
    for (p, exp_ip) in [(1, "10.244.0.55"), (2, "10.244.0.56")] {
        sqlx::query(rq).bind(sbx2).execute(&db2.pool).await?;
        set_lc(&db2.pool, sbx2, "started").await?;
        ph.store(p, Ordering::SeqCst);
        let a = sub2.resolve_pod_instance_settled(sbx2);
        let b = sub2.resolve_pod_instance(sbx2);
        let inst = (if p == 1 { a.await? } else { b.await? }).unwrap();
        let exp = (PodIp::parse(exp_ip)?, true);
        assert_eq!((inst.ip, inst.unsettled_stopped_upgrade), exp);
    }
    ph.store(3, Ordering::SeqCst);
    set_lc(&db2.pool, sbx2, "started").await?;
    let ip99 = Some(PodIp::parse("10.244.0.99")?);
    assert_eq!(sub2.resolve_pod_ip_settled(sbx2).await?, ip99);
    ph.store(4, Ordering::SeqCst);
    let e0 = sub2.resolve_pod_ip_settled(sbx2).await;
    assert!(matches!(e0, Err(SubstrateError::Timeout { .. })));
    let rem = |d| sub2.remember_pod_node_placement(sbx2, &bv, d);
    let e1 = rem(Disp::RetryConverges).await;
    assert!(matches!(e1, Err(SubstrateError::Timeout { .. })));
    let e2 = rem(Disp::RetryDuplicatesExecution).await;
    assert!(matches!(e2, Err(SubstrateError::Failed { .. })));
    ph.store(7, Ordering::SeqCst);
    assert!(matches!(
        rem(Disp::RetryConverges).await,
        Err(SubstrateError::Unavailable { .. })
    ));
    assert!(matches!(
        rem(Disp::RetryDuplicatesExecution).await,
        Err(SubstrateError::Failed { .. })
    ));
    let ci = sql!("UPDATE sandbox_k8s_executions SET pod_ip = NULL WHERE sandbox_id = $1");
    sqlx::query(ci).bind(sbx2).execute(&db2.pool).await?;
    ph.store(5, Ordering::SeqCst);
    assert_eq!(sub2.resolve_pod_ip_settled(sbx2).await?, None);
    assert!(
        sub2.store
            .active_execution_status(sbx2)
            .await?
            .unwrap()
            .pod_uid
            .is_none()
    );
    let ((db3, sbx3, (g3, name3)), st3) = seeded_exec("uid-conf", Some("10.244.0.10")).await?;
    let (step3, path3) = (Arc::new(AtomicUsize::new(0)), pod_path(&name3));
    let (st3c, s3c, n3c, p3c) = (st3.clone(), Arc::clone(&step3), name3.clone(), path3);
    let (client3, _) = scripted_kube_client_async(move |req| {
        let (sc, stp, nm, pt) = (st3c.clone(), Arc::clone(&s3c), n3c.clone(), p3c.clone());
        async move {
            if req.path != pt {
                return kube_status(StatusCode::NOT_FOUND, "NotFound");
            }
            match stp.fetch_add(1, Ordering::SeqCst) {
                0 | 2 => {
                    let f = sc.persist_pod_metadata(
                        sbx3,
                        g3,
                        Some("uid-conf"),
                        Some("10.244.0.20"),
                        None,
                    );
                    f.await.unwrap();
                    pod_reply(&unplaced(&nm, "uid-conf", "10.244.0.11"))
                }
                1 => {
                    tokio::time::sleep(Duration::from_millis(250)).await;
                    pod_reply(&unplaced(&nm, "uid-conf", "10.244.0.20"))
                }
                3 => kube_status(StatusCode::NOT_FOUND, "NotFound"),
                4 | 6 => {
                    let f = sc.persist_pod_metadata(
                        sbx3,
                        g3,
                        Some("uid-conf"),
                        Some("10.244.0.30"),
                        None,
                    );
                    f.await.unwrap();
                    pod_reply(&unplaced(&nm, "uid-conf", "10.244.0.20"))
                }
                5 => pod_reply(&unplaced(&nm, "uid-conf", "10.244.0.20")),
                _ => pod_reply(&unplaced(&nm, "uid-conf", "10.244.0.30")),
            }
        }
    });
    let (mut sub3, _) =
        substrate_with_pod_cache_feed(db3.pool.clone(), client3, 9090, vec![], true);
    sub3.budgets.reflector_wait = Duration::from_millis(5);
    set_lc(&db3.pool, sbx3, "stopping").await?;
    let tgt3 = PodProxyWaitTarget {
        pod_name: &name3,
        pod_uid: Some("uid-conf"),
        generation: g3,
    };
    let (obs_tx3, _) = tokio::sync::watch::channel(None);
    let pmt_dl = Instant::now() + Duration::from_secs(1);
    let pmt3 = sub3
        .readiness_fallback_gate
        .acquire_until(pmt_dl)
        .await
        .unwrap();
    for (ms, exp_to) in [(120, true), (1000, false)] {
        if !exp_to {
            st3.persist_pod_metadata(sbx3, g3, Some("uid-conf"), Some("10.244.0.10"), None)
                .await?;
        }
        let (mut fs3, mut ud3, dl) = (None, false, Instant::now() + Duration::from_millis(ms));
        let args = ReadinessFallbackLookup {
            deadline: dl,
            bypass_settled_cache: true,
            for_terminal_or_absent: true,
            skipped_cached: None,
            refused_kueue_rvs: None,
        };
        let (fb, _) = sub3
            .fallback_resolve_pod_ip_for_readiness(
                sbx3,
                &tgt3,
                args,
                &pmt3,
                &obs_tx3,
                (&mut fs3, &mut ud3),
            )
            .await
            .unwrap();
        assert_eq!(matches!(fb, ReadinessFallback::TimedOut { .. }), exp_to);
        assert_eq!(matches!(fb, ReadinessFallback::TerminalOrAbsent), !exp_to);
    }
    assert_eq!(step3.load(Ordering::SeqCst), 4);
    set_lc(&db3.pool, sbx3, "started").await?;
    assert_eq!(sub3.resolve_pod_ip_settled(sbx3).await?, None);
    st3.persist_pod_metadata(sbx3, g3, Some("uid-conf"), Some("10.244.0.20"), None)
        .await?;
    let got_ip = sub3.resolve_pod_ip_settled(sbx3).await?;
    assert_eq!(got_ip, Some(PodIp::parse("10.244.0.30")?));
    Ok(())
}
