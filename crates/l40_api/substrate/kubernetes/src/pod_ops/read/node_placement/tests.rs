use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use axum::http::{Method, StatusCode};
use rstest::rstest;
use sqlx::PgPool;
use tokio::sync::Notify;

use super::*;
use crate::test_fixtures::{
    KubeReply, kube_status, scripted_kube_client, scripted_kube_client_async,
};
use crate::test_substrate::{TEST_SANDBOX_NAMESPACE, seeded_substrate};

fn lazy_pool() -> PgPool {
    PgPool::connect_lazy("postgres://localhost/unused").expect("lazy pool parses URL")
}

fn node_fixture(name: &str, uid: Option<&str>, internal_ip: Option<&str>) -> Node {
    let addresses =
        internal_ip.map(|ip| vec![serde_json::json!({"type": "InternalIP", "address": ip})]);
    serde_json::from_value(serde_json::json!({
        "apiVersion": "v1",
        "kind": "Node",
        "metadata": {
            "name": name,
            "uid": uid,
        },
        "status": {
            "addresses": addresses,
        }
    }))
    .expect("valid node fixture")
}

fn node_reply(node: &Node) -> KubeReply {
    KubeReply::Json(
        StatusCode::OK,
        serde_json::to_value(node).expect("node serializes"),
    )
}

fn scheduled_pod(name: &str, uid: &str, node_name: Option<&str>) -> SandboxPodView {
    let pod: Pod = serde_json::from_value(serde_json::json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {
            "name": name,
            "namespace": TEST_SANDBOX_NAMESPACE,
            "uid": uid,
        },
        "spec": {
            "nodeName": node_name,
        },
        "status": {
            "phase": "Running",
            "podIP": "10.244.0.10",
        }
    }))
    .expect("valid pod fixture");
    SandboxPodView::from(pod)
}

#[derive(Clone, Copy)]
enum WarmCacheCase {
    CompleteCacheHit,
    CachedMissingIp,
    CachedMissingUid,
}

#[rstest]
#[case::complete_hit(WarmCacheCase::CompleteCacheHit, 0, "10.240.0.10")]
#[case::missing_ip_falls_back(WarmCacheCase::CachedMissingIp, 1, "10.240.0.20")]
#[case::missing_uid_falls_back(WarmCacheCase::CachedMissingUid, 1, "10.240.0.20")]
#[tokio::test]
async fn warm_node_cache_serves_complete_snapshots_and_falls_back_on_incomplete(
    #[case] case: WarmCacheCase,
    #[case] expected_gets: usize,
    #[case] expected_ip: &str,
) {
    let node_name = "warm-worker";
    let cached = match case {
        WarmCacheCase::CompleteCacheHit => {
            node_fixture(node_name, Some("uid-warm"), Some("10.240.0.10"))
        }
        WarmCacheCase::CachedMissingIp => node_fixture(node_name, Some("uid-warm"), None),
        WarmCacheCase::CachedMissingUid => node_fixture(node_name, None, Some("10.240.0.10")),
    };
    let fresh = node_fixture(node_name, Some("uid-warm"), Some("10.240.0.20"));
    let gets = Arc::new(AtomicUsize::new(0));
    let gets_cl = Arc::clone(&gets);
    let (client, _) = scripted_kube_client(move |req| {
        if req.method == Method::GET && req.path == format!("/api/v1/nodes/{node_name}") {
            gets_cl.fetch_add(1, Ordering::SeqCst);
            return node_reply(&fresh);
        }
        kube_status(StatusCode::BAD_REQUEST, "BadRequest")
    });
    let sub = seeded_substrate(lazy_pool(), client, 9090, Vec::new(), vec![cached]);
    let view = scheduled_pod("pod-warm", "pod-uid-warm", Some(node_name));

    let resolved = sub
        .resolve_pod_node_bounded(&view, (true, PlacementRetryDisposition::RetryConverges))
        .await
        .expect("resolution succeeds")
        .expect("node details resolved");
    assert_eq!(resolved.3, expected_ip);
    assert_eq!(gets.load(Ordering::SeqCst), expected_gets);
}

#[derive(Clone, Copy)]
enum ColdBurstCase {
    HealthyColdNode,
    AddressLessConfirmedHealthy,
    MissingUidConfirmedHealthy,
    NotFoundConfirmedHealthy,
    NotFoundConfirmedNotFound,
}

#[rstest]
#[case::healthy(ColdBurstCase::HealthyColdNode, 1, true, true)]
#[case::addressless_confirmed(ColdBurstCase::AddressLessConfirmedHealthy, 2, false, true)]
#[case::missing_uid_confirmed(ColdBurstCase::MissingUidConfirmedHealthy, 2, false, true)]
#[case::not_found_confirmed(ColdBurstCase::NotFoundConfirmedHealthy, 2, false, true)]
#[case::not_found_persists(ColdBurstCase::NotFoundConfirmedNotFound, 2, false, false)]
#[tokio::test(flavor = "current_thread")]
async fn cold_node_lookups_coalesce_and_share_confirmation_gets(
    #[case] case: ColdBurstCase,
    #[case] expected_gets: usize,
    #[case] expect_leader_ok: bool,
    #[case] expect_followers_ok: bool,
) {
    let cold = "cold-scaled-worker";
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let gets = Arc::new(AtomicUsize::new(0));
    let (e_cl, r_cl, g_cl) = (
        Arc::clone(&entered),
        Arc::clone(&release),
        Arc::clone(&gets),
    );

    let (client, _) = scripted_kube_client_async(move |req| {
        let (entered, release, gets) = (Arc::clone(&e_cl), Arc::clone(&r_cl), Arc::clone(&g_cl));
        async move {
            if req.method != Method::GET || req.path != format!("/api/v1/nodes/{cold}") {
                return kube_status(StatusCode::BAD_REQUEST, "BadRequest");
            }
            if gets.fetch_add(1, Ordering::SeqCst) == 0 {
                let released = release.notified();
                tokio::pin!(released);
                released.as_mut().enable();
                entered.notify_waiters();
                released.await;
                return match case {
                    ColdBurstCase::HealthyColdNode => {
                        node_reply(&node_fixture(cold, Some("cold-uid"), Some("10.240.0.42")))
                    }
                    ColdBurstCase::AddressLessConfirmedHealthy => {
                        node_reply(&node_fixture(cold, Some("cold-uid"), None))
                    }
                    ColdBurstCase::MissingUidConfirmedHealthy => {
                        node_reply(&node_fixture(cold, None, Some("10.240.0.42")))
                    }
                    ColdBurstCase::NotFoundConfirmedHealthy
                    | ColdBurstCase::NotFoundConfirmedNotFound => {
                        kube_status(StatusCode::NOT_FOUND, "NotFound")
                    }
                };
            }
            match case {
                ColdBurstCase::NotFoundConfirmedNotFound => {
                    kube_status(StatusCode::NOT_FOUND, "NotFound")
                }
                _ => node_reply(&node_fixture(cold, Some("cold-uid"), Some("10.240.0.43"))),
            }
        }
    });

    let mut sub = seeded_substrate(lazy_pool(), client, 9090, Vec::new(), Vec::new());
    sub.budgets.readiness_pod_get = Duration::from_secs(2);
    let views: Vec<_> = (0..4)
        .map(|i| scheduled_pod(&format!("p-cold-{i}"), &format!("uid-{i}"), Some(cold)))
        .collect();

    let mut leader_entered = std::pin::pin!(entered.notified());
    leader_entered.as_mut().enable();
    let mut leader = std::pin::pin!(
        sub.resolve_pod_node_bounded(&views[0], (true, PlacementRetryDisposition::RetryConverges))
    );
    tokio::select! {
        biased;
        () = &mut leader_entered => {}
        res = &mut leader => panic!("leader completed before gate release: {res:?}"),
    }

    // Register three followers while the primary flight is in flight, then
    // drive two of them through confirmation before resuming `late_follower`
    // so the test proves late-waking primary joiners reuse the retained
    // confirmation result without issuing another GET.
    assert!(
        sub.task_tracker.is_empty(),
        "detached cold node GET must not occupy substrate.task_tracker"
    );
    let mut early_followers = std::pin::pin!(futures_util::future::join_all(
        views[1..3].iter().map(|v| {
            sub.resolve_pod_node_bounded(v, (true, PlacementRetryDisposition::RetryConverges))
        })
    ));
    let mut late_follower = std::pin::pin!(
        sub.resolve_pod_node_bounded(&views[3], (true, PlacementRetryDisposition::RetryConverges))
    );
    assert!(futures_util::poll!(&mut early_followers).is_pending());
    assert!(futures_util::poll!(&mut late_follower).is_pending());
    for _ in 0..6 {
        tokio::task::yield_now().await;
    }
    release.notify_waiters();

    let leader_res = leader.await;
    assert_eq!(
        leader_res.is_ok(),
        expect_leader_ok,
        "leader: {leader_res:?}"
    );
    match case {
        ColdBurstCase::HealthyColdNode => {
            assert_eq!(leader_res.unwrap().unwrap().3, "10.240.0.42");
        }
        ColdBurstCase::MissingUidConfirmedHealthy => {
            assert!(matches!(leader_res, Err(SubstrateError::Failed { .. })));
        }
        ColdBurstCase::AddressLessConfirmedHealthy
        | ColdBurstCase::NotFoundConfirmedHealthy
        | ColdBurstCase::NotFoundConfirmedNotFound => {
            assert!(matches!(
                leader_res,
                Err(SubstrateError::Unavailable { .. })
            ));
        }
    }

    let expected_follower_ip = match case {
        ColdBurstCase::HealthyColdNode => Some("10.240.0.42"),
        ColdBurstCase::NotFoundConfirmedNotFound => None,
        _ => Some("10.240.0.43"),
    };
    let mut follower_results = early_followers.await;
    // Confirmation is now completely finished and retired from `confirm`;
    // resuming `late_follower` must still reuse the retained outcome.
    assert_eq!(sub.node_get_coalescer.live_confirm_runs(), 0);
    follower_results.push(late_follower.await);
    for (idx, res) in follower_results.into_iter().enumerate() {
        assert_eq!(res.is_ok(), expect_followers_ok, "follower {idx}: {res:?}");
        if let Some(ip) = expected_follower_ip {
            assert_eq!(res.unwrap().unwrap().3, ip);
        } else {
            assert!(matches!(res, Err(SubstrateError::Unavailable { .. })));
        }
    }
    assert_eq!(gets.load(Ordering::SeqCst), expected_gets);
    assert_eq!(sub.node_get_coalescer.live_primary_runs(), 0);
    assert_eq!(sub.node_get_coalescer.live_confirm_runs(), 0);
}

#[rstest]
#[case::retry_converges(PlacementRetryDisposition::RetryConverges, true)]
#[case::retry_duplicates(PlacementRetryDisposition::RetryDuplicatesExecution, false)]
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn hung_cold_node_gets_coalesce_and_fail_fast_at_budget(
    #[case] retry: PlacementRetryDisposition,
    #[case] expect_timeout_variant: bool,
) {
    let gets = Arc::new(AtomicUsize::new(0));
    let gets_cl = Arc::clone(&gets);
    let (client, _) = scripted_kube_client(move |req| {
        if req.method == Method::GET && req.path == "/api/v1/nodes/hung-worker" {
            gets_cl.fetch_add(1, Ordering::SeqCst);
            return KubeReply::Hang;
        }
        kube_status(StatusCode::BAD_REQUEST, "BadRequest")
    });
    let mut sub = seeded_substrate(lazy_pool(), client, 9090, Vec::new(), Vec::new());
    sub.budgets.readiness_pod_get = Duration::from_secs(5);
    let views: Vec<_> = (0..3)
        .map(|i| {
            scheduled_pod(
                &format!("p-hung-{i}"),
                &format!("uid-{i}"),
                Some("hung-worker"),
            )
        })
        .collect();

    let t0 = Instant::now();
    let results = futures_util::future::join_all(
        views
            .iter()
            .map(|v| sub.resolve_pod_node_bounded(v, (true, retry))),
    )
    .await;
    assert_eq!(t0.elapsed(), Duration::from_secs(5));
    assert_eq!(gets.load(Ordering::SeqCst), 1);
    for res in results {
        let err = res.expect_err("hung GET must fail");
        assert_eq!(
            matches!(err, SubstrateError::Timeout { .. }),
            expect_timeout_variant,
            "unexpected error variant: {err:?}"
        );
        if !expect_timeout_variant {
            assert!(matches!(err, SubstrateError::Failed { .. }));
        }
    }
    for _ in 0..8 {
        if sub.node_get_coalescer.live_primary_runs() == 0 {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(sub.node_get_coalescer.live_primary_runs(), 0);
}

#[tokio::test(flavor = "current_thread")]
async fn shared_failure_preserves_each_callers_retry_disposition_and_owner_drop_does_not_abort_joiner()
 {
    // 1. Owner with RetryDuplicatesExecution and joiner with RetryConverges
    //    share one 503 GET and each receives its own error classification.
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let gets = Arc::new(AtomicUsize::new(0));
    let (e_cl, r_cl, g_cl) = (
        Arc::clone(&entered),
        Arc::clone(&release),
        Arc::clone(&gets),
    );
    let (client, _) = scripted_kube_client_async(move |req| {
        let (entered, release, gets) = (Arc::clone(&e_cl), Arc::clone(&r_cl), Arc::clone(&g_cl));
        async move {
            if req.path == "/api/v1/nodes/flaky-worker" {
                gets.fetch_add(1, Ordering::SeqCst);
                let released = release.notified();
                tokio::pin!(released);
                released.as_mut().enable();
                entered.notify_waiters();
                released.await;
                return kube_status(StatusCode::SERVICE_UNAVAILABLE, "ServiceUnavailable");
            }
            if req.path == "/api/v1/nodes/cancel-worker" {
                gets.fetch_add(1, Ordering::SeqCst);
                let released = release.notified();
                tokio::pin!(released);
                released.as_mut().enable();
                entered.notify_waiters();
                released.await;
                return node_reply(&node_fixture(
                    "cancel-worker",
                    Some("uid-cancel"),
                    Some("10.240.0.99"),
                ));
            }
            kube_status(StatusCode::BAD_REQUEST, "BadRequest")
        }
    });
    let mut sub = seeded_substrate(lazy_pool(), client, 9090, Vec::new(), Vec::new());
    sub.budgets.readiness_pod_get = Duration::from_secs(2);

    let v_owner = scheduled_pod("p-flaky-0", "u0", Some("flaky-worker"));
    let v_join = scheduled_pod("p-flaky-1", "u1", Some("flaky-worker"));
    let mut w = std::pin::pin!(entered.notified());
    w.as_mut().enable();
    let mut owner_fut = std::pin::pin!(sub.resolve_pod_node_bounded(
        &v_owner,
        (true, PlacementRetryDisposition::RetryDuplicatesExecution),
    ));
    tokio::select! { biased; () = &mut w => {}, res = &mut owner_fut => panic!("{res:?}") }
    let mut join_fut = std::pin::pin!(
        sub.resolve_pod_node_bounded(&v_join, (true, PlacementRetryDisposition::RetryConverges),)
    );
    assert!(futures_util::poll!(&mut join_fut).is_pending());
    release.notify_waiters();
    assert!(matches!(
        owner_fut.await,
        Err(SubstrateError::Failed { .. })
    ));
    assert!(matches!(
        join_fut.await,
        Err(SubstrateError::Timeout { .. })
    ));
    assert_eq!(gets.load(Ordering::SeqCst), 1);

    // 2. Dropping the owner future mid-flight does not cancel the detached GET
    //    for a waiting joiner.
    let v_drop = scheduled_pod("p-cancel-0", "c0", Some("cancel-worker"));
    let v_keep = scheduled_pod("p-cancel-1", "c1", Some("cancel-worker"));
    let mut w2 = std::pin::pin!(entered.notified());
    w2.as_mut().enable();
    let mut keep_fut = std::pin::pin!(
        sub.resolve_pod_node_bounded(&v_keep, (true, PlacementRetryDisposition::RetryConverges),)
    );
    {
        let mut drop_fut =
            std::pin::pin!(sub.resolve_pod_node_bounded(
                &v_drop,
                (true, PlacementRetryDisposition::RetryConverges),
            ));
        tokio::select! { biased; () = &mut w2 => {}, res = &mut drop_fut => panic!("{res:?}") }
        assert!(futures_util::poll!(&mut keep_fut).is_pending());
    }
    release.notify_waiters();
    let resolved = keep_fut
        .await
        .expect("joiner succeeds after owner drop")
        .expect("node details resolved");
    assert_eq!(resolved.3, "10.240.0.99");
    assert_eq!(gets.load(Ordering::SeqCst), 2);
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn staggered_joiner_retries_once_when_primary_get_times_out_with_budget_remaining() {
    let entered = Arc::new(Notify::new());
    let gets = Arc::new(AtomicUsize::new(0));
    let (e_cl, g_cl) = (Arc::clone(&entered), Arc::clone(&gets));
    let (client, _) = scripted_kube_client_async(move |req| {
        let (entered, gets) = (Arc::clone(&e_cl), Arc::clone(&g_cl));
        async move {
            if req.method == Method::GET && req.path == "/api/v1/nodes/stagger-worker" {
                let n = gets.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    entered.notify_waiters();
                    return KubeReply::Hang;
                }
                return node_reply(&node_fixture(
                    "stagger-worker",
                    Some("uid-stagger"),
                    Some("10.240.0.77"),
                ));
            }
            kube_status(StatusCode::BAD_REQUEST, "BadRequest")
        }
    });
    let mut sub = seeded_substrate(lazy_pool(), client, 9090, Vec::new(), Vec::new());
    sub.budgets.readiness_pod_get = Duration::from_secs(5);

    let v_owner = scheduled_pod("p-stagger-0", "s0", Some("stagger-worker"));
    let v_join = scheduled_pod("p-stagger-1", "s1", Some("stagger-worker"));
    let v_late = scheduled_pod("p-stagger-2", "s2", Some("stagger-worker"));

    let mut w = std::pin::pin!(entered.notified());
    w.as_mut().enable();
    let mut owner_fut = std::pin::pin!(
        sub.resolve_pod_node_bounded(&v_owner, (true, PlacementRetryDisposition::RetryConverges),)
    );
    tokio::select! { biased; () = &mut w => {}, res = &mut owner_fut => panic!("{res:?}") }

    tokio::time::advance(Duration::from_secs(4)).await;
    let mut join_fut = std::pin::pin!(
        sub.resolve_pod_node_bounded(&v_join, (true, PlacementRetryDisposition::RetryConverges),)
    );
    let mut late_join_fut = std::pin::pin!(
        sub.resolve_pod_node_bounded(&v_late, (true, PlacementRetryDisposition::RetryConverges),)
    );
    assert!(futures_util::poll!(&mut join_fut).is_pending());
    assert!(futures_util::poll!(&mut late_join_fut).is_pending());

    let (owner_res, join_res) = tokio::join!(owner_fut, join_fut);
    assert!(matches!(owner_res, Err(SubstrateError::Timeout { .. })));
    let resolved = join_res
        .expect("late joiner with remaining budget retries and succeeds")
        .expect("node details resolved");
    assert_eq!(resolved.1, "uid-stagger");
    assert_eq!(resolved.3, "10.240.0.77");
    assert_eq!(sub.node_get_coalescer.live_confirm_runs(), 0);
    let late_resolved = late_join_fut
        .await
        .expect("late-waking joiner reuses retained timeout-retry result")
        .expect("node details resolved");
    assert_eq!(late_resolved.1, "uid-stagger");
    assert_eq!(late_resolved.3, "10.240.0.77");
    assert_eq!(gets.load(Ordering::SeqCst), 2);
}
