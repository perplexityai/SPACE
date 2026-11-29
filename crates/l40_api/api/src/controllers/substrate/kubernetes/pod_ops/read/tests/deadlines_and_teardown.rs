use super::*;
use crate::controllers::substrate::kubernetes::pod_ops::read::PodGet;
use crate::controllers::substrate::kubernetes::store::PlacementRetryDisposition;
use crate::controllers::substrate::kubernetes::tests::{
    substrate_with_inventory_caches_and_pool, substrate_with_store_and_client,
};
use crate::controllers::substrate::kubernetes::wait_ready::PodProxyWaitTarget;
use std::sync::atomic::{AtomicUsize, Ordering};

fn test_node(name: &str, uid: &str, internal_ip: Option<&str>) -> k8s_openapi::api::core::v1::Node {
    k8s_openapi::api::core::v1::Node {
        metadata: kube::api::ObjectMeta {
            name: Some(name.to_string()),
            uid: Some(uid.to_string()),
            ..Default::default()
        },
        status: Some(k8s_openapi::api::core::v1::NodeStatus {
            addresses: Some(
                internal_ip
                    .into_iter()
                    .map(|addr| k8s_openapi::api::core::v1::NodeAddress {
                        type_: "InternalIP".to_string(),
                        address: addr.to_string(),
                    })
                    .collect(),
            ),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn node_reply(
    node: &k8s_openapi::api::core::v1::Node,
) -> crate::controllers::substrate::kubernetes::scripted_test_doubles::KubeReply {
    crate::controllers::substrate::kubernetes::scripted_test_doubles::KubeReply::Json(
        StatusCode::OK,
        serde_json::to_value(node).expect("serialize Node"),
    )
}

/// Direct paused-clock boundary proof for `fetch_sandbox_pod_until_deadline`:
/// without Postgres TCP I/O in flight, a stalled apiserver `GET` stays pending
/// `5ms` before `readiness_pod_get` (`40ms`) and fails fast with retryable
/// `SubstrateError::Unavailable` as soon as `40ms` elapses; when an enclosing
/// `outer_deadline` expires first, it settles cleanly as
/// `Ok(PodGet::DeadlineElapsed)`.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn fetch_sandbox_pod_until_deadline_enforces_exact_readiness_and_outer_deadlines()
-> TestResult {
    let pool = sqlx::postgres::PgPoolOptions::new().connect_lazy("postgres://localhost/unused")?;
    let entered = std::sync::Arc::new(tokio::sync::Notify::new());
    let entered_for_client = std::sync::Arc::clone(&entered);
    let (client, _log) =
        crate::controllers::substrate::kubernetes::scripted_test_doubles::scripted_kube_client_async(
            move |req| {
                let entered = std::sync::Arc::clone(&entered_for_client);
                async move {
                    assert_eq!(req.method, Method::GET);
                    entered.notify_waiters();
                    crate::controllers::substrate::kubernetes::scripted_test_doubles::KubeReply::Hang
                }
            },
        );
    let mut substrate = substrate_with_store_and_client(pool, client);
    substrate.budgets.readiness_pod_get = Duration::from_millis(40);

    // Case 1: `readiness_pod_get` (`40ms`) expires while `outer_deadline` (`1s`) has room.
    let started = Instant::now();
    let outer_deadline = started + Duration::from_secs(1);
    let get_notified = entered.notified();
    tokio::pin!(get_notified);
    get_notified.as_mut().enable();
    let mut get_fut = std::pin::pin!(substrate.fetch_sandbox_pod_until_deadline(
        POD_NAME,
        outer_deadline,
        "test stalled pod GET"
    ));

    tokio::select! {
        biased;
        () = &mut get_notified => {}
        early = &mut get_fut => panic!("GET settled before entering client: {early:?}"),
    }
    tokio::task::yield_now().await;

    tokio::time::advance(Duration::from_millis(39)).await;
    assert!(
        futures_util::poll!(&mut get_fut).is_pending(),
        "stalled pod GET must stay pending 1ms before its 40ms readiness_pod_get deadline"
    );

    tokio::time::advance(Duration::from_millis(2)).await;
    let err = tokio::time::timeout(Duration::from_millis(10), &mut get_fut)
        .await
        .map_err(|_| "stalled pod GET hung past virtual-time watchdog")?
        .expect_err("stalled pod GET must fail once 40ms readiness_pod_get expires");
    assert_eq!(started.elapsed(), Duration::from_millis(41));
    let SubstrateError::Unavailable { message } = err else {
        panic!("expected retryable Unavailable, got {err:?}");
    };
    assert!(
        message.contains("pod read timed out after 40ms"),
        "unexpected timeout message: {message}"
    );

    // Case 2: `outer_deadline` (`15ms`) preempts `readiness_pod_get` (`40ms`).
    let started2 = Instant::now();
    let short_outer = started2 + Duration::from_millis(15);
    let get_notified = entered.notified();
    tokio::pin!(get_notified);
    get_notified.as_mut().enable();
    let mut preempted_fut = std::pin::pin!(substrate.fetch_sandbox_pod_until_deadline(
        POD_NAME,
        short_outer,
        "test outer-preempted pod GET"
    ));

    tokio::select! {
        biased;
        () = &mut get_notified => {}
        early = &mut preempted_fut => panic!("GET settled before entering client: {early:?}"),
    }
    tokio::task::yield_now().await;

    tokio::time::advance(Duration::from_millis(14)).await;
    assert!(
        futures_util::poll!(&mut preempted_fut).is_pending(),
        "outer-preempted pod GET must stay pending 1ms before its 15ms outer_deadline"
    );

    tokio::time::advance(Duration::from_millis(2)).await;
    let outcome = tokio::time::timeout(Duration::from_millis(10), &mut preempted_fut)
        .await
        .map_err(|_| "outer-preempted pod GET hung past virtual-time watchdog")??;
    assert_eq!(started2.elapsed(), Duration::from_millis(16));
    assert!(
        matches!(outcome, PodGet::DeadlineElapsed),
        "outer phase deadline expiry must return PodGet::DeadlineElapsed, got {outcome:?}"
    );
    Ok(())
}

/// Concurrent cold node-placement lookups for pods scheduled onto the same
/// newly scaled node (before the node reflector indexes it) must coalesce onto
/// one apiserver `GET /api/v1/nodes/{name}` via `node_get_coalescer`.
#[tokio::test(flavor = "current_thread")]
async fn concurrent_cold_node_placement_reads_coalesce_onto_one_apiserver_node_get() -> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let cold_node_name = "cold-scaled-worker-1";
    let barrier = std::sync::Arc::new(tokio::sync::Notify::new());
    let release = std::sync::Arc::new(tokio::sync::Notify::new());
    let node_gets = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));

    let barrier_cl = std::sync::Arc::clone(&barrier);
    let release_cl = std::sync::Arc::clone(&release);
    let node_gets_cl = std::sync::Arc::clone(&node_gets);
    let (client, _log) =
        crate::controllers::substrate::kubernetes::scripted_test_doubles::scripted_kube_client_async(
            move |req| {
                let barrier = std::sync::Arc::clone(&barrier_cl);
                let release = std::sync::Arc::clone(&release_cl);
                let node_gets = std::sync::Arc::clone(&node_gets_cl);
                async move {
                    if req.method == Method::GET
                        && req.path == format!("/api/v1/nodes/{cold_node_name}")
                    {
                        node_gets.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        let released = release.notified();
                        tokio::pin!(released);
                        released.as_mut().enable();
                        barrier.notify_waiters();
                        released.await;
                        return node_reply(&test_node(
                            cold_node_name,
                            "cold-scaled-worker-1-uid",
                            Some("10.240.0.42"),
                        ));
                    }
                    kube_status(StatusCode::BAD_REQUEST, "BadRequest")
                }
            },
        );

    let mut substrate =
        substrate_with_inventory_caches_and_pool(Vec::new(), Vec::new(), db.pool.clone());
    substrate.k8s.client = client;
    substrate.budgets.readiness_pod_get = Duration::from_secs(2);

    let mut sandboxes = Vec::new();
    for idx in 0..6 {
        let sandbox_id = SandboxId::new();
        let pod_name = format!("space-sbx-cold-node-{idx}-g1");
        let pod_uid = format!("cold-node-uid-{idx}");
        insert_test_sandbox_row(&db.pool, sandbox_id, "creating").await?;
        insert_k8s_execution(&db.pool, sandbox_id, 1, &pod_name, &pod_uid, None, true).await?;
        let pod_view = SandboxPodView::from(test_pod(
            &pod_name,
            &pod_uid,
            sandbox_id,
            "Running",
            Some(TEST_POD_IP),
            Some(cold_node_name),
        ));
        sandboxes.push((sandbox_id, pod_uid, pod_view));
    }

    let leader_entered = barrier.notified();
    tokio::pin!(leader_entered);
    leader_entered.as_mut().enable();

    let futs = sandboxes.iter().map(|(sandbox_id, pod_uid, pod_view)| {
        substrate.remember_pod_node_placement_if_generation_compatible_pod_uid_classified(
            *sandbox_id,
            1,
            Some(pod_uid.as_str()),
            None,
            pod_view,
            PlacementRetryDisposition::RetryConverges,
        )
    });
    let mut joined = std::pin::pin!(futures_util::future::try_join_all(futs));

    tokio::time::timeout(Duration::from_secs(2), async {
        tokio::select! {
            biased;
            () = &mut leader_entered => {}
            early = &mut joined => panic!("cold node lookups settled before barrier: {early:?}"),
        }
    })
    .await
    .map_err(|_| "leader cold Node GET never reached apiserver")?;

    // Yield several turns so all 5 followers join the in-flight `WorkCoalescer` key.
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    release.notify_waiters();

    let outcomes = tokio::time::timeout(Duration::from_secs(2), &mut joined)
        .await
        .map_err(|_| "coalesced cold Node GETs timed out")?
        .map_err(|err| BoxError::from(err.into_substrate_error().to_string()))?;
    assert_eq!(outcomes.len(), 6);
    for placed in outcomes {
        assert!(
            matches!(placed, Some((_, true))),
            "every concurrent caller must match its execution fence and record node placement, got {placed:?}"
        );
    }
    assert_eq!(
        node_gets.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "6 concurrent cold node lookups for {cold_node_name} must coalesce onto 1 apiserver GET"
    );
    Ok(())
}

/// When a follower joins an already-in-flight cold `Node` `GET` started before
/// kubelet either registered the `Node` (`404 NotFound`) or published
/// `InternalIP` (address-less `Node`), the follower must perform one fresh
/// bounded uncoalesced `GET` before classifying the node as `NodeUnreachable`.
#[derive(Clone, Copy, Debug)]
enum InitialColdNodeObservation {
    AddressLess,
    NotFound,
}

#[rstest::rstest]
#[case::address_less(InitialColdNodeObservation::AddressLess)]
#[case::initial_not_found(InitialColdNodeObservation::NotFound)]
#[tokio::test(flavor = "current_thread")]
async fn coalesced_cold_node_lookup_rechecks_when_joined_node_lacks_internal_ip(
    #[case] initial: InitialColdNodeObservation,
) -> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let cold_node_name = "cold-scaled-worker-no-ip-yet";
    let barrier = std::sync::Arc::new(tokio::sync::Notify::new());
    let release = std::sync::Arc::new(tokio::sync::Notify::new());
    let confirm_barrier = std::sync::Arc::new(tokio::sync::Notify::new());
    let confirm_release = std::sync::Arc::new(tokio::sync::Notify::new());
    let node_gets = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));

    let barrier_cl = std::sync::Arc::clone(&barrier);
    let release_cl = std::sync::Arc::clone(&release);
    let confirm_barrier_cl = std::sync::Arc::clone(&confirm_barrier);
    let confirm_release_cl = std::sync::Arc::clone(&confirm_release);
    let node_gets_cl = std::sync::Arc::clone(&node_gets);
    let (client, _log) =
        crate::controllers::substrate::kubernetes::scripted_test_doubles::scripted_kube_client_async(
            move |req| {
                let barrier = std::sync::Arc::clone(&barrier_cl);
                let release = std::sync::Arc::clone(&release_cl);
                let confirm_barrier = std::sync::Arc::clone(&confirm_barrier_cl);
                let confirm_release = std::sync::Arc::clone(&confirm_release_cl);
                let node_gets = std::sync::Arc::clone(&node_gets_cl);
                async move {
                    if req.method == Method::GET
                        && req.path == format!("/api/v1/nodes/{cold_node_name}")
                    {
                        let call = node_gets.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        if call == 0 {
                            let released = release.notified();
                            tokio::pin!(released);
                            released.as_mut().enable();
                            barrier.notify_waiters();
                            released.await;
                            return match initial {
                                InitialColdNodeObservation::AddressLess => node_reply(&test_node(
                                    cold_node_name,
                                    "cold-scaled-worker-no-ip-uid",
                                    None,
                                )),
                                InitialColdNodeObservation::NotFound => {
                                    kube_status(StatusCode::NOT_FOUND, "NotFound")
                                }
                            };
                        }
                        let confirm_released = confirm_release.notified();
                        tokio::pin!(confirm_released);
                        confirm_released.as_mut().enable();
                        confirm_barrier.notify_waiters();
                        confirm_released.await;
                        return node_reply(&test_node(
                            cold_node_name,
                            "cold-scaled-worker-no-ip-uid",
                            Some("10.240.0.43"),
                        ));
                    }
                    kube_status(StatusCode::BAD_REQUEST, "BadRequest")
                }
            },
        );

    let mut substrate =
        substrate_with_inventory_caches_and_pool(Vec::new(), Vec::new(), db.pool.clone());
    substrate.k8s.client = client;
    substrate.budgets.readiness_pod_get = Duration::from_secs(2);

    let leader_sbx = SandboxId::new();
    let follower_sbxs = [SandboxId::new(), SandboxId::new(), SandboxId::new()];
    for (idx, sbx) in std::iter::once(leader_sbx)
        .chain(follower_sbxs.iter().copied())
        .enumerate()
    {
        let pod_name = format!("space-sbx-no-ip-{idx}-g1");
        let pod_uid = format!("no-ip-uid-{idx}");
        insert_test_sandbox_row(&db.pool, sbx, "creating").await?;
        insert_k8s_execution(&db.pool, sbx, 1, &pod_name, &pod_uid, None, true).await?;
    }
    let leader_view = SandboxPodView::from(test_pod(
        "space-sbx-no-ip-0-g1",
        "no-ip-uid-0",
        leader_sbx,
        "Running",
        Some(TEST_POD_IP),
        Some(cold_node_name),
    ));
    let follower_specs: Vec<(SandboxId, String, SandboxPodView)> = follower_sbxs
        .iter()
        .copied()
        .enumerate()
        .map(|(offset, sbx)| {
            let idx = offset + 1;
            let name = format!("space-sbx-no-ip-{idx}-g1");
            let uid = format!("no-ip-uid-{idx}");
            let view = SandboxPodView::from(test_pod(
                &name,
                &uid,
                sbx,
                "Running",
                Some(TEST_POD_IP),
                Some(cold_node_name),
            ));
            (sbx, uid, view)
        })
        .collect();

    let leader_entered = barrier.notified();
    tokio::pin!(leader_entered);
    leader_entered.as_mut().enable();

    let mut leader_fut = std::pin::pin!(
        substrate.remember_pod_node_placement_if_generation_compatible_pod_uid_classified(
            leader_sbx,
            1,
            Some("no-ip-uid-0"),
            None,
            &leader_view,
            PlacementRetryDisposition::RetryConverges,
        )
    );
    tokio::time::timeout(Duration::from_secs(2), async {
        tokio::select! {
            biased;
            () = &mut leader_entered => {}
            early = &mut leader_fut => panic!("leader settled before barrier: {early:?}"),
        }
    })
    .await
    .map_err(|_| "leader cold Node GET never reached apiserver")?;

    let mut followers_joined = std::pin::pin!(futures_util::future::try_join_all(
        follower_specs.iter().map(|(sbx, uid, view)| {
            substrate.remember_pod_node_placement_if_generation_compatible_pod_uid_classified(
                *sbx,
                1,
                Some(uid.as_str()),
                None,
                view,
                PlacementRetryDisposition::RetryConverges,
            )
        })
    ));
    assert!(
        futures_util::poll!(&mut followers_joined).is_pending(),
        "followers must join the leader's in-flight Node GET"
    );
    for _ in 0..4 {
        tokio::task::yield_now().await;
    }

    let confirm_entered = confirm_barrier.notified();
    tokio::pin!(confirm_entered);
    confirm_entered.as_mut().enable();
    release.notify_waiters();

    let leader_res = tokio::time::timeout(Duration::from_secs(2), &mut leader_fut)
        .await
        .map_err(|_| "leader cold Node GET timed out")?;
    assert!(
        leader_res.is_err(),
        "leader's own fresh GET lacked InternalIP and must report NodeUnreachable: {leader_res:?}"
    );

    tokio::time::timeout(Duration::from_secs(2), async {
        tokio::select! {
            biased;
            () = &mut confirm_entered => {}
            early = &mut followers_joined => panic!("followers settled before confirm barrier: {early:?}"),
        }
    })
    .await
    .map_err(|_| "coalesced confirmation Node GET never reached apiserver")?;
    for _ in 0..6 {
        tokio::task::yield_now().await;
    }
    confirm_release.notify_waiters();

    let follower_outcomes = tokio::time::timeout(Duration::from_secs(2), &mut followers_joined)
        .await
        .map_err(|_| "joined cold Node GETs timed out")?
        .map_err(|err| BoxError::from(err.into_substrate_error().to_string()))?;
    assert_eq!(follower_outcomes.len(), 3);
    for follower_placed in follower_outcomes {
        assert!(
            matches!(follower_placed, Some((_, true))),
            "every follower must share the confirmation GET and record placement: {follower_placed:?}"
        );
    }
    assert_eq!(
        node_gets.load(std::sync::atomic::Ordering::SeqCst),
        2,
        "expected 1 primary coalesced GET + 1 coalesced confirmation GET across 3 followers"
    );
    Ok(())
}

/// Paused-clock proof for `confirm_joined_cold_node_lookup`: a single timer at
/// `outer_deadline.min(get_deadline)` classifies ties (`outer_deadline ==
/// get_deadline`) as phase expiry (`Ok(None)`) while keeping `Unavailable` when
/// `readiness_pod_get` expires strictly before `outer_deadline`.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn confirm_joined_cold_node_lookup_uses_single_deadline_with_phase_tie_break() -> TestResult {
    let pool = sqlx::postgres::PgPoolOptions::new().connect_lazy("postgres://localhost/unused")?;
    let cold_node_name = "cold-scaled-worker-confirm-tie";
    let (client, _log) = scripted_kube_client(move |req| {
        if req.method == Method::GET && req.path == format!("/api/v1/nodes/{cold_node_name}") {
            crate::controllers::substrate::kubernetes::scripted_test_doubles::KubeReply::Hang
        } else {
            kube_status(StatusCode::BAD_REQUEST, "BadRequest")
        }
    });
    let mut substrate = substrate_with_store_and_client(pool, client);
    substrate.budgets.readiness_pod_get = Duration::from_millis(40);

    // 1. Tie (`outer_deadline == started + readiness_pod_get`) -> phase deadline wins (`Ok(None)`).
    let tie_started = Instant::now();
    let tie_outer = tie_started + Duration::from_millis(40);
    let mut tie_fut = std::pin::pin!(substrate.confirm_joined_cold_node_lookup(
        cold_node_name,
        1,
        Some(tie_outer),
    ));
    assert!(futures_util::poll!(&mut tie_fut).is_pending());
    tokio::time::advance(Duration::from_millis(39)).await;
    assert!(futures_util::poll!(&mut tie_fut).is_pending());
    tokio::time::advance(Duration::from_millis(2)).await;
    let tie_outcome = tokio::time::timeout(Duration::from_millis(10), &mut tie_fut)
        .await
        .map_err(|_| "tied confirmation Node GET hung past watchdog")?
        .expect("tied confirmation Node GET must return Ok(None)");
    assert!(
        tie_outcome.is_none(),
        "phase deadline tie must settle as Ok(None) (DeadlineElapsed), got {tie_outcome:?}"
    );

    // 1b. Worker-first scheduling order on a tie: yield after advancing past the
    // tied deadline so the spawned `WorkCoalescer` worker publishes
    // `WorkOutcome::Failed(Unavailable)` *before* the waiter future is polled.
    // Phase expiry must still win (`Ok(None)`).
    let worker_first_started = Instant::now();
    let worker_first_outer = worker_first_started + Duration::from_millis(40);
    let mut worker_first_fut = std::pin::pin!(substrate.confirm_joined_cold_node_lookup(
        cold_node_name,
        3,
        Some(worker_first_outer),
    ));
    assert!(futures_util::poll!(&mut worker_first_fut).is_pending());
    tokio::time::advance(Duration::from_millis(39)).await;
    assert!(futures_util::poll!(&mut worker_first_fut).is_pending());
    tokio::time::advance(Duration::from_millis(2)).await;
    tokio::task::yield_now().await;
    tokio::task::yield_now().await;
    let worker_first_outcome =
        tokio::time::timeout(Duration::from_millis(10), &mut worker_first_fut)
            .await
            .map_err(|_| "worker-first tied confirmation Node GET hung past watchdog")?
            .expect("worker-first tied confirmation Node GET must return Ok(None)");
    assert!(
        worker_first_outcome.is_none(),
        "worker-first phase deadline tie must still settle as Ok(None), got {worker_first_outcome:?}"
    );

    // 2. `readiness_pod_get` (`40ms`) strictly earlier than `outer_deadline` (`1s`) -> `Unavailable`.
    let inner_started = Instant::now();
    let wide_outer = inner_started + Duration::from_secs(1);
    let mut inner_fut = std::pin::pin!(substrate.confirm_joined_cold_node_lookup(
        cold_node_name,
        2,
        Some(wide_outer),
    ));
    assert!(futures_util::poll!(&mut inner_fut).is_pending());
    tokio::time::advance(Duration::from_millis(41)).await;
    let inner_err = tokio::time::timeout(Duration::from_millis(10), &mut inner_fut)
        .await
        .map_err(|_| "inner-capped confirmation Node GET hung past watchdog")?
        .expect_err("GET budget expiry before phase deadline must return Unavailable");
    assert!(matches!(
        inner_err,
        crate::controllers::substrate::kubernetes::support::PodNodePlacementError::Substrate(
            SubstrateError::Unavailable { .. }
        )
    ));
    Ok(())
}

/// If a terminal pod's UID-preconditioned `DELETE` is accepted (`200 OK`) and a
/// same-name replacement pod appears on the post-delete confirmation `GET`,
/// `delete_terminal_pod_and_forget_missing_tracking` must treat the pod as
/// `ReplacedOnApiserver` (preserving tracking so `resolve_pod_instance`
/// re-resolves the live replacement pod instead of forgetting tracking or
/// failing closed).
#[tokio::test(flavor = "current_thread")]
async fn terminal_pod_cleanup_reresolves_same_name_replacement_after_delete() -> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    insert_test_sandbox_row(&db.pool, sandbox_id, "started").await?;
    insert_k8s_execution(
        &db.pool,
        sandbox_id,
        1,
        POD_NAME,
        "uid-failed-1",
        None,
        true,
    )
    .await?;

    let delete_seen = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let delete_seen_for_get = std::sync::Arc::clone(&delete_seen);
    let delete_seen_for_del = std::sync::Arc::clone(&delete_seen);
    let (client, _log) =
        crate::controllers::substrate::kubernetes::scripted_test_doubles::scripted_kube_client_async(
            move |req| {
                let delete_seen_get = std::sync::Arc::clone(&delete_seen_for_get);
                let delete_seen_del = std::sync::Arc::clone(&delete_seen_for_del);
                async move {
                    if req.method == Method::GET && req.path == pod_path(POD_NAME) {
                        if !delete_seen_get.load(std::sync::atomic::Ordering::Acquire) {
                            return pod_reply(&test_pod(
                                POD_NAME,
                                "uid-failed-1",
                                sandbox_id,
                                "Failed",
                                None,
                                Some(WORKER_NODE),
                            ));
                        }
                        return pod_reply(&test_pod(
                            POD_NAME,
                            "uid-replacement-2",
                            sandbox_id,
                            "Running",
                            Some("10.244.0.77"),
                            Some(WORKER_NODE),
                        ));
                    }
                    if req.method == Method::DELETE && req.path == pod_path(POD_NAME) {
                        delete_seen_del.store(true, std::sync::atomic::Ordering::Release);
                        return kube_status(StatusCode::OK, "Success");
                    }
                    kube_status(StatusCode::BAD_REQUEST, "BadRequest")
                }
            },
        );

    let failed_cached = test_pod(
        POD_NAME,
        "uid-failed-1",
        sandbox_id,
        "Failed",
        None,
        Some(WORKER_NODE),
    );
    let (mut substrate, _feed) =
        substrate_with_feed_and_client(db.pool.clone(), vec![failed_cached], client);
    substrate.budgets.reflector_wait = Duration::ZERO;

    let resolved = substrate
        .resolve_pod_instance(sandbox_id)
        .await?
        .expect("replacement pod after terminal DELETE must re-resolve");
    assert_eq!(resolved.ip.to_string(), "10.244.0.77");
    assert_eq!(
        resolved.pod_uid.as_ref().map(PodUid::as_str),
        Some("uid-replacement-2")
    );
    Ok(())
}

/// When the oldest `ready` warm-pool slot is still `Pending` in the healthy pod
/// reflector (`ReflectorLagging`) while a second `ready` slot is already
/// `Running` with an IP, `claim_pooled_execution` must hold the lagging claim
/// across the loop so `FOR UPDATE SKIP LOCKED` claims the second slot, and
/// release the lagging slot back to `ready` before returning.
#[tokio::test(flavor = "current_thread")]
async fn claim_pooled_execution_holds_reflector_lagging_slot_to_adopt_second_ready_slot()
-> TestResult {
    let mut harness = WarmSlotHarness::new("Pending", None, |_| {
        kube_status(StatusCode::BAD_REQUEST, "UnexpectedUncachedGet")
    })
    .await?;
    let mut feed = harness.feed.take().unwrap();

    let store = WarmPoolStore::new(pplx_space_postgres_pool::Db::from(harness.db.pool.clone()));
    let second_sandbox_id = SandboxId::new();
    let second_pod_name = "space-sbx-pool-second-g1";
    let second_slot = store
        .insert_warming_slot(NewPoolSlot {
            config_id: harness.config_id,
            template_release_id: harness.release_id,
            reserved_sandbox_id: second_sandbox_id,
            template_name: &TemplateName::parse("seed")?,
            content_hash: ContentHash::new(Digest::sha256([0x55; 32])),
            vcpu: VcpuCount::try_from_u32(2)?,
            memory: MemorySize::mib(1024)?,
            pod_name: second_pod_name,
            pod_namespace: "space",
        })
        .await?;
    store
        .mark_slot_ready(second_slot.id, "pool-pod-uid-2", "10.244.0.88", WORKER_NODE)
        .await?;
    // Ensure `harness.slot_id` sorts ahead of `second_slot.id` on `ready_at ASC`.
    sqlx::query(sql!(
        "UPDATE kubernetes_pool_slots
            SET ready_at = NOW() - INTERVAL '5 seconds'
          WHERE id = $1"
    ))
    .bind(harness.slot_id)
    .execute(&harness.db.pool)
    .await?;

    feed.apply(test_pod(
        second_pod_name,
        "pool-pod-uid-2",
        second_sandbox_id,
        "Running",
        Some("10.244.0.88"),
        Some(WORKER_NODE),
    ));

    let req = harness.request();
    let claim_fut = harness.substrate.claim_pooled_execution(&req);
    let entered_wait = feed.wait_for_subscriber();
    let (attempt, ()) = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(claim_fut, entered_wait)
    })
    .await
    .map_err(|_| "claim_pooled_execution timed out")?;
    let claimed = attempt?
        .claim
        .expect("second ready Running slot must be adopted past lagging head slot");

    assert_eq!(claimed.pool_slot_id, Some(second_slot.id));
    assert_eq!(claimed.pod_name, second_pod_name);
    assert_eq!(
        harness.slot_state().await?,
        ("ready".to_string(), None),
        "held reflector-lagging head slot must be released back to ready"
    );
    let rotated_past_old_ready_at: bool = sqlx::query_scalar(sql!(
        "SELECT ready_at > NOW() - INTERVAL '3 seconds'
           FROM kubernetes_pool_slots
          WHERE id = $1"
    ))
    .bind(harness.slot_id)
    .fetch_one(&harness.db.pool)
    .await?;
    assert!(
        rotated_past_old_ready_at,
        "releasing a reflector-lagging warm slot must rotate ready_at to NOW() so it moves behind older settled ready slots"
    );
    assert_eq!(requests_matching(&harness.log, &Method::GET).len(), 0);
    Ok(())
}

/// Cancelling `claim_pooled_execution` (e.g. caller disconnect) must release
/// both any deferred reflector-lagging slots (`ready_at` rotated) and any
/// in-flight or already-selected candidate slot back to `ready` via
/// `PoolClaimCancelGuard`'s background release task.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PoolClaimCancelPoint {
    WhileAwaitingSecondCandidate,
    DuringDeferredReleaseWithSelectedCandidate,
    ForegroundDeferredReleaseErrorRetriesOnDrop,
}

#[rstest::rstest]
#[case::awaiting_second_candidate(PoolClaimCancelPoint::WhileAwaitingSecondCandidate)]
#[case::during_deferred_release(PoolClaimCancelPoint::DuringDeferredReleaseWithSelectedCandidate)]
#[case::foreground_release_error_retries_on_drop(
    PoolClaimCancelPoint::ForegroundDeferredReleaseErrorRetriesOnDrop
)]
#[tokio::test(flavor = "current_thread")]
async fn claim_pooled_execution_releases_held_claims_when_cancelled(
    #[case] cancel_point: PoolClaimCancelPoint,
) -> TestResult {
    let mut harness = WarmSlotHarness::new("Pending", None, |_| {
        kube_status(StatusCode::BAD_REQUEST, "ReplacedClient")
    })
    .await?;
    harness.substrate.budgets.reflector_wait = Duration::ZERO;
    harness.substrate.budgets.readiness_pod_get = Duration::from_secs(5);

    let store = WarmPoolStore::new(pplx_space_postgres_pool::Db::from(harness.db.pool.clone()));
    let middle_slot_id =
        if cancel_point == PoolClaimCancelPoint::DuringDeferredReleaseWithSelectedCandidate {
            let middle_sandbox_id = SandboxId::new();
            let middle_pod_name = "space-sbx-pool-cancel-middle-g1";
            let middle_slot = store
                .insert_warming_slot(NewPoolSlot {
                    config_id: harness.config_id,
                    template_release_id: harness.release_id,
                    reserved_sandbox_id: middle_sandbox_id,
                    template_name: &TemplateName::parse("seed")?,
                    content_hash: ContentHash::new(Digest::sha256([0x55; 32])),
                    vcpu: VcpuCount::try_from_u32(2)?,
                    memory: MemorySize::mib(1024)?,
                    pod_name: middle_pod_name,
                    pod_namespace: "space",
                })
                .await?;
            store
                .mark_slot_ready(
                    middle_slot.id,
                    "pool-pod-uid-cancel-mid",
                    "10.244.0.87",
                    WORKER_NODE,
                )
                .await?;
            sqlx::query(sql!(
                "UPDATE kubernetes_pool_slots
                SET ready_at = NOW() - INTERVAL '4 seconds'
              WHERE id = $1"
            ))
            .bind(middle_slot.id)
            .execute(&harness.db.pool)
            .await?;
            harness
                .feed
                .as_mut()
                .expect("feed initialized")
                .apply(test_pod(
                    middle_pod_name,
                    "pool-pod-uid-cancel-mid",
                    middle_sandbox_id,
                    "Pending",
                    None,
                    Some(WORKER_NODE),
                ));
            Some(middle_slot.id)
        } else {
            None
        };
    let second_sandbox_id = SandboxId::new();
    let second_pod_name = "space-sbx-pool-cancel-second-g1";
    let second_slot = store
        .insert_warming_slot(NewPoolSlot {
            config_id: harness.config_id,
            template_release_id: harness.release_id,
            reserved_sandbox_id: second_sandbox_id,
            template_name: &TemplateName::parse("seed")?,
            content_hash: ContentHash::new(Digest::sha256([0x55; 32])),
            vcpu: VcpuCount::try_from_u32(2)?,
            memory: MemorySize::mib(1024)?,
            pod_name: second_pod_name,
            pod_namespace: "space",
        })
        .await?;
    store
        .mark_slot_ready(
            second_slot.id,
            "pool-pod-uid-cancel-2",
            "10.244.0.89",
            WORKER_NODE,
        )
        .await?;
    sqlx::query(sql!(
        "UPDATE kubernetes_pool_slots
            SET ready_at = NOW() - INTERVAL '5 seconds'
          WHERE id = $1"
    ))
    .bind(harness.slot_id)
    .execute(&harness.db.pool)
    .await?;

    let observer_pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect_with((*harness.db.pool.connect_options()).clone())
        .await?;
    let second_get_entered = std::sync::Arc::new(tokio::sync::Notify::new());
    let second_get_entered_cl = std::sync::Arc::clone(&second_get_entered);
    let lock_pool = observer_pool.clone();
    let head_slot_id = harness.slot_id;
    let held_lock_tx = std::sync::Arc::new(tokio::sync::Mutex::new(None));
    let held_lock_tx_cl = std::sync::Arc::clone(&held_lock_tx);
    let second_running = test_pod(
        second_pod_name,
        "pool-pod-uid-cancel-2",
        second_sandbox_id,
        "Running",
        Some("10.244.0.89"),
        Some(WORKER_NODE),
    );
    let (client, _log) =
        crate::controllers::substrate::kubernetes::scripted_test_doubles::scripted_kube_client_async(
            move |req| {
                let second_get_entered = std::sync::Arc::clone(&second_get_entered_cl);
                let lock_pool = lock_pool.clone();
                let held_lock_tx = std::sync::Arc::clone(&held_lock_tx_cl);
                let second_running = second_running.clone();
                async move {
                    if req.method == Method::GET && req.path == pod_path(second_pod_name) {
                        match cancel_point {
                            PoolClaimCancelPoint::WhileAwaitingSecondCandidate => {
                                second_get_entered.notify_waiters();
                                return crate::controllers::substrate::kubernetes::scripted_test_doubles::KubeReply::Hang;
                            }
                            PoolClaimCancelPoint::DuringDeferredReleaseWithSelectedCandidate
                            | PoolClaimCancelPoint::ForegroundDeferredReleaseErrorRetriesOnDrop => {
                                let mut tx = lock_pool.begin().await.expect("begin row-lock tx");
                                sqlx::query(sql!(
                                    "SELECT 1 FROM kubernetes_pool_slots WHERE id = $1 FOR UPDATE"
                                ))
                                .bind(head_slot_id)
                                .execute(&mut *tx)
                                .await
                                .expect("lock claimed head slot before deferred release");
                                *held_lock_tx.lock().await = Some(tx);
                                second_get_entered.notify_waiters();
                                return pod_reply(&second_running);
                            }
                        }
                    }
                    kube_status(StatusCode::BAD_REQUEST, "BadRequest")
                }
            },
        );
    if cancel_point == PoolClaimCancelPoint::ForegroundDeferredReleaseErrorRetriesOnDrop {
        let short_lock_pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(4)
            .after_connect(|conn, _meta| {
                Box::pin(async move {
                    sqlx::query(sql!("SET lock_timeout = '80ms'"))
                        .execute(conn)
                        .await
                        .map(|_| ())
                })
            })
            .connect_with((*harness.db.pool.connect_options()).clone())
            .await?;
        let cached_head_pod = test_pod(
            POD_NAME,
            "pool-pod-uid",
            harness.reserved_sandbox_id,
            "Pending",
            None,
            Some(WORKER_NODE),
        );
        let (mut sub, _feed) =
            substrate_with_feed_and_client(short_lock_pool, vec![cached_head_pod], client);
        sub.budgets.reflector_wait = Duration::ZERO;
        sub.budgets.readiness_pod_get = Duration::from_secs(5);
        harness.substrate = sub;
    } else {
        harness.substrate.k8s.client = client;
    }

    let req = harness.request();
    if cancel_point == PoolClaimCancelPoint::ForegroundDeferredReleaseErrorRetriesOnDrop {
        let attempt = harness
            .substrate
            .claim_pooled_execution(&req)
            .await
            .expect("selected warm candidate must still be returned when foreground deferred release hits lock_timeout");
        assert_eq!(
            attempt.claim.as_ref().map(|c| c.pod_name.as_str()),
            Some(second_pod_name),
            "selected warm candidate must be transferred to caller"
        );
        if let Some(tx) = held_lock_tx.lock().await.take() {
            tx.rollback().await?;
        }
        harness.substrate.task_tracker.close();
        tokio::time::timeout(
            Duration::from_secs(2),
            harness.substrate.task_tracker.wait(),
        )
        .await
        .map_err(|_| "background deferred-lagging retry on Drop timed out")?;

        let head_row: (String, Option<uuid::Uuid>) = sqlx::query_as(sql!(
            "SELECT state, claim_id FROM kubernetes_pool_slots WHERE id = $1"
        ))
        .bind(harness.slot_id)
        .fetch_one(&harness.db.pool)
        .await?;
        assert_eq!(
            head_row,
            ("ready".to_string(), None),
            "failed foreground deferred release must be retried in background by PoolClaimCancelGuard::drop"
        );
        let selected_state: String = sqlx::query_scalar(sql!(
            "SELECT state FROM kubernetes_pool_slots WHERE id = $1"
        ))
        .bind(second_slot.id)
        .fetch_one(&harness.db.pool)
        .await?;
        assert_eq!(selected_state, "claimed");
        return Ok(());
    }
    {
        let entered = second_get_entered.notified();
        tokio::pin!(entered);
        entered.as_mut().enable();
        let mut claim_fut = std::pin::pin!(harness.substrate.claim_pooled_execution(&req));
        tokio::time::timeout(Duration::from_secs(2), async {
            tokio::select! {
                biased;
                () = &mut entered => {}
                early = &mut claim_fut => panic!("claim_pooled_execution settled early: {early:?}"),
            }
        })
        .await
        .map_err(|_| "second candidate pod GET never started")?;

        if matches!(
            cancel_point,
            PoolClaimCancelPoint::DuringDeferredReleaseWithSelectedCandidate
        ) {
            // Drive `claim_fut` with a live Tokio waker past adopting
            // `second_slot` until its foreground `release_deferred_lagging`
            // query blocks in Postgres on our `FOR UPDATE` row lock.
            let blocker_pid: i32 = {
                let mut guard = held_lock_tx.lock().await;
                let tx = guard
                    .as_mut()
                    .expect("DuringDeferredReleaseWithSelectedCandidate holds row lock tx");
                sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
                    .fetch_one(&mut **tx)
                    .await?
            };
            tokio::time::timeout(Duration::from_secs(2), async {
                let wait_blocked = async {
                    loop {
                        let blocked: bool = sqlx::query_scalar(sql!(
                            "SELECT EXISTS(
                                 SELECT 1
                                   FROM pg_stat_activity
                                  WHERE datid = (SELECT oid FROM pg_database WHERE datname = current_database())
                                    AND pid <> $1
                                    AND $1 = ANY(pg_blocking_pids(pid))
                             )"
                        ))
                        .bind(blocker_pid)
                        .fetch_one(&observer_pool)
                        .await
                        .expect("query pg_stat_activity");
                        if blocked {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                };
                tokio::select! {
                    early = &mut claim_fut => {
                        panic!(
                            "claim_fut must stay blocked on head slot row lock: {early:?}"
                        );
                    }
                    () = wait_blocked => {}
                }
            })
            .await
            .map_err(|_| "release_deferred_lagging never blocked on head slot row lock")?;
        }
        // Dropping `claim_fut` here cancels `claim_pooled_execution` while claims are held.
    }

    if let Some(tx) = held_lock_tx.lock().await.take() {
        tx.rollback().await?;
    }
    harness.substrate.task_tracker.close();
    tokio::time::timeout(
        Duration::from_secs(2),
        harness.substrate.task_tracker.wait(),
    )
    .await
    .map_err(|_| "background pool-claim cancellation release timed out")?;

    for slot_id in [Some(harness.slot_id), middle_slot_id, Some(second_slot.id)]
        .into_iter()
        .flatten()
    {
        let row: (String, Option<uuid::Uuid>) = sqlx::query_as(sql!(
            "SELECT state, claim_id
               FROM kubernetes_pool_slots
              WHERE id = $1"
        ))
        .bind(slot_id)
        .fetch_one(&harness.db.pool)
        .await?;
        assert_eq!(
            row,
            ("ready".to_string(), None),
            "slot {slot_id} must be released back to ready on cancellation"
        );
    }
    let rotated_past_old_ready_at: bool = sqlx::query_scalar(sql!(
        "SELECT ready_at > NOW() - INTERVAL '3 seconds'
           FROM kubernetes_pool_slots
          WHERE id = $1"
    ))
    .bind(harness.slot_id)
    .fetch_one(&harness.db.pool)
    .await?;
    assert!(
        rotated_past_old_ready_at,
        "cancelled deferred-lagging slot release must still rotate ready_at"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn resolve_pod_ip_for_readiness_poll_bypasses_cached_pending_pod_after_reflector_wait()
-> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    insert_test_sandbox_row(&db.pool, sandbox_id, "creating").await?;
    insert_k8s_execution(&db.pool, sandbox_id, 1, POD_NAME, "uid-1", None, true).await?;

    let cached_pending = test_pod(POD_NAME, "uid-1", sandbox_id, "Pending", None, None);
    let running_uncached = test_pod(
        POD_NAME,
        "uid-1",
        sandbox_id,
        "Running",
        Some(TEST_POD_IP),
        None,
    );
    let (client, log) = scripted_kube_client(move |req| {
        if req.method == Method::GET && req.path == pod_path(POD_NAME) {
            pod_reply(&running_uncached)
        } else {
            kube_status(StatusCode::BAD_REQUEST, "BadRequest")
        }
    });
    let (mut substrate, _feed) =
        substrate_with_feed_and_client(db.pool.clone(), vec![cached_pending], client);
    substrate.budgets.reflector_wait = Duration::from_millis(20);
    let target = PodProxyWaitTarget {
        pod_name: POD_NAME,
        pod_uid: Some("uid-1"),
        generation: 1,
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);

    // Pre-watch readiness check trusts the healthy reflector's `Pending` entry
    // without issuing a `GET`.
    assert_eq!(
        substrate
            .resolve_pod_ip_for_readiness(sandbox_id, &target, deadline)
            .await?,
        None
    );
    assert!(
        requests_matching(&log, &Method::GET).is_empty(),
        "pre-watch readiness check must trust healthy cached Pending pod without GET"
    );

    // Post-watch fallback polling (`SettledOnly`) waits `reflector_wait` and
    // falls through to a bounded `GET` when `pod_store` still holds `Pending`.
    let (ip, _) = substrate
        .resolve_pod_ip_for_readiness_poll(sandbox_id, &target, deadline)
        .await?
        .expect("fallback poll must reach uncached GET when cached pod stays Pending");
    assert_eq!(ip.to_string(), TEST_POD_IP);
    assert_eq!(requests_matching(&log, &Method::GET).len(), 1);
    Ok(())
}

/// Immediate terminal cache invalidation (`cache_settled`) on the oldest warm
/// slot must NOT consume the single `reflector_wait` allowance, so the next
/// lagging `Pending` warm slot still waits for its `Running` reflector event.
#[tokio::test(flavor = "current_thread")]
async fn terminal_cached_warm_slot_preserves_reflector_wait_allowance_for_second_slot() -> TestResult
{
    let mut harness = WarmSlotHarness::new("Failed", None, |_| {
        kube_status(StatusCode::BAD_REQUEST, "UnexpectedUncachedGet")
    })
    .await?;
    harness.substrate.budgets.reflector_wait = Duration::from_secs(2);
    let mut feed = harness.feed.take().unwrap();

    let store = WarmPoolStore::new(pplx_space_postgres_pool::Db::from(harness.db.pool.clone()));
    let second_sandbox_id = SandboxId::new();
    let second_pod_name = "space-sbx-pool-after-terminal-g1";
    let second_slot = store
        .insert_warming_slot(NewPoolSlot {
            config_id: harness.config_id,
            template_release_id: harness.release_id,
            reserved_sandbox_id: second_sandbox_id,
            template_name: &TemplateName::parse("seed")?,
            content_hash: ContentHash::new(Digest::sha256([0x55; 32])),
            vcpu: VcpuCount::try_from_u32(2)?,
            memory: MemorySize::mib(1024)?,
            pod_name: second_pod_name,
            pod_namespace: "space",
        })
        .await?;
    store
        .mark_slot_ready(
            second_slot.id,
            "pool-pod-uid-after-terminal",
            "10.244.0.91",
            WORKER_NODE,
        )
        .await?;
    sqlx::query(sql!(
        "UPDATE kubernetes_pool_slots
            SET ready_at = NOW() - INTERVAL '5 seconds'
          WHERE id = $1"
    ))
    .bind(harness.slot_id)
    .execute(&harness.db.pool)
    .await?;
    feed.apply(test_pod(
        second_pod_name,
        "pool-pod-uid-after-terminal",
        second_sandbox_id,
        "Pending",
        None,
        Some(WORKER_NODE),
    ));

    let req = harness.request();
    let claim_fut = harness.substrate.claim_pooled_execution(&req);
    let catch_up = async move {
        feed.wait_for_subscriber().await;
        feed.apply(test_pod(
            second_pod_name,
            "pool-pod-uid-after-terminal",
            second_sandbox_id,
            "Running",
            Some("10.244.0.91"),
            Some(WORKER_NODE),
        ));
    };
    let (attempt, ()) = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(claim_fut, catch_up)
    })
    .await
    .map_err(|_| "second slot never entered reflector_wait after terminal cache hit")?;
    let claimed = attempt?
        .claim
        .expect("second slot must adopt via preserved reflector_wait");
    assert_eq!(claimed.pool_slot_id, Some(second_slot.id));
    assert_eq!(
        harness.slot_state().await?,
        ("claimed".to_string(), None),
        "terminal head slot must be invalidated"
    );
    assert_eq!(requests_matching(&harness.log, &Method::GET).len(), 0);
    Ok(())
}

/// If the active execution row advances to a new generation (or transitions to
/// `suspended`) while `resolve_reachable_pod_ip` is fetching the previous
/// generation's pod, the post-verification row re-check must drop the stale
/// address and return `Ok(None)`.
#[tokio::test(flavor = "current_thread")]
async fn resolve_reachable_pod_ip_drops_address_when_execution_supersedes_during_pod_get()
-> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    insert_test_sandbox_row(&db.pool, sandbox_id, "started").await?;
    insert_k8s_execution(
        &db.pool,
        sandbox_id,
        1,
        POD_NAME,
        "uid-gen-1",
        Some(TEST_POD_IP),
        true,
    )
    .await?;
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET k8s_node_name = $2
          WHERE sandbox_id = $1 AND generation = 1"
    ))
    .bind(sandbox_id)
    .bind(WORKER_NODE)
    .execute(&db.pool)
    .await?;

    let pool_for_get = db.pool.clone();
    let running_gen1 = test_pod(
        POD_NAME,
        "uid-gen-1",
        sandbox_id,
        "Running",
        Some(TEST_POD_IP),
        Some(WORKER_NODE),
    );
    let (client, log) =
        crate::controllers::substrate::kubernetes::scripted_test_doubles::scripted_kube_client_async(
            move |req| {
                let pool = pool_for_get.clone();
                let running_gen1 = running_gen1.clone();
                async move {
                    if req.method == Method::GET && req.path == pod_path(POD_NAME) {
                        sqlx::query(sql!(
                            "UPDATE sandbox_k8s_executions
                                SET active = FALSE, state = 'forgotten'
                              WHERE sandbox_id = $1 AND generation = 1"
                        ))
                        .bind(sandbox_id)
                        .execute(&pool)
                        .await
                        .expect("retire generation 1 mid-lookup");
                        insert_k8s_execution(
                            &pool,
                            sandbox_id,
                            2,
                            "space-sbx-read-g2",
                            "uid-gen-2",
                            None,
                            true,
                        )
                        .await
                        .expect("insert generation 2 mid-lookup");
                        return pod_reply(&running_gen1);
                    }
                    kube_status(StatusCode::BAD_REQUEST, "BadRequest")
                }
            },
        );
    let worker_node_obj = test_node(
        WORKER_NODE,
        &format!("{WORKER_NODE}-uid"),
        Some("127.0.0.1"),
    );
    let cached_gen1 = test_pod(
        POD_NAME,
        "uid-gen-1",
        sandbox_id,
        "Running",
        Some(TEST_POD_IP),
        Some(WORKER_NODE),
    );
    let cached_substrate = substrate_with_inventory_caches_and_pool(
        vec![cached_gen1],
        vec![worker_node_obj.clone()],
        db.pool.clone(),
    );
    let expired_cached = cached_substrate
        .resolve_pod_ip_for_readiness(
            sandbox_id,
            &PodProxyWaitTarget {
                pod_name: POD_NAME,
                pod_uid: Some("uid-gen-1"),
                generation: 1,
            },
            Instant::now(),
        )
        .await?;
    assert_eq!(
        expired_cached, None,
        "already-expired readiness_deadline must short-circuit before returning a cached pod IP"
    );

    let mut substrate = substrate_with_inventory_caches_and_pool(
        Vec::new(),
        vec![worker_node_obj],
        db.pool.clone(),
    );
    substrate.k8s.client = client;
    substrate.budgets.reflector_wait = Duration::ZERO;

    let resolved = substrate.resolve_reachable_pod_ip(sandbox_id).await?;
    assert_eq!(
        requests_matching(&log, &Method::GET).len(),
        1,
        "seeded generation-1 pod_ip and node_name must reach the bounded pod GET"
    );
    let active_generation: i64 = sqlx::query_scalar(sql!(
        "SELECT generation FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active"
    ))
    .bind(sandbox_id)
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(active_generation, 2);
    assert_eq!(
        resolved, None,
        "superseded generation's published pod IP must not be returned after mid-lookup generation advance"
    );
    Ok(())
}

/// When `k8s_blocking_delete_sandbox_pod_if_uid` observes `ReflectorAbsence::Confirmed`
/// near `deadline` (e.g. a terminal pod drops out of the filtered reflector at `9s`
/// against a `10s` blocking-delete budget) and the post-confirm fallback `GET`
/// runs past `deadline` (`2s` -> `t = 11s >= 10s`), it must return `TimedOut`
/// directly instead of issuing a second `2s` deadline `GET` (`4s` overrun).
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn blocking_delete_confirmed_absence_at_deadline_runs_at_most_one_fallback_get() -> TestResult
{
    let pool = sqlx::postgres::PgPoolOptions::new().connect_lazy("postgres://localhost/unused")?;
    let pod_name = "space-sbx-blocking-del-cap-g1";
    let pod_uid_str = "blocking-del-cap-uid";
    let pod_uid = pplx_space_k8s_ids::PodUid::parse(pod_uid_str)?;
    let sandbox_id = SandboxId::new();
    let pod = test_pod(
        pod_name,
        pod_uid_str,
        sandbox_id,
        "Running",
        Some("127.0.0.1"),
        Some(WORKER_NODE),
    );
    let expected_path = pod_path(pod_name);
    let get_calls = Arc::new(AtomicUsize::new(0));
    let get_calls_cl = Arc::clone(&get_calls);
    let get_entered = Arc::new(tokio::sync::Notify::new());
    let get_entered_cl = Arc::clone(&get_entered);
    let (client, _log) = scripted_kube_client(move |req| match (&req.method, req.path.as_str()) {
        (&Method::DELETE, p) if p == expected_path => kube_status(StatusCode::OK, "Success"),
        (&Method::GET, p) if p == expected_path => {
            get_calls_cl.fetch_add(1, Ordering::AcqRel);
            get_entered_cl.notify_waiters();
            crate::controllers::substrate::kubernetes::scripted_test_doubles::KubeReply::Hang
        }
        _ => kube_status(StatusCode::BAD_REQUEST, "BadRequest"),
    });

    let (mut substrate, mut feed) = substrate_with_feed_and_client(pool, vec![pod.clone()], client);
    substrate.k8s.k8s_blocking_delete_timeout = Duration::from_secs(10);

    let started = Instant::now();
    let mut del_fut =
        std::pin::pin!(substrate.k8s_blocking_delete_sandbox_pod_if_uid(pod_name, &pod_uid));
    tokio::select! {
        biased;
        res = &mut del_fut => panic!("blocking delete settled before reflector wait: {res:?}"),
        () = feed.wait_for_subscriber() => {}
    }

    // Advance 9s (inside the 10s budget), then simulate reflector removal so
    // `wait_for_pod_absence` returns `ReflectorAbsence::Confirmed` at `t = 9s`.
    tokio::time::advance(Duration::from_secs(9)).await;
    assert!(futures_util::poll!(&mut del_fut).is_pending());
    let mut first_get = std::pin::pin!(get_entered.notified());
    first_get.as_mut().enable();
    feed.delete(pod);
    tokio::select! {
        biased;
        res = &mut del_fut => panic!("blocking delete settled while fallback GET hung: {res:?}"),
        () = &mut first_get => {}
    }
    assert_eq!(get_calls.load(Ordering::Acquire), 1);

    // The single 2s post-confirm fallback GET times out at `t = 11s` (`>= 10s`
    // deadline). `k8s_blocking_delete_sandbox_pod_if_uid` must settle immediately
    // as `TimedOut` without issuing a second 2s deadline GET.
    tokio::time::advance(Duration::from_millis(2_050)).await;
    let outcome = tokio::time::timeout(Duration::from_millis(50), &mut del_fut)
        .await
        .map_err(|_| "blocking delete issued a second 2s fallback GET past deadline")??;
    assert_eq!(
        outcome,
        crate::controllers::substrate::kubernetes::K8sBlockingDeleteOutcome::TimedOut
    );
    assert_eq!(
        get_calls.load(Ordering::Acquire),
        1,
        "post-deadline confirmed-absence fallback must issue at most 1 uncached GET"
    );
    assert!(
        started.elapsed() < Duration::from_millis(12_000),
        "overrun past 10s blocking-delete deadline must stay bounded to one 2s GET, got {:?}",
        started.elapsed()
    );

    // Same-name replacement pod observed by the post-delete confirmation GET
    // must surface as `PreconditionFailed` on public blocking-delete helpers so
    // callers (`suspend`, redrive) do not treat `pod_name` as vacant.
    let replacement = test_pod(
        pod_name,
        "replacement-pod-uid",
        sandbox_id,
        "Running",
        Some("127.0.0.1"),
        Some(WORKER_NODE),
    );
    let expected_path_rep = pod_path(pod_name);
    let (rep_client, _rep_log) =
        scripted_kube_client(move |req| match (&req.method, req.path.as_str()) {
            (&Method::DELETE, p) if p == expected_path_rep => {
                kube_status(StatusCode::OK, "Success")
            }
            (&Method::GET, p) if p == expected_path_rep => pod_reply(&replacement),
            _ => kube_status(StatusCode::BAD_REQUEST, "BadRequest"),
        });
    let mut rep_substrate = substrate_with_store_and_client(
        sqlx::postgres::PgPoolOptions::new().connect_lazy("postgres://localhost/unused")?,
        rep_client,
    );
    rep_substrate.k8s.k8s_blocking_delete_timeout = Duration::from_millis(50);
    let replaced_outcome = rep_substrate
        .k8s_blocking_delete_sandbox_pod_if_uid(pod_name, &pod_uid)
        .await?;
    assert_eq!(
        replaced_outcome,
        crate::controllers::substrate::kubernetes::K8sBlockingDeleteOutcome::PreconditionFailed,
        "same-name replacement pod observed after DELETE must report PreconditionFailed to public callers"
    );
    Ok(())
}
