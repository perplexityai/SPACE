//! Node-refusal characterization tests for `create_execution` and `wait_for_pod_ip_assignment`.

use std::sync::OnceLock;

use super::super::super::test_fixtures::query_field_selectors;
use super::*;

// ── node refusal ────────────────────────────────────────────────────────────

const EVENTS_PATH: &str = "/api/v1/namespaces/space/events";

/// Kubelet's event for a sandbox whose disk is smaller than its template's
/// rootfs, as the shim and node-manager word it.
const INVALID_DISK_REFUSAL: &str = "Failed to create pod sandbox: rpc error: code = \
    InvalidArgument desc = failed to start sandbox \"0123\": failed to create containerd task: \
    failed to create shim task: sbx-manager Wake [space-err=InvalidArgument]: prepare sandbox \
    failed: code: 'Client specified an invalid argument', message: \"rootfs_size_mb=300 is \
    smaller than cloned rootfs size 451 MiB\"";

/// A refusal another attempt can get past.
const RETRYABLE_REFUSAL: &str = "Failed to create pod sandbox: rpc error: code = Unavailable \
    desc = failed to create shim task: sbx-manager Wake [space-err=Unavailable]: node-manager \
    is restarting";

const MEMORY_REFUSAL: &str = "Failed to create pod sandbox: rpc error: code = ResourceExhausted \
    desc = sbx-manager Wake [space-err=ResourceExhausted]: network allocate failed: \
    node memory admission refused: insufficient node memory";
const QUEUE_REFUSAL: &str = "Failed to create pod sandbox: rpc error: code = ResourceExhausted \
    desc = sbx-manager Wake [space-err=ResourceExhausted]: lifecycle queue full";

/// What the node records for the create's pod sandbox, and how the apiserver
/// answers the create's watch of those events.
#[derive(Debug, Clone, Copy, PartialEq)]
enum NodeRefusal {
    /// The node refuses the request as invalid.
    Invalid,
    /// The node refuses for a reason another attempt can get past.
    Retryable,
    /// The node refuses the request as invalid, and the apiserver throttles
    /// the first watch of the pod's events.
    InvalidAfterThrottledWatch,
    /// A memory refusal is already recorded when readiness begins, while
    /// kubelet has already assigned the pod an IP on a healthy worker: the
    /// assigned IP wins over the stale refusal.
    MemoryAfterPodIpAssigned,
    Memory,
    MemoryWithFlagOff,
    MemoryWithFlagUnset,
    QueueFull,
}

/// Invalid requests and opt-in memory refusals fail with the node's reason,
/// delete the pod and retire its execution, unless kubelet has already assigned
/// the pod an IP (`InvalidArgument` defers only to a reflector-cached IP so an
/// invalid request never waits on Postgres or an uncached Pod `GET`, whereas
/// pre-recorded `MemoryAdmission` checks `resolve_pod_ip_for_readiness`). Other
/// refusals leave kubelet to retry until the readiness deadline. Events come
/// from the process's one reason-filtered watch, including after the apiserver
/// throttles it, and the create reads none of its own. Same-poll lookup-error,
/// expired-deadline, and stalled-lookup arbitration in
/// `wait_for_pod_ip_assignment` are pinned by
/// `pod_ip_wait_arbitrates_refusal_boundaries`.
#[rstest::rstest]
#[case::invalid_request_fails_the_create(NodeRefusal::Invalid)]
#[case::other_refusals_wait_for_the_deadline(NodeRefusal::Retryable)]
#[case::a_throttled_watch_is_watched_again(NodeRefusal::InvalidAfterThrottledWatch)]
#[case::assigned_pod_ip_beats_prerecorded_refusal(NodeRefusal::MemoryAfterPodIpAssigned)]
#[case::memory_refusal_is_retryable(NodeRefusal::Memory)]
#[case::memory_refusal_waits_with_flag_off(NodeRefusal::MemoryWithFlagOff)]
#[case::memory_refusal_waits_by_default(NodeRefusal::MemoryWithFlagUnset)]
#[case::queue_full_keeps_kubelet_retry(NodeRefusal::QueueFull)]
#[tokio::test(flavor = "current_thread")]
async fn create_handles_node_refusal(#[case] refusal: NodeRefusal) -> TestResult {
    let enabled = if matches!(
        refusal,
        NodeRefusal::Invalid | NodeRefusal::MemoryWithFlagOff
    ) {
        "false"
    } else {
        "true"
    };
    if !pplx_space_node_api_sim::enter_sim_worker_process_with_owned_token_files_and(&[(
        "SPACE_CREATE_FAIL_FAST_ON_NODE_REJECTION",
        (refusal != NodeRefusal::MemoryWithFlagUnset).then(|| std::ffi::OsStr::new(enabled)),
    )]) {
        return Ok(());
    }
    let pod_has_ip = refusal == NodeRefusal::MemoryAfterPodIpAssigned;
    let fails_fast = matches!(
        refusal,
        NodeRefusal::Invalid | NodeRefusal::InvalidAfterThrottledWatch | NodeRefusal::Memory
    );
    let message = match refusal {
        NodeRefusal::Invalid | NodeRefusal::InvalidAfterThrottledWatch => INVALID_DISK_REFUSAL,
        NodeRefusal::Memory
        | NodeRefusal::MemoryAfterPodIpAssigned
        | NodeRefusal::MemoryWithFlagOff
        | NodeRefusal::MemoryWithFlagUnset => MEMORY_REFUSAL,
        NodeRefusal::QueueFull => QUEUE_REFUSAL,
        NodeRefusal::Retryable => RETRYABLE_REFUSAL,
    };
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "creating").await?;
    let worker = if pod_has_ip {
        start_scripted_worker(ScriptedWorkerConfig::new([])).await?
    } else {
        start_scripted_worker(ScriptedWorkerConfig::new([(
            SPACED_WAIT_READY,
            ScriptedReply::Hang,
        )]))
        .await?
    };

    let release_on_pod_get = matches!(
        refusal,
        NodeRefusal::Invalid | NodeRefusal::Memory | NodeRefusal::MemoryWithFlagOff
    );
    let expects_recorded_memory_refusal = matches!(
        refusal,
        NodeRefusal::MemoryAfterPodIpAssigned
            | NodeRefusal::MemoryWithFlagOff
            | NodeRefusal::MemoryWithFlagUnset
    );
    let pod_name: Arc<Mutex<Option<String>>> = Arc::default();
    let post_returned_at: Arc<Mutex<Option<Instant>>> = Arc::default();
    let pod_gets = Arc::new(AtomicUsize::new(0));
    let release_refusal = Arc::new(tokio::sync::Notify::new());
    let refusal_released = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let rejections: Arc<
        OnceLock<super::super::super::pod_sandbox_rejections::PodSandboxRejections>,
    > = Arc::default();
    let sentinel: Arc<Mutex<Option<super::super::super::pod_sandbox_rejections::RejectionWait>>> =
        Arc::default();
    let sentinel_observed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let sentinel_notify = Arc::new(tokio::sync::Notify::new());
    let pod_get_observed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let pod_get_notify = Arc::new(tokio::sync::Notify::new());
    let event_watches = Arc::new(AtomicUsize::new(0));
    let reply_pod_name = Arc::clone(&pod_name);
    let reply_post_returned_at = Arc::clone(&post_returned_at);
    let reply_pod_gets = Arc::clone(&pod_gets);
    let reply_release_refusal = Arc::clone(&release_refusal);
    let reply_refusal_released = Arc::clone(&refusal_released);
    let reply_rejections = Arc::clone(&rejections);
    let reply_sentinel = Arc::clone(&sentinel);
    let reply_sentinel_observed = Arc::clone(&sentinel_observed);
    let reply_sentinel_notify = Arc::clone(&sentinel_notify);
    let reply_pod_get_observed = Arc::clone(&pod_get_observed);
    let reply_pod_get_notify = Arc::clone(&pod_get_notify);
    let reply_event_watches = Arc::clone(&event_watches);
    let (client, log) = scripted_kube_client_async(move |request| {
        let pod_name = Arc::clone(&reply_pod_name);
        let post_returned_at = Arc::clone(&reply_post_returned_at);
        let pod_gets = Arc::clone(&reply_pod_gets);
        let release_refusal = Arc::clone(&reply_release_refusal);
        let refusal_released = Arc::clone(&reply_refusal_released);
        let rejections = Arc::clone(&reply_rejections);
        let sentinel = Arc::clone(&reply_sentinel);
        let sentinel_observed = Arc::clone(&reply_sentinel_observed);
        let sentinel_notify = Arc::clone(&reply_sentinel_notify);
        let pod_get_observed = Arc::clone(&reply_pod_get_observed);
        let pod_get_notify = Arc::clone(&reply_pod_get_notify);
        let event_watches = Arc::clone(&reply_event_watches);
        async move {
            let name = pod_name.lock().unwrap().clone();
            let pending_pod = |name: &str| {
                pod_reply(&sandbox_pod(
                    name,
                    &format!("{name}-uid"),
                    sandbox_id,
                    1,
                    "Pending",
                    None,
                ))
            };
            let pod_state = |name: &str| {
                if pod_has_ip {
                    pod_reply(&running_pod(name, sandbox_id, Some(WORKER_NODE)))
                } else {
                    pending_pod(name)
                }
            };
            let observe_released_refusal = |name: &str| {
                let refusal_released = Arc::clone(&refusal_released);
                let release_refusal = Arc::clone(&release_refusal);
                let rejections = Arc::clone(&rejections);
                let sentinel = Arc::clone(&sentinel);
                let sentinel_observed = Arc::clone(&sentinel_observed);
                let sentinel_notify = Arc::clone(&sentinel_notify);
                let target_uid = format!("{name}-uid");
                async move {
                    refusal_released.store(true, Ordering::SeqCst);
                    release_refusal.notify_waiters();
                    let wait = sentinel.lock().unwrap().take();
                    if let Some(wait) = wait {
                        let _ = wait.refused(false).await;
                        if expects_recorded_memory_refusal {
                            let recorded = rejections
                                .get()
                                .expect("rejection watch initialized before create")
                                .register(&target_uid)
                                .recorded(true);
                            if !matches!(
                                &recorded,
                                Some(SubstrateError::Unavailable { message })
                                    if message.contains("node memory admission refused")
                            ) {
                                return Err(kube_status(
                                    StatusCode::INTERNAL_SERVER_ERROR,
                                    &format!(
                                        "expected recorded memory refusal for {target_uid}, got {recorded:?}"
                                    ),
                                ));
                            }
                        }
                        sentinel_observed.store(true, Ordering::SeqCst);
                        sentinel_notify.notify_waiters();
                    }
                    Ok(())
                }
            };
            match request.method {
                Method::POST if request.path == PODS_PATH => {
                    let name = requested_pod_name(&request);
                    *pod_name.lock().unwrap() = Some(name.clone());
                    if !release_on_pod_get && let Err(reply) = observe_released_refusal(&name).await
                    {
                        return reply;
                    }
                    *post_returned_at.lock().unwrap() = Some(Instant::now());
                    pending_pod(&name)
                }
                Method::GET if name.as_deref().map(pod_path).as_ref() == Some(&request.path) => {
                    let name = name.as_deref().expect("the pod was created");
                    pod_get_observed.store(true, Ordering::SeqCst);
                    pod_get_notify.notify_waiters();
                    if release_on_pod_get && pod_gets.fetch_add(1, Ordering::SeqCst) == 0 {
                        if let Err(reply) = observe_released_refusal(name).await {
                            return reply;
                        }
                        KubeReply::Hang
                    } else {
                        pod_state(name)
                    }
                }
                Method::GET if request.path == EVENTS_PATH => {
                    let reason_only_selector = query_field_selectors(request.query.as_deref())
                        .as_slice()
                        == ["reason=FailedCreatePodSandBox"];
                    let watching = request
                        .query
                        .as_deref()
                        .is_some_and(|query| query.contains("watch=true"));
                    if !watching {
                        return KubeReply::Json(
                            StatusCode::OK,
                            serde_json::json!({
                                "apiVersion": "v1",
                                "kind": "EventList",
                                "metadata": { "resourceVersion": "1" },
                                "items": [],
                            }),
                        );
                    }
                    // Real Kubernetes excludes `Warning` Events when an extra
                    // predicate (such as `type=Normal`) narrows the selector.
                    if !reason_only_selector {
                        return KubeReply::Hang;
                    }
                    let watch = event_watches.fetch_add(1, Ordering::SeqCst);
                    if refusal == NodeRefusal::InvalidAfterThrottledWatch && watch == 0 {
                        return kube_status(StatusCode::TOO_MANY_REQUESTS, "TooManyRequests");
                    }
                    let first_refusal_watch =
                        usize::from(refusal == NodeRefusal::InvalidAfterThrottledWatch);
                    if watch > first_refusal_watch {
                        return KubeReply::Hang;
                    }
                    // The watch opened before the create: the node's refusal
                    // arrives once the target phase releases it, followed by a
                    // sentinel event so non-fail-fast and pre-recorded cases
                    // confirm the tracker processed the pod's event in stream
                    // order.
                    let name = loop {
                        let notified = release_refusal.notified();
                        tokio::pin!(notified);
                        notified.as_mut().enable();
                        if refusal_released.load(Ordering::SeqCst)
                            && let Some(name) = pod_name.lock().unwrap().clone()
                        {
                            break name;
                        }
                        notified.await;
                    };
                    KubeReply::WatchEvents(vec![
                        serde_json::json!({
                            "type": "ADDED",
                            "object": {
                                "apiVersion": "v1",
                                "kind": "Event",
                                "metadata": {
                                    "name": format!("{name}.1"),
                                    "namespace": "space",
                                    "resourceVersion": "2",
                                },
                                "involvedObject": {
                                    "kind": "Pod",
                                    "name": name,
                                    "uid": format!("{name}-uid"),
                                },
                                "reason": "FailedCreatePodSandBox",
                                "message": message,
                                "type": "Warning",
                            },
                        }),
                        serde_json::json!({
                            "type": "ADDED",
                            "object": {
                                "apiVersion": "v1",
                                "kind": "Event",
                                "metadata": {
                                    "name": "sentinel.1",
                                    "namespace": "space",
                                    "resourceVersion": "3",
                                },
                                "involvedObject": {
                                    "kind": "Pod",
                                    "name": "sentinel",
                                    "uid": "sentinel-uid",
                                },
                                "reason": "FailedCreatePodSandBox",
                                "message": INVALID_DISK_REFUSAL,
                                "type": "Warning",
                            },
                        }),
                    ])
                }
                Method::DELETE if name.as_deref().map(pod_path).as_ref() == Some(&request.path) => {
                    kube_status(StatusCode::OK, "Success")
                }
                _ => kube_status(StatusCode::BAD_REQUEST, "BadRequest"),
            }
        }
    });
    let mut substrate =
        substrate_on(db.pool.clone(), client, &worker).with_pod_sandbox_rejection_watch();
    assert!(
        substrate.task_tracker.is_empty(),
        "the shared refusal watch runs on its own handle-scoped tracker"
    );
    if refusal == NodeRefusal::Invalid {
        // `run_with` cancels `shutdown_token` at SIGTERM before draining
        // in-flight HTTP creates; the refusal watch stays live until the
        // substrate drops.
        substrate.shutdown_token.cancel();
        tokio::task::yield_now().await;
    }
    let _ = rejections.set(substrate.pod_sandbox_rejections.detached_handle());
    if !fails_fast || pod_has_ip {
        *sentinel.lock().unwrap() = Some(substrate.pod_sandbox_rejections.register("sentinel-uid"));
    }
    let readiness_timeout = Duration::from_secs(60);
    substrate.k8s.create_data_plane_ready_timeout = readiness_timeout;
    // Keep readiness budgets well above wall-clock scheduling jitter; non-fail-fast
    // cases advance Tokio's clock only after the sentinel confirms the refusal was
    // observed while the create waited.
    substrate.budgets = phase_ending_budgets(substrate.budgets);
    substrate.budgets.readiness_pod_get = Duration::from_secs(10);
    let inputs = CreateInputs::new();
    let template_ref = inputs.template_ref();

    let started = Instant::now();
    let create_fut = substrate.create_execution(inputs.create_request(sandbox_id, &template_ref));
    tokio::pin!(create_fut);
    let outcome = if !fails_fast && !pod_has_ip {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let notified = sentinel_notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if sentinel_observed.load(Ordering::SeqCst) {
                    break Ok::<(), String>(());
                }
                tokio::select! {
                    res = &mut create_fut => {
                        break Err(format!(
                            "create settled before the refusal sentinel was observed: {:?}",
                            res.err()
                        ));
                    }
                    () = &mut notified => {}
                }
            }
        })
        .await
        .map_err(|_| "refusal sentinel must be observed while create waits")??;
        if expects_recorded_memory_refusal {
            let name = pod_name
                .lock()
                .unwrap()
                .clone()
                .expect("the pod was created before releasing the refusal");
            let recorded = substrate
                .pod_sandbox_rejections
                .register(&format!("{name}-uid"))
                .recorded(true);
            assert!(
                matches!(
                    &recorded,
                    Some(SubstrateError::Unavailable { message })
                        if message.contains("node memory admission refused")
                ),
                "target pod must have its memory refusal recorded before readiness proceeds: {recorded:?}"
            );
        }
        if release_on_pod_get {
            let during_pod_get =
                std::future::poll_fn(|cx| std::task::Poll::Ready(create_fut.as_mut().poll(cx)))
                    .await;
            if let std::task::Poll::Ready(res) = during_pod_get {
                return Err(format!(
                    "non-fail-fast refusal must not end the create during the initial pod GET: {:?}",
                    res.err()
                )
                .into());
            }
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(11)).await;
            tokio::time::resume();
        }
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let notified = pod_get_notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if pod_get_observed.load(Ordering::SeqCst) {
                    break Ok::<(), String>(());
                }
                tokio::select! {
                    res = &mut create_fut => {
                        break Err(format!(
                            "create settled before entering the pod readiness wait: {:?}",
                            res.err()
                        ));
                    }
                    () = &mut notified => {}
                }
            }
        })
        .await
        .map_err(|_| "non-fail-fast create must enter the pod readiness wait")??;
        let during_wait =
            std::future::poll_fn(|cx| std::task::Poll::Ready(create_fut.as_mut().poll(cx))).await;
        if let std::task::Poll::Ready(res) = during_wait {
            return Err(format!(
                "non-fail-fast refusal must keep waiting in pod readiness: {:?}",
                res.err()
            )
            .into());
        }
        let post_at = post_returned_at
            .lock()
            .unwrap()
            .expect("the pod was created before entering the readiness watch");
        tokio::time::pause();
        let before_deadline = post_at + readiness_timeout - Duration::from_secs(2);
        let now = Instant::now();
        assert!(
            now < before_deadline,
            "watch setup overran the {readiness_timeout:?} readiness budget"
        );
        tokio::time::advance(before_deadline - now).await;
        tokio::time::resume();
        if let Ok(res) = tokio::time::timeout(Duration::from_millis(50), &mut create_fut).await {
            return Err(format!(
                "non-fail-fast refusal settled before its {readiness_timeout:?} readiness deadline: {:?}",
                res.err()
            )
            .into());
        }
        assert!(
            requests_matching(&log, &Method::DELETE).is_empty(),
            "pod must not be torn down before its {readiness_timeout:?} readiness deadline"
        );
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(5)).await;
        tokio::time::resume();
        tokio::time::timeout(Duration::from_secs(10), &mut create_fut)
            .await
            .map_err(|_| "the create must end once its readiness deadline elapses")?
    } else {
        tokio::time::timeout(Duration::from_secs(15), &mut create_fut)
            .await
            .map_err(|_| "the create must end")?
    };
    let elapsed = started.elapsed();
    let pod_name = pod_name
        .lock()
        .unwrap()
        .clone()
        .expect("the pod was created");
    substrate.pod_sandbox_rejections.shutdown().await;
    substrate.shutdown_token.cancel();
    substrate.task_tracker.close();
    substrate.task_tracker.wait().await;
    assert!(
        requests_matching(&log, &Method::GET)
            .iter()
            .all(|request| request.path != PODS_PATH),
        "pre-IP readiness must never open a per-pod watch"
    );
    let event_reads: Vec<_> = requests_matching(&log, &Method::GET)
        .into_iter()
        .filter(|request| request.path == EVENTS_PATH)
        .collect();
    assert!(!event_reads.is_empty(), "the process watches refusals");
    for read in &event_reads {
        let query = read.query.as_deref().unwrap_or_default();
        assert_eq!(
            query_field_selectors(read.query.as_deref()),
            ["reason=FailedCreatePodSandBox"],
            "every Events read uses only the reason-filtered selector: {query}"
        );
        assert!(
            !query.contains(&pod_name) && !query.contains("involvedObject"),
            "every read is the process's watch, none the create's own: {query}"
        );
    }
    if pod_has_ip {
        let created = outcome.map_err(|err| {
            format!("an assigned pod IP must beat a pre-recorded refusal: {err:?}")
        })?;
        assert_eq!(
            created
                .binding
                .expect("cold create binds its pod")
                .execution_object_id,
            format!("{pod_name}-uid")
        );
        assert!(
            requests_matching(&log, &Method::DELETE).is_empty(),
            "a ready pod with an assigned IP must not be deleted"
        );
        assert_eq!(active_execution_count(&db.pool, sandbox_id).await?, 1);
        return Ok(());
    }
    let error = outcome.err().ok_or("the pod never got an IP")?;
    if !fails_fast {
        assert!(
            sentinel_observed.load(Ordering::SeqCst),
            "the refusal event must be observed before accepting a readiness timeout"
        );
        assert!(
            matches!(
                error,
                SubstrateError::Timeout {
                    phase: Some(WaitReadyTimeoutPhase::PodNeverReady),
                    ..
                }
            ),
            "expected the pod-IP readiness deadline (PodNeverReady), got {error:?}"
        );
        return Ok(());
    }

    match (&error, refusal) {
        (SubstrateError::Unavailable { message }, NodeRefusal::Memory) => {
            assert!(message.contains("node memory admission refused"));
        }
        (
            SubstrateError::InvalidRequest { message },
            NodeRefusal::Invalid | NodeRefusal::InvalidAfterThrottledWatch,
        ) => {
            assert!(message.contains("smaller than cloned rootfs size 451 MiB"));
        }
        _ => panic!("expected the node's refusal, got {error:?}"),
    }
    // Far inside the production readiness budget, with room for a throttled
    // watch's jittered DefaultBackoff and a loaded runner. The watch assertion
    // above, not this bound, is what rules out polling.
    assert!(
        elapsed < Duration::from_secs(5),
        "the refusal, not the readiness budget or initial pod GET timeout, ends the create: {elapsed:?}"
    );
    let deletes = requests_matching(&log, &Method::DELETE);
    let [delete] = deletes.as_slice() else {
        panic!("expected one pod delete, got {deletes:?}");
    };
    assert_eq!(delete.path, pod_path(&pod_name));
    assert_eq!(
        active_execution_count(&db.pool, sandbox_id).await?,
        0,
        "the execution must be retired"
    );
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RefusalBoundary {
    /// The initial Pod `GET` fails with a 503 on the same poll that records a
    /// refusal: `biased;` polls the lookup arm first and must still surface the
    /// recorded refusal rather than the 503 lookup error.
    LookupErrorAndRefusalReadyTogether,
    /// The pod-IP wait deadline expires on the same poll that records a
    /// refusal: `biased;` polls `timeout_at` first (`resolved = None`) and must
    /// still surface the recorded refusal rather than `Ok(None)`.
    ExpiredDeadlineAndRefusalReadyTogether,
    /// A pre-recorded memory refusal runs its IP-resolution precheck while the
    /// execution table is locked past `deadline`: `timeout_at(deadline, ...)`
    /// ends the precheck and surfaces the recorded refusal instead of stalling.
    StalledPrecheckBoundsAtDeadline,
    /// A memory refusal arrives after `wait_for_pod_ip_assignment` has already
    /// started with a cached pod IP while the execution table is locked: the
    /// lookup keeps running until `deadline` so the cached IP can still win, and
    /// then bounds at `deadline` with the recorded refusal instead of stalling.
    ConcurrentRefusalBoundsCachedIpStalledLookup,
    /// Same concurrent memory refusal while `wait_for_pod_ip_assignment` is
    /// parked on the locked execution table with a cached pod IP, except the
    /// lock releases before `deadline`: the kept in-flight resolver finishes
    /// and returns the cached pod IP rather than dropping the lookup for the
    /// refusal.
    ConcurrentRefusalLetsCachedIpWinBeforeDeadline,
}

#[rstest::rstest]
#[case::lookup_error_yields_to_recorded_refusal(
    RefusalBoundary::LookupErrorAndRefusalReadyTogether
)]
#[case::expired_deadline_yields_to_recorded_refusal(
    RefusalBoundary::ExpiredDeadlineAndRefusalReadyTogether
)]
#[case::stalled_precheck_bounds_at_deadline_and_returns_refusal(
    RefusalBoundary::StalledPrecheckBoundsAtDeadline
)]
#[case::concurrent_refusal_defers_for_cached_ip_then_bounds_at_deadline(
    RefusalBoundary::ConcurrentRefusalBoundsCachedIpStalledLookup
)]
#[case::concurrent_refusal_lets_cached_ip_win_before_deadline(
    RefusalBoundary::ConcurrentRefusalLetsCachedIpWinBeforeDeadline
)]
#[tokio::test(flavor = "current_thread")]
async fn pod_ip_wait_arbitrates_refusal_boundaries(
    #[case] boundary: RefusalBoundary,
) -> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let pod_name = "space-sbx-refusal-boundary-g1";
    let pod_uid = "space-sbx-refusal-boundary-g1-uid";
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "creating").await?;
    // The create recorded its pod: with an IP it is `running`, without one
    // `created`, waiting for the IP.
    let recorded_ip =
        (boundary == RefusalBoundary::LookupErrorAndRefusalReadyTogether).then_some("10.244.0.99");
    insert_execution(
        &db.pool,
        sandbox_id,
        ExecutionSeed {
            pod_ip: recorded_ip,
            k8s_node_name: None,
            state: if recorded_ip.is_some() {
                "running"
            } else {
                "created"
            },
            ..ExecutionSeed::running(pod_name, pod_uid)
        },
    )
    .await?;

    let make_refusal_event = |message: &str| -> k8s_openapi::api::core::v1::Event {
        serde_json::from_value(serde_json::json!({
            "apiVersion": "v1",
            "kind": "Event",
            "metadata": {
                "name": "refusal-boundary.1",
                "namespace": "space",
                "resourceVersion": "2",
            },
            "involvedObject": {
                "kind": "Pod",
                "name": pod_name,
                "uid": pod_uid,
            },
            "reason": "FailedCreatePodSandBox",
            "message": message,
            "type": "Warning",
        }))
        .expect("valid refusal Event JSON")
    };

    let cached_pods = if matches!(
        boundary,
        RefusalBoundary::ConcurrentRefusalBoundsCachedIpStalledLookup
            | RefusalBoundary::ConcurrentRefusalLetsCachedIpWinBeforeDeadline
    ) {
        vec![running_pod(pod_name, sandbox_id, Some(WORKER_NODE))]
    } else {
        Vec::new()
    };
    let mut substrate =
        substrate_with_inventory_caches_and_pool(cached_pods, vec![worker_node()], db.pool.clone());
    substrate.budgets.reflector_wait = Duration::ZERO;
    let rejections = substrate.pod_sandbox_rejections.clone();
    let wall_now = jiff::Timestamp::now();

    let pod_get_observed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let pod_get_notify = Arc::new(tokio::sync::Notify::new());
    let client = match boundary {
        RefusalBoundary::LookupErrorAndRefusalReadyTogether => {
            let rejections = rejections.clone();
            let event = make_refusal_event(INVALID_DISK_REFUSAL);
            let (client, _) = scripted_kube_client(move |request| {
                if request.method == Method::GET && request.path == pod_path(pod_name) {
                    rejections.observe(&event, wall_now, Instant::now());
                    kube_status(StatusCode::SERVICE_UNAVAILABLE, "ServiceUnavailable")
                } else {
                    kube_status(StatusCode::BAD_REQUEST, "BadRequest")
                }
            });
            client
        }
        RefusalBoundary::ExpiredDeadlineAndRefusalReadyTogether => {
            let pending = sandbox_pod(pod_name, pod_uid, sandbox_id, 1, "Pending", None);
            let observed = Arc::clone(&pod_get_observed);
            let notify = Arc::clone(&pod_get_notify);
            let (client, _) = scripted_kube_client(move |request| {
                if request.method == Method::GET && request.path == pod_path(pod_name) {
                    observed.store(true, Ordering::SeqCst);
                    notify.notify_waiters();
                    pod_reply(&pending)
                } else {
                    kube_status(StatusCode::BAD_REQUEST, "BadRequest")
                }
            });
            client
        }
        RefusalBoundary::StalledPrecheckBoundsAtDeadline
        | RefusalBoundary::ConcurrentRefusalBoundsCachedIpStalledLookup
        | RefusalBoundary::ConcurrentRefusalLetsCachedIpWinBeforeDeadline => {
            let (client, _) = scripted_kube_client(|_| KubeReply::Hang);
            client
        }
    };
    substrate.k8s.client = client;

    let mut table_lock = None;
    if matches!(
        boundary,
        RefusalBoundary::StalledPrecheckBoundsAtDeadline
            | RefusalBoundary::ConcurrentRefusalBoundsCachedIpStalledLookup
            | RefusalBoundary::ConcurrentRefusalLetsCachedIpWinBeforeDeadline
    ) {
        if boundary == RefusalBoundary::StalledPrecheckBoundsAtDeadline {
            rejections.observe(
                &make_refusal_event(MEMORY_REFUSAL),
                wall_now,
                Instant::now(),
            );
        }
        let mut tx = db.pool.begin().await?;
        sqlx::query(sql!(
            "LOCK TABLE sandbox_k8s_executions IN ACCESS EXCLUSIVE MODE"
        ))
        .execute(&mut *tx)
        .await?;
        table_lock = Some(tx);
    }

    let refusal = (
        substrate.pod_sandbox_rejections.register(pod_uid),
        matches!(
            boundary,
            RefusalBoundary::StalledPrecheckBoundsAtDeadline
                | RefusalBoundary::ConcurrentRefusalBoundsCachedIpStalledLookup
                | RefusalBoundary::ConcurrentRefusalLetsCachedIpWinBeforeDeadline
        ),
    );
    let target = super::super::super::wait_ready::PodProxyWaitTarget {
        pod_name,
        pod_uid: Some(pod_uid),
        generation: 1,
    };
    let outcome: Result<_, String> = async {
        let deadline = Instant::now() + Duration::from_secs(5);
        let wait_fut = substrate.wait_for_pod_ip_assignment(
            crate::metrics::sandbox::api::SandboxApiMetricIdentity::ecw("create"),
            sandbox_id,
            &target,
            deadline,
            Some(&refusal),
            super::super::super::wait_ready::PreIpWaitOptions::default(),
        );
        tokio::pin!(wait_fut);
        async fn assert_stalled_lookup_settles_at_deadline<F>(
            mut wait_fut: std::pin::Pin<&mut F>,
            deadline: Instant,
            label: &'static str,
        ) -> Result<F::Output, String>
        where
            F: std::future::Future,
            F::Output: std::fmt::Debug,
        {
            let margin = Duration::from_millis(50);
            tokio::time::pause();
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining <= Duration::from_secs(4) {
                tokio::time::resume();
                return Err(format!(
                    "{label} consumed too much of deadline before clock pause: {remaining:?}"
                ));
            }
            tokio::time::advance(remaining - margin).await;
            let before_deadline =
                std::future::poll_fn(|cx| std::task::Poll::Ready(wait_fut.as_mut().poll(cx))).await;
            if let std::task::Poll::Ready(res) = before_deadline {
                tokio::time::resume();
                return Err(format!(
                    "{label} must remain pending {margin:?} before deadline: {res:?}"
                ));
            }
            let timed = tokio::time::timeout(margin * 2, &mut wait_fut).await;
            let settled_at = Instant::now();
            tokio::time::resume();
            let res =
                timed.map_err(|_| format!("{label} must settle within {margin:?} after deadline"))?;
            if settled_at < deadline || settled_at > deadline + margin {
                return Err(format!(
                    "{label} settled outside [deadline, deadline + {margin:?}]: \
                     after_deadline={:?}",
                    settled_at.checked_duration_since(deadline),
                ));
            }
            Ok(res)
        }

        match boundary {
            RefusalBoundary::LookupErrorAndRefusalReadyTogether => {
                tokio::time::timeout(Duration::from_secs(2), &mut wait_fut)
                    .await
                    .map_err(|_| "lookup-error boundary must settle immediately".to_owned())
            }
            RefusalBoundary::ExpiredDeadlineAndRefusalReadyTogether => {
                tokio::time::timeout(Duration::from_secs(2), async {
                    loop {
                        let notified = pod_get_notify.notified();
                        tokio::pin!(notified);
                        notified.as_mut().enable();
                        if pod_get_observed.load(Ordering::SeqCst) {
                            break Ok(());
                        }
                        tokio::select! {
                            res = &mut wait_fut => {
                                break Err(format!(
                                    "wait finished before initial fallback pod GET: {res:?}"
                                ));
                            }
                            () = &mut notified => {}
                        }
                    }
                })
                .await
                .map_err(|_| "fallback pod GET must run before deadline".to_owned())??;
                let after_get =
                    std::future::poll_fn(|cx| std::task::Poll::Ready(wait_fut.as_mut().poll(cx)))
                        .await;
                if let std::task::Poll::Ready(res) = after_get {
                    return Err(format!(
                        "pending pod GET must keep wait parked until deadline: {res:?}"
                    ));
                }
                tokio::time::pause();
                // Drive Tokio's timer wheel strictly past `deadline` while
                // `wait_fut` stays parked so `timeout_at(deadline, raced)` is
                // already ready on the very next poll; `advance` alone only
                // bumps `Instant::now()` without firing the timer entry.
                tokio::time::sleep_until(deadline + Duration::from_millis(10)).await;
                rejections.observe(
                    &make_refusal_event(INVALID_DISK_REFUSAL),
                    wall_now,
                    Instant::now(),
                );
                let polled =
                    std::future::poll_fn(|cx| std::task::Poll::Ready(wait_fut.as_mut().poll(cx)))
                        .await;
                tokio::time::resume();
                match polled {
                    std::task::Poll::Ready(res) => Ok(res),
                    std::task::Poll::Pending => Err(
                        "expired-deadline boundary must settle on the first poll once both timeout and refusal are ready"
                            .to_owned(),
                    ),
                }
            }
            RefusalBoundary::StalledPrecheckBoundsAtDeadline => {
                if tokio::time::timeout(Duration::from_millis(15), &mut wait_fut)
                    .await
                    .is_ok()
                {
                    return Err(
                        "stalled precheck must park on the locked execution table before deadline"
                            .to_owned(),
                    );
                }
                assert_stalled_lookup_settles_at_deadline(wait_fut, deadline, "stalled precheck")
                    .await
            }
            RefusalBoundary::ConcurrentRefusalBoundsCachedIpStalledLookup
            | RefusalBoundary::ConcurrentRefusalLetsCachedIpWinBeforeDeadline => {
                if tokio::time::timeout(Duration::from_millis(15), &mut wait_fut)
                    .await
                    .is_ok()
                {
                    return Err(
                        "initial lookup must park on the locked execution table before refusal arrives"
                            .to_owned(),
                    );
                }
                rejections.observe(
                    &make_refusal_event(MEMORY_REFUSAL),
                    wall_now,
                    Instant::now(),
                );
                let immediate =
                    std::future::poll_fn(|cx| std::task::Poll::Ready(wait_fut.as_mut().poll(cx)))
                        .await;
                if let std::task::Poll::Ready(res) = immediate {
                    return Err(format!(
                        "a cached pod IP must keep the lookup running until deadline: {res:?}"
                    ));
                }
                if boundary == RefusalBoundary::ConcurrentRefusalBoundsCachedIpStalledLookup {
                    assert_stalled_lookup_settles_at_deadline(
                        wait_fut,
                        deadline,
                        "concurrent refusal",
                    )
                    .await
                } else {
                    if let Some(tx) = table_lock.take() {
                        tx.rollback()
                            .await
                            .map_err(|err| format!("failed to release table lock: {err}"))?;
                    }
                    let res = tokio::time::timeout(Duration::from_secs(2), &mut wait_fut)
                        .await
                        .map_err(|_| {
                            "kept lookup must resolve cached pod IP once table lock releases"
                                .to_owned()
                        })?;
                    if Instant::now() >= deadline {
                        return Err(
                            "cached pod IP lookup must complete before deadline".to_owned()
                        );
                    }
                    Ok(res)
                }
            }
        }
    }
    .await;
    if let Some(tx) = table_lock {
        tx.rollback().await?;
    }
    let outcome = outcome?;

    match (boundary, outcome) {
        (
            RefusalBoundary::LookupErrorAndRefusalReadyTogether
            | RefusalBoundary::ExpiredDeadlineAndRefusalReadyTogether,
            Err(SubstrateError::InvalidRequest { message }),
        ) => assert!(message.contains("smaller than cloned rootfs size 451 MiB")),
        (
            RefusalBoundary::StalledPrecheckBoundsAtDeadline
            | RefusalBoundary::ConcurrentRefusalBoundsCachedIpStalledLookup,
            Err(SubstrateError::Unavailable { message }),
        ) => assert!(message.contains("node memory admission refused")),
        (
            RefusalBoundary::ConcurrentRefusalLetsCachedIpWinBeforeDeadline,
            Ok(super::super::super::wait_ready::PodIpWaitOutcome::Assigned(
                pod_ip,
                super::super::super::support::PodIpSource::Published,
            )),
        ) => assert_eq!(pod_ip.to_string(), "127.0.0.1"),
        (_, other) => panic!("{boundary:?}: unexpected outcome {other:?}"),
    }
    Ok(())
}
