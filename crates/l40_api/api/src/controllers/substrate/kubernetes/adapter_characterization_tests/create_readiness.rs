//! `create_execution` after its pod exists: the arms that run when the
//! readiness wait fails, and a create that joins an activation already in
//! flight.
//!
//! The substrate's [`SubstrateBudgets`] are shortened so the readiness waits
//! and preserve decisions finish quickly without changing Postgres or the
//! scripted apiserver and worker.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use axum::http::{Method, StatusCode};
use futures_util::FutureExt as _;
use k8s_openapi::api::core::v1::{Node, NodeAddress, NodeStatus};
use pplx_space_accounts::NodeId;
use pplx_space_sandbox_model::{SandboxActivationAttemptId, SandboxTransitionTargetState};
use sqlx::{Postgres, Transaction};

use super::super::scripted_test_doubles::{
    CallObserver, KubeReply, KubeRequest, ScriptedReply, ScriptedWorker, ScriptedWorkerConfig,
    kube_status, pod_path, pod_reply, query_field_selectors, requests_matching,
    scripted_kube_client, scripted_kube_client_async, start_scripted_worker,
};
use super::super::tests::{insert_test_sandbox_row, substrate_with_inventory_caches_and_pool};
use super::*;

const SPACED_WAIT_READY: &str = "WorkerApi/SpacedWaitReady";
const PODS_PATH: &str = "/api/v1/namespaces/space/pods";
/// A node the apiserver names but the substrate's node cache does not hold.
const UNCACHED_NODE: &str = "node-uncached";

/// The shortened preserve decision. A preservable pod's decision is a
/// reflector miss, one apiserver GET and a node-cache lookup, all in process.
const TEST_PRESERVE_DECISION: Duration = Duration::from_millis(500);

/// Shortened create budgets over the test substrate's `base`: the inner
/// readiness phases get 300 ms and the outer budget fires 300 ms later. A
/// readiness wait parked on its placement write reaches it after the test
/// substrate's short reflector wait, well inside the outer budget.
fn test_create_budgets(base: SubstrateBudgets) -> SubstrateBudgets {
    SubstrateBudgets {
        create_ready: Duration::from_millis(600),
        create_ready_phase_margin: Duration::from_millis(300),
        preserve_decision: TEST_PRESERVE_DECISION,
        failed_create_cleanup: Duration::from_millis(350),
        ..base
    }
}

/// The production create budgets with a shortened preserve decision, for
/// cases that end on their own phase well inside the create budget.
fn phase_ending_budgets(base: SubstrateBudgets) -> SubstrateBudgets {
    SubstrateBudgets {
        create_ready: SubstrateBudgets::DEFAULT.create_ready,
        create_ready_phase_margin: SubstrateBudgets::DEFAULT.create_ready_phase_margin,
        preserve_decision: TEST_PRESERVE_DECISION,
        failed_create_cleanup: Duration::from_millis(350),
        ..base
    }
}

/// The worker node, cached with the UID and address placement records.
fn worker_node() -> Node {
    Node {
        metadata: kube::api::ObjectMeta {
            name: Some(WORKER_NODE.to_string()),
            uid: Some(format!("{WORKER_NODE}-uid")),
            ..Default::default()
        },
        status: Some(NodeStatus {
            addresses: Some(vec![NodeAddress {
                type_: "InternalIP".to_string(),
                address: "127.0.0.1".to_string(),
            }]),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn worker_node_id() -> NodeId {
    space_k8s_node_id(WORKER_NODE, SpaceNodeRole::Worker.as_str())
}

/// A substrate whose created pods are reachable on `worker`, with only
/// [`WORKER_NODE`] in its node cache.
fn substrate_on(pool: PgPool, client: Client, worker: &ScriptedWorker) -> KubernetesSubstrate {
    let mut substrate =
        substrate_with_inventory_caches_and_pool(Vec::new(), vec![worker_node()], pool);
    substrate.k8s.client = client;
    substrate.k8s.sandbox_proxy_port = worker.port;
    substrate.budgets = test_create_budgets(substrate.budgets);
    substrate
}

/// A running pod for `sandbox_id`'s first generation on `node`, at the
/// loopback address its worker listens on.
fn running_pod(pod_name: &str, sandbox_id: SandboxId, node: Option<&str>) -> Pod {
    let mut pod = sandbox_pod(
        pod_name,
        &format!("{pod_name}-uid"),
        sandbox_id,
        1,
        "Running",
        Some("127.0.0.1"),
    );
    pod.spec.as_mut().expect("sandbox pod has a spec").node_name = node.map(str::to_string);
    pod
}

fn requested_pod_name(request: &KubeRequest) -> String {
    request
        .body
        .as_ref()
        .and_then(|pod| pod.pointer("/metadata/name"))
        .and_then(serde_json::Value::as_str)
        .expect("a pod create names its pod")
        .to_string()
}

async fn active_attempt(pool: &PgPool, sandbox_id: SandboxId) -> Result<Option<Uuid>, BoxError> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT activation_attempt_id FROM sandbox_k8s_executions
          WHERE sandbox_id = $1 AND active"
    ))
    .bind(sandbox_id)
    .fetch_one(pool)
    .await?)
}

/// Verifies create IP-readiness pod `GET` bounds alongside positive watch/poll
/// readiness:
/// - `ReadyOnWatch` and `ReadyOnPoll` cover non-failing `Pending` initial `GET`s
///   that settle via the pod watch or follow-up poll without deleting the pod.
/// - `GetTimeoutBeforePhaseDeadline` (stalled `readiness_pod_get` timeouts),
///   `Throttled429`, and `Server503` verify that stalled or transiently failing
///   readiness `GET`s fail fast with retryable `SubstrateError::Unavailable`
///   and delete the carrier pod rather than stacking unbounded client `GET`s.
/// - `Server503DeleteRejected` verifies that when the cleanup pod `DELETE` also
///   fails (`503`), the error is demoted to non-retryable `SubstrateError::Failed`
///   so callers don't retry `create` and leave behind a second orphaned pod.
/// - `PhaseElapsed` verifies an outer readiness phase deadline preempting the
///   in-flight `GET` surfaces `WaitReadyTimeoutPhase::PodNeverReady`.
#[derive(Clone, Copy, PartialEq, Eq)]
enum ReadinessGetOutcome {
    ReadyOnWatch,
    ReadyOnPoll,
    StalledWatchRecoversViaBoundedPoll,
    ReplacedAfterReadiness,
    DisappearedAfterReadiness,
    MissingNodeAfterReadiness,
    PlacementDeadlineAfterReadiness,
    LostFenceAfterReadiness,
    GetTimeoutBeforePhaseDeadline,
    Throttled429,
    Server503,
    Server503DeleteRejected,
    PhaseElapsed,
    PhaseElapsedHangingCleanup,
}

#[rstest::rstest]
#[case::watch_observes_the_running_pod(ReadinessGetOutcome::ReadyOnWatch)]
#[case::polling_recovers_when_the_watch_ends(ReadinessGetOutcome::ReadyOnPoll)]
#[case::stalled_watch_recovers_via_bounded_poll(
    ReadinessGetOutcome::StalledWatchRecoversViaBoundedPoll
)]
#[case::replaced_after_readiness_fails_closed(ReadinessGetOutcome::ReplacedAfterReadiness)]
#[case::disappeared_after_readiness_cleans_up(ReadinessGetOutcome::DisappearedAfterReadiness)]
#[case::missing_node_after_readiness_cleans_up(ReadinessGetOutcome::MissingNodeAfterReadiness)]
#[case::placement_deadline_after_readiness_cleans_up(
    ReadinessGetOutcome::PlacementDeadlineAfterReadiness
)]
#[case::lost_fence_after_readiness_preserves_successor(
    ReadinessGetOutcome::LostFenceAfterReadiness
)]
#[case::get_timeout_fails_fast(ReadinessGetOutcome::GetTimeoutBeforePhaseDeadline)]
#[case::throttled_429_fails_fast(ReadinessGetOutcome::Throttled429)]
#[case::server_503_fails_fast(ReadinessGetOutcome::Server503)]
#[case::server_503_with_rejected_cleanup_is_demoted(ReadinessGetOutcome::Server503DeleteRejected)]
#[case::the_phase_deadline_preempts_the_get(ReadinessGetOutcome::PhaseElapsed)]
#[case::the_phase_deadline_bounds_hanging_cleanup_get(
    ReadinessGetOutcome::PhaseElapsedHangingCleanup
)]
#[tokio::test(flavor = "current_thread")]
async fn create_bounds_stalled_readiness_pod_gets(
    #[case] expected: ReadinessGetOutcome,
) -> TestResult {
    if !crate::test_support::enter_sim_worker_process_with_owned_token_files() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    insert_test_sandbox_row(&db.pool, sandbox_id, "creating").await?;
    let worker = start_scripted_worker(ScriptedWorkerConfig::new([])).await?;
    let pod_name = Arc::new(Mutex::new(String::new()));
    let reply_pod_name = Arc::clone(&pod_name);
    let reply_pool = db.pool.clone();
    let pod_gets = Arc::new(AtomicUsize::new(0));
    let delete_calls = Arc::new(AtomicUsize::new(0));
    let stalled_watch_senders: Arc<
        Mutex<Vec<tokio::sync::mpsc::UnboundedSender<serde_json::Value>>>,
    > = Arc::default();
    let reply_stalled_watch_senders = Arc::clone(&stalled_watch_senders);
    let placement_nodes_lock: Arc<tokio::sync::Mutex<Option<Transaction<'static, Postgres>>>> =
        Arc::default();
    let reply_placement_nodes_lock = Arc::clone(&placement_nodes_lock);
    let (hang_get_tx, mut hang_get_rx) = tokio::sync::mpsc::unbounded_channel::<()>();
    let (client, log) = scripted_kube_client_async(move |request| {
        let reply_pod_name = Arc::clone(&reply_pod_name);
        let reply_pool = reply_pool.clone();
        let pod_gets = Arc::clone(&pod_gets);
        let delete_calls = Arc::clone(&delete_calls);
        let stalled_watch_senders = Arc::clone(&reply_stalled_watch_senders);
        let placement_nodes_lock = Arc::clone(&reply_placement_nodes_lock);
        let hang_get_tx = hang_get_tx.clone();
        async move {
            let pending = |name: &str| {
                let mut pod =
                    sandbox_pod(name, &format!("{name}-uid"), sandbox_id, 1, "Pending", None);
                // Leave the POST reply and initial Pending GET unassigned so
                // `create_execution` must learn `WORKER_NODE` after readiness.
                pod.spec.as_mut().expect("sandbox pod has a spec").node_name = None;
                pod
            };
            let current_pod_name = if request.method == Method::POST && request.path == PODS_PATH {
                let created_name = requested_pod_name(&request);
                *reply_pod_name.lock().unwrap() = created_name.clone();
                let mut created = pending(&created_name);
                if matches!(
                    expected,
                    ReadinessGetOutcome::DisappearedAfterReadiness
                        | ReadinessGetOutcome::PlacementDeadlineAfterReadiness
                ) {
                    // Pre-bind `node_name` on POST so `active_node_id` is already
                    // `Some(worker_node_id())` before readiness runs; post-readiness
                    // `Ok(None)` or `DeadlineElapsed` must still clean up the created pod.
                    created
                        .spec
                        .as_mut()
                        .expect("sandbox pod has a spec")
                        .node_name = Some(WORKER_NODE.to_string());
                }
                return pod_reply(&created);
            } else {
                reply_pod_name.lock().unwrap().clone()
            };
            match request.method {
                Method::GET if request.path == pod_path(&current_pod_name) => match expected {
                    ReadinessGetOutcome::ReadyOnWatch | ReadinessGetOutcome::ReadyOnPoll => {
                        if pod_gets.fetch_add(1, Ordering::Relaxed) == 0 {
                            pod_reply(&pending(&current_pod_name))
                        } else {
                            pod_reply(&running_pod(
                                &current_pod_name,
                                sandbox_id,
                                Some(WORKER_NODE),
                            ))
                        }
                    }
                    ReadinessGetOutcome::StalledWatchRecoversViaBoundedPoll => {
                        pod_gets.fetch_add(1, Ordering::Relaxed);
                        pod_reply(&running_pod(
                            &current_pod_name,
                            sandbox_id,
                            Some(WORKER_NODE),
                        ))
                    }
                    ReadinessGetOutcome::ReplacedAfterReadiness => {
                        if pod_gets.fetch_add(1, Ordering::Relaxed) == 0 {
                            pod_reply(&pending(&current_pod_name))
                        } else {
                            let mut replacement =
                                running_pod(&current_pod_name, sandbox_id, Some(WORKER_NODE));
                            replacement.metadata.uid =
                                Some(format!("{current_pod_name}-replacement-uid"));
                            pod_reply(&replacement)
                        }
                    }
                    ReadinessGetOutcome::DisappearedAfterReadiness => {
                        if pod_gets.fetch_add(1, Ordering::Relaxed) == 0 {
                            let mut scheduled_pending = pending(&current_pod_name);
                            scheduled_pending
                                .spec
                                .as_mut()
                                .expect("sandbox pod has a spec")
                                .node_name = Some(WORKER_NODE.to_string());
                            pod_reply(&scheduled_pending)
                        } else {
                            kube_status(StatusCode::NOT_FOUND, "NotFound")
                        }
                    }
                    ReadinessGetOutcome::MissingNodeAfterReadiness => {
                        if pod_gets.fetch_add(1, Ordering::Relaxed) == 0 {
                            pod_reply(&pending(&current_pod_name))
                        } else {
                            pod_reply(&running_pod(
                                &current_pod_name,
                                sandbox_id,
                                Some("missing-worker"),
                            ))
                        }
                    }
                    ReadinessGetOutcome::PlacementDeadlineAfterReadiness => {
                        if pod_gets.fetch_add(1, Ordering::Relaxed) == 0 {
                            let mut scheduled_pending = pending(&current_pod_name);
                            scheduled_pending
                                .spec
                                .as_mut()
                                .expect("sandbox pod has a spec")
                                .node_name = Some(WORKER_NODE.to_string());
                            pod_reply(&scheduled_pending)
                        } else {
                            // Keep `spec.nodeName` immutable (`WORKER_NODE`) and
                            // block the post-readiness placement write on `nodes`
                            // so `remember_pod_node_placement_..._until_deadline`
                            // hits `outer_deadline` (`DeadlineElapsed`).
                            let mut lock = reply_pool
                                .begin()
                                .await
                                .expect("begin placement nodes table lock");
                            sqlx::query(sql!("LOCK TABLE nodes IN ACCESS EXCLUSIVE MODE"))
                                .execute(&mut *lock)
                                .await
                                .expect("lock nodes table across post-readiness placement");
                            *placement_nodes_lock.lock().await = Some(lock);
                            pod_reply(&running_pod(
                                &current_pod_name,
                                sandbox_id,
                                Some(WORKER_NODE),
                            ))
                        }
                    }
                    ReadinessGetOutcome::LostFenceAfterReadiness => {
                        if pod_gets.fetch_add(1, Ordering::Relaxed) == 0 {
                            pod_reply(&pending(&current_pod_name))
                        } else {
                            let successor_uid = format!("{current_pod_name}-successor-uid");
                            pplx_space_sandbox_store::k8s_executions::materialize::record_pod_metadata(
                                &reply_pool,
                                sandbox_id,
                                1,
                                Some(&successor_uid),
                                None,
                            )
                            .await
                            .expect("advance row pod_uid to successor before placement write");
                            pod_reply(&running_pod(
                                &current_pod_name,
                                sandbox_id,
                                Some(WORKER_NODE),
                            ))
                        }
                    }
                    ReadinessGetOutcome::GetTimeoutBeforePhaseDeadline => {
                        let _ = hang_get_tx.send(());
                        KubeReply::Hang
                    }
                    ReadinessGetOutcome::PhaseElapsed => {
                        if pod_gets.fetch_add(1, Ordering::Relaxed) == 0 {
                            KubeReply::Hang
                        } else {
                            kube_status(StatusCode::NOT_FOUND, "NotFound")
                        }
                    }
                    ReadinessGetOutcome::PhaseElapsedHangingCleanup => {
                        let _ = hang_get_tx.send(());
                        KubeReply::Hang
                    }
                    ReadinessGetOutcome::Throttled429 => {
                        kube_status(StatusCode::TOO_MANY_REQUESTS, "TooManyRequests")
                    }
                    ReadinessGetOutcome::Server503 => {
                        kube_status(StatusCode::SERVICE_UNAVAILABLE, "ServiceUnavailable")
                    }
                    ReadinessGetOutcome::Server503DeleteRejected => {
                        kube_status(StatusCode::SERVICE_UNAVAILABLE, "ReadinessGet503")
                    }
                },
                Method::DELETE if request.path == pod_path(&current_pod_name) => {
                    if let Some(lock) = placement_nodes_lock.lock().await.take() {
                        // Roll back on the connection `lock` already owns before
                        // touching `reply_pool`: `pg_test_db` caps the pool at 2
                        // connections, and the timed-out placement transaction
                        // holds the second connection until `LOCK TABLE nodes`
                        // releases.
                        lock.rollback()
                            .await
                            .expect("rollback placement nodes table lock");
                    }
                    match expected {
                        ReadinessGetOutcome::Server503DeleteRejected => {
                            kube_status(StatusCode::SERVICE_UNAVAILABLE, "CleanupDelete503")
                        }
                        ReadinessGetOutcome::LostFenceAfterReadiness => {
                            kube_status(StatusCode::CONFLICT, "Conflict")
                        }
                        ReadinessGetOutcome::Throttled429
                            if delete_calls.fetch_add(1, Ordering::Relaxed) == 0 =>
                        {
                            kube_status(StatusCode::TOO_MANY_REQUESTS, "TooManyRequests")
                        }
                        _ => kube_status(StatusCode::OK, "Success"),
                    }
                }
                Method::GET
                    if request.path == PODS_PATH
                        && expected == ReadinessGetOutcome::StalledWatchRecoversViaBoundedPoll =>
                {
                    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
                    stalled_watch_senders.lock().unwrap().push(tx);
                    KubeReply::WatchStream(rx)
                }
                Method::GET
                    if request.path == "/api/v1/nodes/missing-worker"
                        && expected == ReadinessGetOutcome::MissingNodeAfterReadiness =>
                {
                    kube_status(StatusCode::NOT_FOUND, "NotFound")
                }
                Method::GET
                    if request.path == PODS_PATH
                        && matches!(
                            expected,
                            ReadinessGetOutcome::ReadyOnWatch
                                | ReadinessGetOutcome::ReplacedAfterReadiness
                                | ReadinessGetOutcome::DisappearedAfterReadiness
                                | ReadinessGetOutcome::MissingNodeAfterReadiness
                                | ReadinessGetOutcome::PlacementDeadlineAfterReadiness
                                | ReadinessGetOutcome::LostFenceAfterReadiness
                        ) =>
                {
                    let watch_node =
                        (expected == ReadinessGetOutcome::ReadyOnWatch).then_some(WORKER_NODE);
                    KubeReply::WatchEvents(vec![serde_json::json!({
                        "type": "MODIFIED",
                        "object": running_pod(&current_pod_name, sandbox_id, watch_node),
                    })])
                }
                Method::GET if request.path == PODS_PATH => KubeReply::WatchEvents(vec![]),
                _ => kube_status(StatusCode::BAD_REQUEST, "BadRequest"),
            }
        }
    });
    let cached_pods = if expected == ReadinessGetOutcome::StalledWatchRecoversViaBoundedPoll {
        let expected_pod_name = K8sStore::execution_pod_name(sandbox_id, 1);
        let mut stale_pending = sandbox_pod(
            &expected_pod_name,
            &format!("{expected_pod_name}-uid"),
            sandbox_id,
            1,
            "Pending",
            None,
        );
        stale_pending
            .spec
            .as_mut()
            .expect("sandbox pod has a spec")
            .node_name = None;
        vec![stale_pending]
    } else {
        Vec::new()
    };
    let mut substrate =
        substrate_with_inventory_caches_and_pool(cached_pods, vec![worker_node()], db.pool.clone());
    substrate.k8s.client = client;
    substrate.k8s.sandbox_proxy_port = worker.port;
    substrate.budgets = test_create_budgets(substrate.budgets);
    match expected {
        ReadinessGetOutcome::PhaseElapsed => {
            substrate.budgets.readiness_pod_get = Duration::from_secs(1);
        }
        ReadinessGetOutcome::PhaseElapsedHangingCleanup => {
            substrate.budgets.create_ready = Duration::from_millis(400);
            substrate.budgets.reflector_wait = Duration::ZERO;
            substrate.budgets.readiness_pod_get = Duration::from_millis(200);
        }
        ReadinessGetOutcome::StalledWatchRecoversViaBoundedPoll => {
            substrate.budgets.create_ready = Duration::from_millis(1_300);
            substrate.budgets.reflector_wait = Duration::ZERO;
            substrate.budgets.readiness_pod_get = Duration::from_millis(40);
        }
        ReadinessGetOutcome::ReadyOnWatch
        | ReadinessGetOutcome::ReadyOnPoll
        | ReadinessGetOutcome::ReplacedAfterReadiness
        | ReadinessGetOutcome::DisappearedAfterReadiness
        | ReadinessGetOutcome::MissingNodeAfterReadiness
        | ReadinessGetOutcome::LostFenceAfterReadiness => {
            // Non-hanging `GET` arms don't exercise `readiness_pod_get` expiry:
            // give synchronous test-double replies normal headroom (`250ms`) so
            // slow CI runners don't trip the fail-fast `503` budget on a fast
            // `Pending` response, while keeping `create_ready` at `1_300ms` so
            // `ReadyOnPoll` still exercises its `1s` post-watch poll cadence.
            substrate.budgets.create_ready = Duration::from_millis(1_300);
            substrate.budgets.readiness_pod_get = Duration::from_millis(250);
        }
        ReadinessGetOutcome::Throttled429
        | ReadinessGetOutcome::Server503
        | ReadinessGetOutcome::Server503DeleteRejected => {
            // Give synchronous HTTP-error replies generous GET headroom so the
            // resolver consumes the `429`/`503` response rather than racing the
            // stalled-GET deadline.
            substrate.budgets.create_ready = Duration::from_millis(1_300);
            substrate.budgets.readiness_pod_get = Duration::from_secs(1);
        }
        ReadinessGetOutcome::GetTimeoutBeforePhaseDeadline => {
            substrate.budgets.create_ready = Duration::from_millis(1_300);
            substrate.budgets.reflector_wait = Duration::ZERO;
            substrate.budgets.readiness_pod_get = Duration::from_millis(40);
        }
        ReadinessGetOutcome::PlacementDeadlineAfterReadiness => {
            substrate.budgets.create_ready = Duration::from_millis(400);
            substrate.budgets.reflector_wait = Duration::ZERO;
            substrate.budgets.readiness_pod_get = Duration::from_secs(1);
        }
    }
    let inputs = CreateInputs::new();
    let template_ref = inputs.template_ref();
    let mut request = inputs.create_request(sandbox_id, &template_ref);
    request.wait_until_ready = false;

    let outcome = if expected == ReadinessGetOutcome::PhaseElapsedHangingCleanup {
        // Hold a blocking task before pausing Tokio time so Postgres TCP I/O
        // doesn't auto-advance SQLx pool timers; verify both the readiness
        // phase preemption and the `readiness_pod_get` (`200ms`) bound on the
        // hanging post-timeout `err_defers_cleanup` pod `GET`.
        let (release_clock, clock_released) = std::sync::mpsc::channel::<()>();
        let clock_hold =
            tokio::task::spawn_blocking(move || while clock_released.recv().is_ok() {});
        tokio::time::pause();
        let cleanup_budget = substrate.budgets.readiness_pod_get;
        let phase_budget = substrate
            .budgets
            .create_ready
            .saturating_sub(substrate.budgets.create_ready_phase_margin);
        let mut create_fut = std::pin::pin!(substrate.create_execution(request));

        let run_result: Result<Result<_, SubstrateError>, BoxError> = async {
            let (cancel_wd1, wd_rx1) = std::sync::mpsc::channel::<()>();
            tokio::select! {
                biased;
                observed = hang_get_rx.recv() => {
                    observed.ok_or("readiness GET never reached apiserver")?;
                }
                early = &mut create_fut => {
                    return Err(
                        format!(
                            "create_execution settled before readiness GET: {:?}",
                            early.as_ref().err()
                        )
                        .into(),
                    );
                }
                _ = tokio::task::spawn_blocking(move || {
                    let _ = wd_rx1.recv_timeout(std::time::Duration::from_secs(2));
                }) => {
                    return Err("create_execution did not reach readiness GET within 2s".into());
                }
            }
            drop(cancel_wd1);
            tokio::task::yield_now().await;
            tokio::time::advance(phase_budget + Duration::from_millis(5)).await;

            let (cancel_wd2, wd_rx2) = std::sync::mpsc::channel::<()>();
            tokio::select! {
                biased;
                observed = hang_get_rx.recv() => {
                    observed.ok_or("cleanup read_sandbox_pod GET never reached apiserver")?;
                }
                early = &mut create_fut => {
                    return Err(format!(
                        "create_execution settled before cleanup read_sandbox_pod GET: {:?}",
                        early.as_ref().err()
                    )
                    .into());
                }
                _ = tokio::task::spawn_blocking(move || {
                    let _ = wd_rx2.recv_timeout(std::time::Duration::from_secs(2));
                }) => {
                    return Err(
                        "create_execution did not reach cleanup read_sandbox_pod GET within 2s"
                            .into(),
                    );
                }
            }
            drop(cancel_wd2);
            tokio::task::yield_now().await;

            let margin = Duration::from_millis(10);
            tokio::time::advance(cleanup_budget - margin).await;
            if futures_util::poll!(&mut create_fut).is_ready() {
                return Err(
                    "hanging cleanup GET must remain pending before readiness_pod_get expires"
                        .into(),
                );
            }

            tokio::time::advance(margin + Duration::from_millis(5)).await;
            let (cancel_done_wd, done_wd_rx) = std::sync::mpsc::channel::<()>();
            let outcome = tokio::select! {
                done = &mut create_fut => Ok(done),
                _ = tokio::task::spawn_blocking(move || {
                    let _ = done_wd_rx.recv_timeout(std::time::Duration::from_secs(2));
                }) => Err("hanging cleanup GET did not settle once readiness_pod_get expired".into()),
            };
            drop(cancel_done_wd);
            outcome
        }
        .await;
        tokio::time::resume();
        drop(release_clock);
        clock_hold.await?;
        run_result?
    } else {
        // Exact sub-millisecond paused-clock boundary coverage for
        // `fetch_sandbox_pod_until_deadline` lives in
        // `pod_ops/read/tests/deadlines_and_teardown.rs` without Postgres TCP I/O.
        let _ = &mut hang_get_rx;
        let res = tokio::time::timeout(Duration::from_secs(2), substrate.create_execution(request))
            .await
            .map_err(|_| "create exceeded its readiness and cleanup budgets");
        if let Some(lock) = placement_nodes_lock.lock().await.take() {
            let _ = lock.rollback().await;
        }
        res?
    };
    let gets = requests_matching(&log, &Method::GET);
    let watched = gets.iter().any(|r| r.path == PODS_PATH);
    let named_pod_path = pod_path(&pod_name.lock().unwrap());
    let named_pod_gets = gets.iter().filter(|r| r.path == named_pod_path).count();
    match expected {
        ReadinessGetOutcome::ReadyOnWatch
        | ReadinessGetOutcome::ReadyOnPoll
        | ReadinessGetOutcome::StalledWatchRecoversViaBoundedPoll => {
            let outcome = outcome?;
            assert_eq!(outcome.active_node_id, Some(worker_node_id()));
            assert!(
                outcome.binding.is_some(),
                "create must observe a reachable pod"
            );
            assert!(watched, "start the pod watch after the Pending initial GET");
            assert!(requests_matching(&log, &Method::DELETE).is_empty());
            match expected {
                ReadinessGetOutcome::ReadyOnWatch => {
                    // 1 initial readiness fallback GET (`Pending`) + 1 post-watch
                    // node-placement / metadata verification GET after the watch
                    // delivers the `Running` pod.
                    assert_eq!(named_pod_gets, 2);
                }
                ReadinessGetOutcome::StalledWatchRecoversViaBoundedPoll => {
                    // 0 initial GETs (healthy reflector shows unsettled `Pending`) +
                    // 1 prompt `SettledOnly` poll GET after the watch stalls before
                    // its first target event + 1 post-readiness placement GET while
                    // `pod_store` still shows the pod unscheduled.
                    assert_eq!(named_pod_gets, 2);
                }
                ReadinessGetOutcome::ReadyOnPoll => {
                    assert!(named_pod_gets >= 2);
                }
                _ => unreachable!(),
            }
        }
        ReadinessGetOutcome::ReplacedAfterReadiness => {
            let Err(error) = outcome else {
                panic!("expected create to fail when a replacement pod occupies pod_name");
            };
            assert!(
                matches!(
                    error,
                    SubstrateError::Failed { ref message }
                        if message.contains("replaced before recording node placement")
                ),
                "expected Failed replacement error, got {error:?}"
            );
            assert!(
                requests_matching(&log, &Method::DELETE).is_empty(),
                "create must not delete the live replacement pod occupying pod_name"
            );
            assert_eq!(
                active_execution_count(&db.pool, sandbox_id).await?,
                1,
                "create must leave the active execution row intact for the replacement pod"
            );
        }
        ReadinessGetOutcome::DisappearedAfterReadiness => {
            let Err(error) = outcome else {
                panic!("expected create to fail when the pod disappears before placement");
            };
            assert!(
                matches!(
                    error,
                    SubstrateError::Failed { ref message }
                        if message.contains("disappeared before recording node placement")
                ),
                "expected Failed disappeared error, got {error:?}"
            );
            assert_eq!(
                requests_matching(&log, &Method::DELETE).len(),
                1,
                "disappearing pod without recorded placement must run create cleanup"
            );
            assert_eq!(
                active_execution_count(&db.pool, sandbox_id).await?,
                0,
                "cleanup must retire the active execution row when the pod disappeared"
            );
        }
        ReadinessGetOutcome::MissingNodeAfterReadiness => {
            let Err(error) = outcome else {
                panic!("expected create to fail when ready pod's node disappears before placement");
            };
            assert!(
                matches!(
                    error,
                    SubstrateError::Unavailable { ref message }
                        if message.contains("missing-worker") && message.contains("no longer exists")
                ),
                "expected retryable Unavailable missing-node error after cleanup, got {error:?}"
            );
            assert_eq!(
                requests_matching(&log, &Method::DELETE).len(),
                1,
                "ready pod whose node vanished must run create cleanup"
            );
            assert_eq!(
                active_execution_count(&db.pool, sandbox_id).await?,
                0,
                "cleanup must retire the active execution row when node placement fails"
            );
        }
        ReadinessGetOutcome::PlacementDeadlineAfterReadiness => {
            let Err(error) = outcome else {
                panic!(
                    "expected create to time out and clean up when post-readiness placement hits outer_deadline"
                );
            };
            assert!(
                matches!(error, SubstrateError::Timeout { .. }),
                "expected create_ready Timeout after post-readiness placement deadline expiry, got {error:?}"
            );
            assert_eq!(
                requests_matching(&log, &Method::DELETE).len(),
                1,
                "post-readiness placement deadline expiry must clean up the created pod even when active_node_id was pre-bound"
            );
            assert_eq!(
                active_execution_count(&db.pool, sandbox_id).await?,
                0,
                "cleanup must retire the active execution row when post-readiness placement times out"
            );
        }
        ReadinessGetOutcome::LostFenceAfterReadiness => {
            let Err(error) = outcome else {
                panic!("expected create to fail when the execution fence advances to a successor");
            };
            assert!(
                matches!(
                    error,
                    SubstrateError::Failed { ref message }
                        if message.contains("lost its execution fence before recording node placement")
                ),
                "expected Failed lost-fence error, got {error:?}"
            );
            let current_pod_name = pod_name.lock().unwrap().clone();
            let deletes = requests_matching(&log, &Method::DELETE);
            assert_eq!(
                deletes.len(),
                1,
                "lost post-readiness placement fence must issue one UID-preconditioned cleanup DELETE"
            );
            assert_eq!(
                deletes[0]
                    .body
                    .as_ref()
                    .and_then(|b| b.pointer("/preconditions/uid"))
                    .and_then(serde_json::Value::as_str),
                Some(format!("{current_pod_name}-uid").as_str()),
                "cleanup DELETE must fence on created_pod_uid so a successor pod is never deleted"
            );
            assert_eq!(
                active_execution_count(&db.pool, sandbox_id).await?,
                1,
                "losing the execution fence must leave the successor's active execution row intact"
            );
            let (stored_uid, stored_node): (Option<String>, Option<String>) = sqlx::query_as(sql!(
                "SELECT NULLIF(BTRIM(pod_uid), ''), k8s_node_name
                   FROM sandbox_k8s_executions
                  WHERE sandbox_id = $1 AND active"
            ))
            .bind(sandbox_id)
            .fetch_one(&db.pool)
            .await?;
            assert_eq!(
                stored_uid,
                Some(format!("{current_pod_name}-successor-uid")),
                "successor pod_uid must stay untouched after lost fence"
            );
            assert_eq!(
                stored_node, None,
                "stale create must not write k8s_node_name onto successor execution"
            );
            let sandbox_node_id: Option<uuid::Uuid> =
                sqlx::query_scalar(sql!("SELECT active_node_id FROM sandboxes WHERE id = $1"))
                    .bind(sandbox_id)
                    .fetch_one(&db.pool)
                    .await?;
            assert_eq!(
                sandbox_node_id, None,
                "stale create must not stamp sandboxes.active_node_id after losing the fence"
            );
        }
        ReadinessGetOutcome::PhaseElapsed | ReadinessGetOutcome::PhaseElapsedHangingCleanup => {
            assert!(
                !watched,
                "an elapsed readiness GET must not open a pod watch"
            );
            assert_eq!(
                named_pod_gets,
                // 1 readiness GET (preempted by the phase deadline) + 1 post-timeout
                // `err_defers_cleanup` check (bounded by `readiness_pod_get`).
                2,
                "readiness fallback must not stack a second readiness GET on the named pod"
            );
            let Err(error) = outcome else {
                panic!("expected the IP readiness phase to expire, but create succeeded");
            };
            assert!(
                matches!(
                    error,
                    SubstrateError::Timeout {
                        phase: Some(WaitReadyTimeoutPhase::PodNeverReady),
                        ..
                    }
                ),
                "expected the IP readiness phase to expire: {error:?}"
            );
            let expected_deletes =
                usize::from(expected == ReadinessGetOutcome::PhaseElapsedHangingCleanup);
            assert_eq!(
                requests_matching(&log, &Method::DELETE).len(),
                expected_deletes
            );
        }
        ReadinessGetOutcome::GetTimeoutBeforePhaseDeadline
        | ReadinessGetOutcome::Throttled429
        | ReadinessGetOutcome::Server503 => {
            assert!(
                !watched,
                "a failed readiness fallback GET must not open a pod watch"
            );
            assert_eq!(
                named_pod_gets, 1,
                "readiness fallback must not stack a second readiness GET on the named pod"
            );
            let Err(error) = outcome else {
                panic!("expected the readiness fallback GET to fail fast with Unavailable");
            };
            let SubstrateError::Unavailable { message } = &error else {
                panic!(
                    "expected retryable Unavailable on readiness fallback GET failure: {error:?}"
                );
            };
            match expected {
                ReadinessGetOutcome::GetTimeoutBeforePhaseDeadline => {
                    let expected_timeout = format!(
                        "pod read timed out after {:?}",
                        substrate.budgets.readiness_pod_get
                    );
                    assert!(
                        message.contains(&expected_timeout),
                        "stalled readiness GET must report its timeout cause ({expected_timeout}): {message}"
                    );
                }
                ReadinessGetOutcome::Throttled429 => {
                    assert!(
                        message.contains("TooManyRequests") && !message.contains("timed out"),
                        "429 readiness GET must report the HTTP throttle response rather than a read timeout: {message}"
                    );
                }
                ReadinessGetOutcome::Server503 => {
                    assert!(
                        message.contains("ServiceUnavailable") && !message.contains("timed out"),
                        "503 readiness GET must report the HTTP 503 response rather than a read timeout: {message}"
                    );
                }
                _ => unreachable!(),
            }
            let expected_deletes = if expected == ReadinessGetOutcome::Throttled429 {
                2
            } else {
                1
            };
            assert_eq!(
                requests_matching(&log, &Method::DELETE).len(),
                expected_deletes,
                "apiserver Unavailable on readiness GET cleans up the carrier pod (retrying 429)"
            );
        }
        ReadinessGetOutcome::Server503DeleteRejected => {
            assert!(!watched);
            assert_eq!(named_pod_gets, 1);
            let Err(error) = outcome else {
                panic!("expected rejected cleanup DELETE to fail create");
            };
            let SubstrateError::Failed { message } = &error else {
                panic!(
                    "unaccepted pod DELETE must demote Unavailable to non-retryable Failed: {error:?}"
                );
            };
            assert!(
                message.contains("ReadinessGet503")
                    && !message.contains("CleanupDelete503")
                    && !message.contains("timed out"),
                "demoted readiness error must preserve the scripted 503 GET cause rather than the cleanup DELETE cause or a read timeout: {message}"
            );
            assert_eq!(requests_matching(&log, &Method::DELETE).len(), 1);
            let (active, pending_attempt): (i64, i64) = sqlx::query_as(sql!(
                "SELECT COUNT(*), COUNT(activation_attempt_id)
                   FROM sandbox_k8s_executions
                  WHERE sandbox_id = $1 AND active"
            ))
            .bind(sandbox_id)
            .fetch_one(&db.pool)
            .await?;
            assert_eq!(
                (active, pending_attempt),
                (1, 0),
                "unaccepted cleanup DELETE must keep the execution tracked for orphan reconciliation while releasing its attempt lease"
            );
        }
    }
    Ok(())
}

// ── readiness failure ───────────────────────────────────────────────────────

/// How the readiness wait of a create whose pod was accepted fails.
#[derive(Debug, Clone, Copy)]
enum ReadinessFailure {
    /// Persisting node placement during readiness blocks on an uncontended-timeout
    /// table lock past the phase deadline. All Kubernetes and worker waits are
    /// phase-bounded, so only the outer create budget ends this database stretch,
    /// with no timeout phase.
    OuterBudget,
    /// Every guest probe answers gRPC `Unavailable` until the command-ready
    /// phase times out.
    NodeMgrUnavailable,
    /// The guest never answers, and the create asked to wait for it far less
    /// than the substrate's own command-ready bound.
    GuestPastItsRequestedWait,
    /// The first execution read loses a lock race: a table lock is held from
    /// the pod create until the cleanup delete arrives.
    LockContention,
}

/// What the apiserver reports for the pod once readiness has failed.
#[derive(Debug, Clone, Copy)]
enum PodAfterFailure {
    /// Scheduled on the cached worker node, its proxy still reachable.
    ScheduledReachable,
    /// Scheduled on a node missing from the cache whose apiserver read never
    /// answers, so the preserve decision cannot finish.
    ScheduledOnUncachedNode,
    /// Marked for deletion.
    Terminating,
    /// Marked for deletion during `preservable_create_node`, then hangs on the
    /// pre-`DELETE` absence re-read so only the shared `preserve_deadline`
    /// prevents waiting a full `POD_READ_TIMEOUT` before cleanup `DELETE`.
    TerminatingThenHungOnAbsenceCheck,
    /// Gone.
    Absent,
}

#[derive(Debug, Clone, Copy)]
enum CleanupDelete {
    Accepted,
    Rejected,
    Hung,
}

#[derive(Debug, Clone, Copy)]
enum ExpectedEnd {
    /// Returned as started on the worker node, without readiness; the pod
    /// and its execution are kept.
    PreservedOnNode,
    /// The pod is deleted, its execution retired, and the error returned.
    TornDown(ExpectedError),
    /// A cleanup DELETE was attempted under `failed_create_cleanup`, failed or
    /// timed out, kept the execution tracked (`active = TRUE`, attempt lease
    /// released) for reconciliation, and demoted the error.
    CleanupUnconfirmed(ExpectedError),
    /// Nothing is deleted or retired: cleanup is left to reconciliation, and
    /// the error returned.
    Deferred(ExpectedError),
}

#[derive(Debug, Clone, Copy)]
enum ExpectedError {
    /// The outer budget's own timeout, which carries no phase.
    TimeoutWithoutPhase,
    /// The command-ready phase's timeout.
    GuestNotReadyTimeout,
    /// Still retryable: the cleanup delete was accepted.
    LockContention,
    /// Demoted from contention: nothing is removing the pod, so a retry would
    /// orphan it.
    Failed,
}

impl ExpectedError {
    fn matches(self, error: &SubstrateError) -> bool {
        match self {
            Self::TimeoutWithoutPhase => {
                matches!(error, SubstrateError::Timeout { phase: None, .. })
            }
            Self::GuestNotReadyTimeout => matches!(
                error,
                SubstrateError::Timeout {
                    phase: Some(WaitReadyTimeoutPhase::GuestNotReady),
                    ..
                }
            ),
            Self::LockContention => matches!(error, SubstrateError::LockContention { .. }),
            Self::Failed => matches!(error, SubstrateError::Failed { .. }),
        }
    }
}

/// Apiserver state the scripted replies read and the test's observers change.
#[derive(Default)]
struct ApiserverState {
    pod_name: Mutex<Option<String>>,
    readiness_failed: AtomicBool,
    post_failure_pod_gets: AtomicUsize,
    preserve_get_entered: tokio::sync::Notify,
    release_preserve_get: tokio::sync::Notify,
    absence_get_entered: tokio::sync::Notify,
    delete_entered: tokio::sync::Notify,
    /// Held from the pod create to the cleanup delete in the contention case,
    /// or across the readiness placement write until post-budget preservation
    /// re-reads the pod in `OuterBudget`.
    table_lock: tokio::sync::Mutex<Option<Transaction<'static, Postgres>>>,
}

impl ApiserverState {
    async fn release_table_lock(&self) {
        if let Some(lock) = self.table_lock.lock().await.take() {
            lock.rollback().await.expect("release the held table lock");
        }
    }
}

/// A create whose readiness wait fails gives back exactly what the failure
/// arm owns: a pod that is scheduled and reachable when the outer budget
/// expires is kept and returned as started; one that is terminating, or whose
/// preserve decision outlives its budget, is deleted with its execution
/// retired; one that vanished after the wait timed out, on the outer budget or
/// after node-mgr probes answered `Unavailable`, is left, with its claim, to
/// reconciliation. A contended read after the pod exists stays retryable only
/// when the cleanup delete was accepted.
#[rstest::rstest]
#[case::outer_budget_preserves_a_reachable_pod(
    ReadinessFailure::OuterBudget,
    PodAfterFailure::ScheduledReachable,
    CleanupDelete::Accepted,
    ExpectedEnd::PreservedOnNode
)]
#[case::outer_budget_tears_down_a_terminating_pod(
    ReadinessFailure::OuterBudget,
    PodAfterFailure::Terminating,
    CleanupDelete::Accepted,
    ExpectedEnd::TornDown(ExpectedError::TimeoutWithoutPhase)
)]
#[case::outer_budget_with_rejected_cleanup_is_demoted(
    ReadinessFailure::OuterBudget,
    PodAfterFailure::Terminating,
    CleanupDelete::Rejected,
    ExpectedEnd::CleanupUnconfirmed(ExpectedError::Failed)
)]
#[case::outer_budget_with_hanging_cleanup_is_bounded_and_demoted(
    ReadinessFailure::OuterBudget,
    PodAfterFailure::Terminating,
    CleanupDelete::Hung,
    ExpectedEnd::CleanupUnconfirmed(ExpectedError::Failed)
)]
#[case::slow_preserve_decision_tears_down(
    ReadinessFailure::OuterBudget,
    PodAfterFailure::ScheduledOnUncachedNode,
    CleanupDelete::Accepted,
    ExpectedEnd::TornDown(ExpectedError::TimeoutWithoutPhase)
)]
#[case::hung_pre_delete_absence_read_stays_within_preserve_budget(
    ReadinessFailure::OuterBudget,
    PodAfterFailure::TerminatingThenHungOnAbsenceCheck,
    CleanupDelete::Accepted,
    ExpectedEnd::TornDown(ExpectedError::TimeoutWithoutPhase)
)]
#[case::outer_budget_defers_cleanup_of_a_vanished_pod(
    ReadinessFailure::OuterBudget,
    PodAfterFailure::Absent,
    CleanupDelete::Accepted,
    ExpectedEnd::Deferred(ExpectedError::TimeoutWithoutPhase)
)]
#[case::a_create_waits_for_its_guest_only_as_long_as_it_asked(
    ReadinessFailure::GuestPastItsRequestedWait,
    PodAfterFailure::ScheduledReachable,
    CleanupDelete::Accepted,
    ExpectedEnd::PreservedOnNode
)]
#[case::unreachable_node_mgr_defers_cleanup_of_a_vanished_pod(
    ReadinessFailure::NodeMgrUnavailable,
    PodAfterFailure::Absent,
    CleanupDelete::Accepted,
    ExpectedEnd::Deferred(ExpectedError::GuestNotReadyTimeout)
)]
#[case::contention_with_accepted_cleanup_stays_retryable(
    ReadinessFailure::LockContention,
    PodAfterFailure::ScheduledReachable,
    CleanupDelete::Accepted,
    ExpectedEnd::TornDown(ExpectedError::LockContention)
)]
#[case::contention_with_rejected_cleanup_is_demoted(
    ReadinessFailure::LockContention,
    PodAfterFailure::ScheduledReachable,
    CleanupDelete::Rejected,
    ExpectedEnd::CleanupUnconfirmed(ExpectedError::Failed)
)]
#[tokio::test(flavor = "current_thread")]
async fn create_readiness_failure_keeps_or_releases_only_what_its_arm_owns(
    #[case] failure: ReadinessFailure,
    #[case] pod_after_failure: PodAfterFailure,
    #[case] cleanup_delete: CleanupDelete,
    #[case] expected: ExpectedEnd,
) -> TestResult {
    if !crate::test_support::enter_sim_worker_process_with_owned_token_files() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db_with_max_connections(4).await?;
    let sandbox_id = SandboxId::new();
    insert_test_sandbox_row(&db.pool, sandbox_id, "creating").await?;

    let state = Arc::new(ApiserverState::default());
    let probe_reply = match failure {
        ReadinessFailure::NodeMgrUnavailable => {
            ScriptedReply::Status(tonic::Status::unavailable("node-mgr unreachable"))
        }
        // Readiness fails before any probe, or no probe answers.
        ReadinessFailure::OuterBudget
        | ReadinessFailure::LockContention
        | ReadinessFailure::GuestPastItsRequestedWait => ScriptedReply::Hang,
    };
    let observed = Arc::clone(&state);
    let readiness_failed: CallObserver = Arc::new(move || {
        observed.readiness_failed.store(true, Ordering::SeqCst);
        async {}.boxed()
    });
    let worker = start_scripted_worker(ScriptedWorkerConfig {
        observers: [(SPACED_WAIT_READY, readiness_failed)].into(),
        ..ScriptedWorkerConfig::new([(SPACED_WAIT_READY, probe_reply)])
    })
    .await?;

    let reply_state = Arc::clone(&state);
    let lock_pool = db.pool.clone();
    let (client, log) = scripted_kube_client_async(move |request| {
        let state = Arc::clone(&reply_state);
        let lock_pool = lock_pool.clone();
        async move {
            let pod_name = state.pod_name.lock().unwrap().clone();
            let at_pod = pod_name.as_deref().map(pod_path);
            match request.method {
                Method::POST if request.path == PODS_PATH => {
                    let pod_name = requested_pod_name(&request);
                    *state.pod_name.lock().unwrap() = Some(pod_name.clone());
                    if let ReadinessFailure::LockContention = failure {
                        let mut lock = lock_pool.begin().await.expect("begin the table lock");
                        sqlx::query(sql!(
                            "LOCK TABLE sandbox_k8s_executions IN ACCESS EXCLUSIVE MODE"
                        ))
                        .execute(&mut *lock)
                        .await
                        .expect("lock the execution table");
                        *state.table_lock.lock().await = Some(lock);
                    }
                    // Recording the pod's UID and IP moves the execution out
                    // of `creating`, so readiness reads the pod rather than
                    // watching it. No node yet: placement is recorded only
                    // after readiness.
                    pod_reply(&running_pod(&pod_name, sandbox_id, None))
                }
                Method::GET if Some(&request.path) == at_pod.as_ref() => {
                    let pod_name = pod_name.expect("the pod was created");
                    // Readiness makes the first read of the pod; the reads
                    // after it see the pod as it is once readiness failed.
                    let first_read = !state.readiness_failed.load(Ordering::SeqCst);
                    match failure {
                        ReadinessFailure::OuterBudget if first_read => {
                            state.readiness_failed.store(true, Ordering::SeqCst);
                            // Hold `nodes` across the non-phase-clamped placement
                            // write so only the outer `create_ready` budget ends
                            // readiness (cold Node GETs are clamped to
                            // `phase_deadline`). `preservable_create_node` reads
                            // `sandbox_k8s_executions` first and then re-GETs this
                            // pod, releasing the lock below once the outer budget
                            // has cancelled the readiness future.
                            let mut lock = lock_pool.begin().await.expect("begin the table lock");
                            sqlx::query(sql!("LOCK TABLE nodes IN ACCESS EXCLUSIVE MODE"))
                                .execute(&mut *lock)
                                .await
                                .expect("lock the nodes table");
                            *state.table_lock.lock().await = Some(lock);
                            return pod_reply(&running_pod(
                                &pod_name,
                                sandbox_id,
                                Some(WORKER_NODE),
                            ));
                        }
                        ReadinessFailure::OuterBudget
                            if state.table_lock.lock().await.is_some() =>
                        {
                            let waiters: Vec<i32> = sqlx::query_scalar(sql!(
                                "SELECT pid FROM pg_locks
                                  WHERE database = (
                                            SELECT oid FROM pg_database
                                             WHERE datname = current_database()
                                        )
                                    AND relation = 'nodes'::regclass
                                    AND NOT granted"
                            ))
                            .fetch_all(&lock_pool)
                            .await
                            .expect("list waiting placement backends");
                            for pid in waiters {
                                let cancelled = sqlx::query_scalar::<_, bool>(sql!(
                                    "SELECT pg_cancel_backend($1)"
                                ))
                                .bind(pid)
                                .fetch_one(&lock_pool)
                                .await
                                .expect("cancel waiting placement backend");
                                let cancel_deadline =
                                    std::time::Instant::now() + Duration::from_millis(500);
                                let still_waiting = loop {
                                    let waiting = sqlx::query_scalar::<_, bool>(sql!(
                                        "SELECT EXISTS(
                                            SELECT 1 FROM pg_locks
                                             WHERE database = (
                                                       SELECT oid FROM pg_database
                                                        WHERE datname = current_database()
                                                   )
                                               AND relation = 'nodes'::regclass
                                               AND pid = $1
                                               AND NOT granted
                                        )"
                                    ))
                                    .bind(pid)
                                    .fetch_one(&lock_pool)
                                    .await
                                    .expect("confirm cancelled placement waiter");
                                    if !waiting || std::time::Instant::now() >= cancel_deadline {
                                        break waiting;
                                    }
                                    tokio::time::sleep(Duration::from_millis(1)).await;
                                };
                                assert!(
                                    cancelled && !still_waiting,
                                    "pg_cancel_backend({pid}) must release ungranted nodes lock within 500ms (cancelled={cancelled}, still_waiting={still_waiting})"
                                );
                            }
                            state.release_table_lock().await;
                        }
                        _ => {}
                    }
                    let after_failure = state.readiness_failed.load(Ordering::SeqCst);
                    let post_failure_get_idx = if after_failure {
                        state.post_failure_pod_gets.fetch_add(1, Ordering::AcqRel)
                    } else {
                        0
                    };
                    match (after_failure, pod_after_failure) {
                        (true, PodAfterFailure::Absent) => {
                            kube_status(StatusCode::NOT_FOUND, "NotFound")
                        }
                        (true, PodAfterFailure::Terminating) => {
                            let mut pod = running_pod(&pod_name, sandbox_id, Some(WORKER_NODE));
                            pod.metadata.deletion_timestamp =
                                Some(k8s_openapi::apimachinery::pkg::apis::meta::v1::Time(
                                    jiff::Timestamp::now(),
                                ));
                            pod_reply(&pod)
                        }
                        (true, PodAfterFailure::TerminatingThenHungOnAbsenceCheck) => {
                            if post_failure_get_idx == 0 {
                                let release_notified = state.release_preserve_get.notified();
                                tokio::pin!(release_notified);
                                release_notified.as_mut().enable();
                                state.preserve_get_entered.notify_waiters();
                                release_notified.await;
                                let mut pod = running_pod(&pod_name, sandbox_id, Some(WORKER_NODE));
                                pod.metadata.deletion_timestamp =
                                    Some(k8s_openapi::apimachinery::pkg::apis::meta::v1::Time(
                                        jiff::Timestamp::now(),
                                    ));
                                pod_reply(&pod)
                            } else {
                                state.absence_get_entered.notify_waiters();
                                KubeReply::Hang
                            }
                        }
                        (true, PodAfterFailure::ScheduledOnUncachedNode) => {
                            pod_reply(&running_pod(&pod_name, sandbox_id, Some(UNCACHED_NODE)))
                        }
                        _ => pod_reply(&running_pod(&pod_name, sandbox_id, Some(WORKER_NODE))),
                    }
                }
                Method::GET if request.path == format!("/api/v1/nodes/{UNCACHED_NODE}") => {
                    KubeReply::Hang
                }
                Method::DELETE if Some(&request.path) == at_pod.as_ref() => {
                    state.release_table_lock().await;
                    state.delete_entered.notify_waiters();
                    match cleanup_delete {
                        CleanupDelete::Accepted => kube_status(StatusCode::OK, "Success"),
                        CleanupDelete::Rejected => {
                            kube_status(StatusCode::INTERNAL_SERVER_ERROR, "InternalError")
                        }
                        CleanupDelete::Hung => KubeReply::Hang,
                    }
                }
                _ => kube_status(StatusCode::BAD_REQUEST, "BadRequest"),
            }
        }
    });
    let pool = match failure {
        // Bound lock waits, as an application login's role-level
        // `lock_timeout` does, so the held table lock aborts the read.
        ReadinessFailure::LockContention => {
            sqlx::postgres::PgPoolOptions::new()
                .max_connections(4)
                .after_connect(|conn, _| {
                    Box::pin(async move {
                        sqlx::query("SET lock_timeout = '100ms'")
                            .execute(conn)
                            .await?;
                        Ok(())
                    })
                })
                .connect(&db.database_url)
                .await?
        }
        ReadinessFailure::OuterBudget
        | ReadinessFailure::NodeMgrUnavailable
        | ReadinessFailure::GuestPastItsRequestedWait => db.pool.clone(),
    };
    let mut substrate = substrate_on(pool, client, &worker);
    match failure {
        // A data-plane timeout far past the budget, so only the outer budget
        // can end the wait.
        ReadinessFailure::OuterBudget => {
            substrate.k8s.create_data_plane_ready_timeout = Duration::from_secs(60);
            if matches!(
                pod_after_failure,
                PodAfterFailure::TerminatingThenHungOnAbsenceCheck
            ) {
                substrate.budgets.reflector_wait = Duration::ZERO;
            }
        }
        // These end on their own phase; the create budget stays out of reach.
        ReadinessFailure::NodeMgrUnavailable => {
            substrate.budgets = phase_ending_budgets(substrate.budgets);
            substrate.k8s.create_command_ready_timeout = Duration::from_millis(500);
        }
        ReadinessFailure::LockContention => {
            substrate.budgets = phase_ending_budgets(substrate.budgets);
        }
        // Only the create's own, shorter wait can end it inside the test's
        // bound.
        ReadinessFailure::GuestPastItsRequestedWait => {
            substrate.budgets = phase_ending_budgets(substrate.budgets);
            substrate.k8s.create_command_ready_timeout = Duration::from_secs(60);
        }
    }
    let inputs = CreateInputs::new();
    let template_ref = inputs.template_ref();
    let mut request = inputs.create_request(sandbox_id, &template_ref);
    request.wait_until_ready = true;
    if let ReadinessFailure::GuestPastItsRequestedWait = failure {
        request.command_ready_wait = Some(Duration::from_millis(200));
    }

    let started = Instant::now();
    let outcome = if matches!(cleanup_delete, CleanupDelete::Hung) {
        struct ResumeTimeOnDrop;
        impl Drop for ResumeTimeOnDrop {
            fn drop(&mut self) {
                tokio::time::resume();
            }
        }

        let delete_notified = state.delete_entered.notified();
        tokio::pin!(delete_notified);
        delete_notified.as_mut().enable();
        let mut create_fut = std::pin::pin!(substrate.create_execution(request));

        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::select! {
                biased;
                () = &mut delete_notified => {}
                early = &mut create_fut => {
                    panic!(
                        "create_execution settled before hung DELETE entered: {:?}",
                        early.err()
                    )
                }
            }
        })
        .await
        .map_err(|_| "hung cleanup DELETE never entered client")?;

        let _resume_guard = {
            tokio::time::pause();
            ResumeTimeOnDrop
        };
        let delete_started = Instant::now();
        tokio::task::yield_now().await;

        tokio::time::advance(Duration::from_millis(340)).await;
        assert!(
            futures_util::poll!(&mut create_fut).is_pending(),
            "hung cleanup DELETE must stay pending before its 350ms failed_create_cleanup deadline"
        );

        // Advance across the 350ms `failed_create_cleanup` deadline (to 360ms,
        // well below 1s) and poll once while paused so the 350ms timer cancels
        // `delete_pod_by_uid`; if `cleanup_failed_create_pod` waited 1s instead
        // of 350ms, 640ms would still remain when resumed and the 250ms
        // post-deadline DB-release completion bound below would fail.
        tokio::time::advance(Duration::from_millis(20)).await;
        assert_eq!(delete_started.elapsed(), Duration::from_millis(360));
        let _ = futures_util::poll!(&mut create_fut);
        drop(_resume_guard);

        tokio::time::timeout(Duration::from_millis(250), &mut create_fut)
            .await
            .map_err(|_| "hung cleanup DELETE exceeded its 350ms failed_create_cleanup deadline")?
    } else if matches!(
        pod_after_failure,
        PodAfterFailure::TerminatingThenHungOnAbsenceCheck
    ) {
        struct ResumeTimeOnDrop;
        impl Drop for ResumeTimeOnDrop {
            fn drop(&mut self) {
                tokio::time::resume();
            }
        }

        let preserve_get_notified = state.preserve_get_entered.notified();
        let absence_get_notified = state.absence_get_entered.notified();
        let delete_notified = state.delete_entered.notified();
        tokio::pin!(preserve_get_notified);
        tokio::pin!(absence_get_notified);
        tokio::pin!(delete_notified);
        preserve_get_notified.as_mut().enable();
        absence_get_notified.as_mut().enable();
        delete_notified.as_mut().enable();
        let mut create_fut = std::pin::pin!(substrate.create_execution(request));

        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::select! {
                biased;
                () = &mut preserve_get_notified => {}
                early = &mut create_fut => {
                    panic!(
                        "create_execution settled before preservable_create_node GET entered: {:?}",
                        early.err()
                    )
                }
            }
        })
        .await
        .map_err(|_| "preservable_create_node GET never entered client")?;

        let (release_clock, clock_released) = std::sync::mpsc::channel::<()>();
        let clock_hold = tokio::task::spawn_blocking(move || {
            let _ = clock_released.recv_timeout(std::time::Duration::from_secs(5));
        });
        let _resume_guard = {
            tokio::time::pause();
            ResumeTimeOnDrop
        };

        // Consume 350ms of the 500ms `TEST_PRESERVE_DECISION` deadline inside
        // `preservable_create_node` before releasing its terminating-pod reply,
        // so only ~150ms of the shared `preserve_deadline` remains for the
        // subsequent `read_sandbox_pod` absence check.
        tokio::time::advance(Duration::from_millis(350)).await;
        state.release_preserve_get.notify_waiters();
        tokio::select! {
            biased;
            () = &mut absence_get_notified => {}
            early = &mut create_fut => {
                panic!(
                    "create_execution settled before hung absence GET entered: {:?}",
                    early.err()
                );
            }
        }

        // At 350ms + 100ms = 450ms (< 500ms), the shared `preserve_deadline`
        // has not yet expired so cleanup `DELETE` must not have started.
        tokio::time::advance(Duration::from_millis(100)).await;
        assert!(
            futures_util::poll!(&mut create_fut).is_pending(),
            "hung absence GET must stay pending before shared 500ms preserve_deadline expires"
        );
        assert!(
            futures_util::poll!(&mut delete_notified).is_pending(),
            "cleanup DELETE must not start before shared 500ms preserve_deadline expires"
        );

        // Advancing another 70ms reaches 520ms (> 500ms shared `preserve_deadline`,
        // well below the 850ms a fresh 500ms timer would take): `read_sandbox_pod`
        // must cancel immediately and dispatch the cleanup `DELETE` while paused.
        tokio::time::advance(Duration::from_millis(70)).await;
        tokio::select! {
            biased;
            () = &mut delete_notified => {}
            early = &mut create_fut => {
                panic!(
                    "create_execution settled without entering cleanup DELETE: {:?}",
                    early.err()
                );
            }
        }
        drop(_resume_guard);
        drop(release_clock);
        clock_hold.await?;

        tokio::time::timeout(Duration::from_millis(500), &mut create_fut)
            .await
            .map_err(|_| "create_execution did not finish cleanup after shared preserve_deadline")?
    } else {
        tokio::time::timeout(Duration::from_secs(10), substrate.create_execution(request))
            .await
            .map_err(|_| format!("{failure:?}/{pod_after_failure:?}: the create must end"))?
    };
    let elapsed = started.elapsed();
    state.release_table_lock().await;

    assert!(
        elapsed < PRESERVE_DECISION_BUDGET,
        "{failure:?}/{pod_after_failure:?}: the shortened budgets must end the create, took \
         {elapsed:?}"
    );
    if let ReadinessFailure::GuestPastItsRequestedWait = failure {
        // A guest probe that outlived the create's 200 ms wait would hold it
        // for a whole probe timeout.
        assert!(
            elapsed < START_WAIT_COMMAND_PROBE_TIMEOUT,
            "the create's own wait ends it: {elapsed:?}"
        );
    }
    assert!(
        substrate.task_tracker.is_empty(),
        "no cleanup is left running in the background"
    );
    let pod_name = state
        .pod_name
        .lock()
        .unwrap()
        .clone()
        .expect("the pod was created");
    let deletes = requests_matching(&log, &Method::DELETE);
    let active = active_execution_count(&db.pool, sandbox_id).await?;
    match expected {
        ExpectedEnd::PreservedOnNode => {
            let outcome =
                outcome.map_err(|error| format!("expected a preserved create: {error:?}"))?;
            assert_eq!(outcome.initial_lifecycle, "started");
            assert_eq!(outcome.initial_placement, "on_node");
            assert_eq!(outcome.active_node_id, Some(worker_node_id()));
            assert!(!outcome.command_ready, "readiness was never observed");
            assert!(outcome.binding.is_none());
            assert!(
                deletes.is_empty(),
                "the preserved pod must not be deleted: {deletes:?}"
            );
            assert_eq!(active, 1, "the preserved pod's execution stays tracked");
            let (state, _, pod_uid, pod_ip) = execution_row(&db.pool, sandbox_id, 1).await?;
            assert_eq!(
                (state.as_str(), pod_uid, pod_ip.as_deref()),
                (
                    "running",
                    Some(format!("{pod_name}-uid")),
                    Some("127.0.0.1")
                )
            );
            assert_eq!(substrate.cancel_tracker.current_count(), 0);
        }
        ExpectedEnd::TornDown(error) => {
            let outcome = outcome.err().ok_or("expected the create to fail")?;
            assert!(
                error.matches(&outcome),
                "expected {error:?}, got {outcome:?}"
            );
            let [delete] = deletes.as_slice() else {
                panic!("expected one pod delete, got {deletes:?}");
            };
            assert_eq!(delete.path, pod_path(&pod_name));
            assert_eq!(active, 0, "the execution must be retired");
            assert_eq!(
                substrate.cancel_tracker.current_count(),
                0,
                "a synchronous cleanup is not a cancellation"
            );
        }
        ExpectedEnd::CleanupUnconfirmed(error) => {
            let outcome = outcome.err().ok_or("expected the create to fail")?;
            assert!(
                error.matches(&outcome),
                "expected {error:?}, got {outcome:?}"
            );
            let [delete] = deletes.as_slice() else {
                panic!("expected one pod delete attempt, got {deletes:?}");
            };
            assert_eq!(delete.path, pod_path(&pod_name));
            assert_eq!(
                active, 1,
                "an unconfirmed cleanup DELETE must keep the execution tracked for reconciliation"
            );
            let pending_attempts: i64 = sqlx::query_scalar(sql!(
                "SELECT COUNT(activation_attempt_id)
                   FROM sandbox_k8s_executions
                  WHERE sandbox_id = $1 AND active"
            ))
            .bind(sandbox_id)
            .fetch_one(&db.pool)
            .await?;
            assert_eq!(
                pending_attempts, 0,
                "unconfirmed cleanup must release its activation_attempt_id lease"
            );
            assert_eq!(
                substrate.cancel_tracker.current_count(),
                0,
                "a synchronous cleanup attempt is not a client cancellation"
            );
        }
        ExpectedEnd::Deferred(error) => {
            let outcome = outcome.err().ok_or("expected the create to fail")?;
            assert!(
                error.matches(&outcome),
                "expected {error:?}, got {outcome:?}"
            );
            assert!(deletes.is_empty(), "nothing may be deleted: {deletes:?}");
            assert_eq!(
                active, 1,
                "the claim is left for the orphaned-sandbox reconciler"
            );
            assert_eq!(
                substrate.cancel_tracker.current_count(),
                1,
                "the deferred cleanup still counts toward cancel-storm backpressure"
            );
        }
    }
    Ok(())
}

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
    if !crate::test_support::enter_sim_worker_process_with_owned_token_files_and(&[(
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
    insert_test_sandbox_row(&db.pool, sandbox_id, "creating").await?;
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
    let release_pod_get = Arc::new(tokio::sync::Notify::new());
    let pod_get_released = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let release_refusal = Arc::new(tokio::sync::Notify::new());
    let refusal_released = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let rejections: Arc<OnceLock<super::super::pod_sandbox_rejections::PodSandboxRejections>> =
        Arc::default();
    let sentinel: Arc<Mutex<Option<super::super::pod_sandbox_rejections::RejectionWait>>> =
        Arc::default();
    let sentinel_observed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let sentinel_notify = Arc::new(tokio::sync::Notify::new());
    let pod_watch_opened = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let pod_watch_notify = Arc::new(tokio::sync::Notify::new());
    let pod_watch_senders: Arc<Mutex<Vec<tokio::sync::mpsc::UnboundedSender<serde_json::Value>>>> =
        Arc::default();
    let event_watches = Arc::new(AtomicUsize::new(0));
    let reply_pod_name = Arc::clone(&pod_name);
    let reply_post_returned_at = Arc::clone(&post_returned_at);
    let reply_pod_gets = Arc::clone(&pod_gets);
    let reply_release_pod_get = Arc::clone(&release_pod_get);
    let reply_pod_get_released = Arc::clone(&pod_get_released);
    let reply_release_refusal = Arc::clone(&release_refusal);
    let reply_refusal_released = Arc::clone(&refusal_released);
    let reply_rejections = Arc::clone(&rejections);
    let reply_sentinel = Arc::clone(&sentinel);
    let reply_sentinel_observed = Arc::clone(&sentinel_observed);
    let reply_sentinel_notify = Arc::clone(&sentinel_notify);
    let reply_pod_watch_opened = Arc::clone(&pod_watch_opened);
    let reply_pod_watch_notify = Arc::clone(&pod_watch_notify);
    let reply_pod_watch_senders = Arc::clone(&pod_watch_senders);
    let reply_event_watches = Arc::clone(&event_watches);
    let (client, log) = scripted_kube_client_async(move |request| {
        let pod_name = Arc::clone(&reply_pod_name);
        let post_returned_at = Arc::clone(&reply_post_returned_at);
        let pod_gets = Arc::clone(&reply_pod_gets);
        let release_pod_get = Arc::clone(&reply_release_pod_get);
        let pod_get_released = Arc::clone(&reply_pod_get_released);
        let release_refusal = Arc::clone(&reply_release_refusal);
        let refusal_released = Arc::clone(&reply_refusal_released);
        let rejections = Arc::clone(&reply_rejections);
        let sentinel = Arc::clone(&reply_sentinel);
        let sentinel_observed = Arc::clone(&reply_sentinel_observed);
        let sentinel_notify = Arc::clone(&reply_sentinel_notify);
        let pod_watch_opened = Arc::clone(&reply_pod_watch_opened);
        let pod_watch_notify = Arc::clone(&reply_pod_watch_notify);
        let pod_watch_senders = Arc::clone(&reply_pod_watch_senders);
        let event_watches = Arc::clone(&reply_event_watches);
        async move {
            let name = pod_name.lock().unwrap().clone();
            let pending_pod_obj = |name: &str| {
                sandbox_pod(name, &format!("{name}-uid"), sandbox_id, 1, "Pending", None)
            };
            let pending_pod = |name: &str| pod_reply(&pending_pod_obj(name));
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
                // The per-pod watch delivers the initial `Pending` snapshot at
                // `resourceVersion="0"`, then stays open without reporting an IP.
                Method::GET if request.path == PODS_PATH => {
                    let name = name.as_deref().expect("the pod was created");
                    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
                    let _ = tx.send(serde_json::json!({
                        "type": "ADDED",
                        "object": pending_pod_obj(name),
                    }));
                    pod_watch_senders.lock().unwrap().push(tx);
                    pod_watch_opened.store(true, Ordering::SeqCst);
                    pod_watch_notify.notify_waiters();
                    KubeReply::WatchStream(rx)
                }
                Method::GET if name.as_deref().map(pod_path).as_ref() == Some(&request.path) => {
                    let name = name.as_deref().expect("the pod was created");
                    if release_on_pod_get && pod_gets.fetch_add(1, Ordering::SeqCst) == 0 {
                        if let Err(reply) = observe_released_refusal(name).await {
                            return reply;
                        }
                        if fails_fast {
                            KubeReply::Hang
                        } else {
                            loop {
                                let notified = release_pod_get.notified();
                                tokio::pin!(notified);
                                notified.as_mut().enable();
                                if pod_get_released.load(Ordering::SeqCst) {
                                    break pod_state(name);
                                }
                                notified.await;
                            }
                        }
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
            pod_get_released.store(true, Ordering::SeqCst);
            release_pod_get.notify_waiters();
        }
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let notified = pod_watch_notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if pod_watch_opened.load(Ordering::SeqCst) {
                    break Ok::<(), String>(());
                }
                tokio::select! {
                    res = &mut create_fut => {
                        break Err(format!(
                            "create settled before entering the pod readiness watch: {:?}",
                            res.err()
                        ));
                    }
                    () = &mut notified => {}
                }
            }
        })
        .await
        .map_err(|_| "non-fail-fast create must enter the pod readiness watch")??;
        let during_watch =
            std::future::poll_fn(|cx| std::task::Poll::Ready(create_fut.as_mut().poll(cx))).await;
        if let std::task::Poll::Ready(res) = during_watch {
            return Err(format!(
                "non-fail-fast refusal must keep waiting in the pod readiness watch: {:?}",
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
        assert!(
            Instant::now() < before_deadline,
            "watch setup overran the {readiness_timeout:?} readiness budget"
        );
        tokio::select! {
            res = &mut create_fut => {
                tokio::time::resume();
                return Err(format!(
                    "non-fail-fast refusal settled before its {readiness_timeout:?} readiness deadline: {:?}",
                    res.err()
                )
                .into());
            }
            () = tokio::time::sleep_until(before_deadline) => {}
        }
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
    insert_test_sandbox_row(&db.pool, sandbox_id, "creating").await?;
    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions
             (sandbox_id, generation, pod_name, pod_namespace, pod_uid, state, active)
         VALUES ($1, 1, $2, 'space', $3, 'running', TRUE)"
    ))
    .bind(sandbox_id)
    .bind(pod_name)
    .bind(pod_uid)
    .execute(&db.pool)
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

    let pod_watch_opened = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let pod_watch_notify = Arc::new(tokio::sync::Notify::new());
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
            let opened = Arc::clone(&pod_watch_opened);
            let notify = Arc::clone(&pod_watch_notify);
            let (client, _) = scripted_kube_client(move |request| {
                if request.method == Method::GET && request.path == pod_path(pod_name) {
                    pod_reply(&pending)
                } else if request.method == Method::GET && request.path == PODS_PATH {
                    opened.store(true, Ordering::SeqCst);
                    notify.notify_waiters();
                    KubeReply::Hang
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
    let target = super::super::wait_ready::PodProxyWaitTarget {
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
            super::super::wait_ready::PodProxyWaitPhase::Create,
            Some(&refusal),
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
                        let notified = pod_watch_notify.notified();
                        tokio::pin!(notified);
                        notified.as_mut().enable();
                        if pod_watch_opened.load(Ordering::SeqCst) {
                            break Ok(());
                        }
                        tokio::select! {
                            res = &mut wait_fut => {
                                break Err(format!(
                                    "wait finished before pod watch opened: {res:?}"
                                ));
                            }
                            () = &mut notified => {}
                        }
                    }
                })
                .await
                .map_err(|_| "pod watch must open before deadline".to_owned())??;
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
            Ok(Some((pod_ip, super::super::support::PodIpSource::Published))),
        ) => assert_eq!(pod_ip.to_string(), "127.0.0.1"),
        (_, other) => panic!("{boundary:?}: unexpected outcome {other:?}"),
    }
    Ok(())
}

// ── joined create ───────────────────────────────────────────────────────────

#[derive(Debug, Clone, Copy)]
enum OwnerPod {
    /// The owner's pod is running and its proxy reachable.
    Reachable,
    /// Readiness completes via the per-pod watch while `pod_store` still holds
    /// the initial unscheduled `Pending` pod (`spec.nodeName == None`).
    ReachableStaleUnscheduledCache,
    /// The owner's pod is reachable, but its guest never answers a create
    /// that waits for it.
    ReachableGuestSilent,
    /// The owner's pod never gets an IP.
    NeverAssigned,
    /// Readiness pod GET hits apiserver `429` while the owner's pod stays live.
    ApiserverThrottled,
    /// Post-readiness fallback pod GET observes a replacement UID rather than
    /// the owner's pod, so `create_join` must refuse to record its placement.
    ReplacedUidOnFallbackGet,
    /// Reflector watch is unhealthy while `pod_store` holds a stale scheduled
    /// `Running` pod on another cached node; `create_join` must bypass
    /// `lookup_sandbox_pod` and resolve `WORKER_NODE` via bounded pod `GET`.
    DegradedReflectorStaleNodeCache,
}

/// A create that finds another create's activation in flight joins it rather
/// than creating a pod: it returns the owner's pod once that pod is
/// reachable, without a lease of its own, and when the owner's pod never
/// becomes reachable it times out within the create budget, leaving the
/// owner's execution and activation untouched. A create that waits for the
/// guest, and whose guest does not answer in time, returns the owner's
/// reachable pod as started but not command-ready rather than failing; its
/// caller would delete the sandbox the owner is starting on a failure.
#[rstest::rstest]
#[case::returns_the_owners_reachable_pod(OwnerPod::Reachable)]
#[case::bypasses_stale_unscheduled_cache_for_owner_placement(
    OwnerPod::ReachableStaleUnscheduledCache
)]
#[case::keeps_the_owners_pod_when_its_guest_is_slow(OwnerPod::ReachableGuestSilent)]
#[case::times_out_without_disturbing_the_owner(OwnerPod::NeverAssigned)]
#[case::demotes_throttled_pod_get_without_disturbing_the_owner(OwnerPod::ApiserverThrottled)]
#[case::rejects_foreign_uid_on_fallback_pod_get(OwnerPod::ReplacedUidOnFallbackGet)]
#[case::bypasses_degraded_reflector_scheduled_cache_for_owner_placement(
    OwnerPod::DegradedReflectorStaleNodeCache
)]
#[tokio::test(flavor = "current_thread")]
async fn joined_create_waits_on_the_owners_pod(#[case] owner_pod: OwnerPod) -> TestResult {
    if !crate::test_support::enter_sim_worker_process_with_owned_token_files() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    insert_test_sandbox_row(&db.pool, sandbox_id, "creating").await?;
    let worker = match owner_pod {
        OwnerPod::ReachableGuestSilent => {
            start_scripted_worker(ScriptedWorkerConfig::new([(
                SPACED_WAIT_READY,
                ScriptedReply::Hang,
            )]))
            .await?
        }
        OwnerPod::Reachable
        | OwnerPod::ReachableStaleUnscheduledCache
        | OwnerPod::ReplacedUidOnFallbackGet
        | OwnerPod::DegradedReflectorStaleNodeCache
        | OwnerPod::NeverAssigned
        | OwnerPod::ApiserverThrottled => {
            start_scripted_worker(ScriptedWorkerConfig::new([])).await?
        }
    };
    let pod_name: Arc<Mutex<Option<String>>> = Arc::default();
    let reply_pod_name = Arc::clone(&pod_name);
    let (client, log) = scripted_kube_client_async(move |request| {
        let pod_name = reply_pod_name.lock().unwrap().clone();
        async move {
            match (request.method, pod_name) {
                (Method::GET, Some(pod_name)) if request.path == pod_path(&pod_name) => {
                    match owner_pod {
                        OwnerPod::Reachable
                        | OwnerPod::ReachableStaleUnscheduledCache
                        | OwnerPod::DegradedReflectorStaleNodeCache
                        | OwnerPod::ReachableGuestSilent => {
                            pod_reply(&running_pod(&pod_name, sandbox_id, Some(WORKER_NODE)))
                        }
                        OwnerPod::ReplacedUidOnFallbackGet => {
                            let mut foreign =
                                running_pod(&pod_name, sandbox_id, Some("foreign-node"));
                            foreign.metadata.uid = Some("foreign-uid".to_string());
                            pod_reply(&foreign)
                        }
                        OwnerPod::NeverAssigned => pod_reply(&sandbox_pod(
                            &pod_name,
                            &format!("{pod_name}-uid"),
                            sandbox_id,
                            1,
                            "Pending",
                            None,
                        )),
                        OwnerPod::ApiserverThrottled => {
                            kube_status(StatusCode::TOO_MANY_REQUESTS, "TooManyRequests")
                        }
                    }
                }
                (Method::GET, Some(pod_name))
                    if request.path == PODS_PATH
                        && matches!(
                            owner_pod,
                            OwnerPod::ReachableStaleUnscheduledCache
                                | OwnerPod::ReplacedUidOnFallbackGet
                        ) =>
                {
                    KubeReply::WatchEvents(vec![serde_json::json!({
                        "type": "MODIFIED",
                        "object": running_pod(&pod_name, sandbox_id, Some(WORKER_NODE)),
                    })])
                }
                // The per-pod watch never reports an IP; for `ApiserverThrottled`
                // it ends cleanly so the fallback readiness `GET` hits `429`.
                (Method::GET, _) if request.path == PODS_PATH => match owner_pod {
                    OwnerPod::ApiserverThrottled | OwnerPod::DegradedReflectorStaleNodeCache => {
                        KubeReply::WatchEvents(vec![])
                    }
                    OwnerPod::Reachable
                    | OwnerPod::ReachableStaleUnscheduledCache
                    | OwnerPod::ReplacedUidOnFallbackGet
                    | OwnerPod::ReachableGuestSilent
                    | OwnerPod::NeverAssigned => KubeReply::Hang,
                },
                _ => kube_status(StatusCode::BAD_REQUEST, "BadRequest"),
            }
        }
    });
    let expected_pod_name = K8sStore::execution_pod_name(sandbox_id, 1);
    let cached_pods = match owner_pod {
        OwnerPod::ReachableStaleUnscheduledCache | OwnerPod::ReplacedUidOnFallbackGet => {
            let mut unscheduled = sandbox_pod(
                &expected_pod_name,
                &format!("{expected_pod_name}-uid"),
                sandbox_id,
                1,
                "Pending",
                None,
            );
            unscheduled
                .spec
                .as_mut()
                .expect("sandbox pod has a spec")
                .node_name = None;
            vec![unscheduled]
        }
        OwnerPod::DegradedReflectorStaleNodeCache => {
            vec![running_pod(
                &expected_pod_name,
                sandbox_id,
                Some("stale-cached-node"),
            )]
        }
        OwnerPod::Reachable
        | OwnerPod::ReachableGuestSilent
        | OwnerPod::NeverAssigned
        | OwnerPod::ApiserverThrottled => Vec::new(),
    };
    let mut cached_nodes = vec![worker_node()];
    if matches!(owner_pod, OwnerPod::DegradedReflectorStaleNodeCache) {
        let mut stale_node = worker_node();
        stale_node.metadata.name = Some("stale-cached-node".to_string());
        stale_node.metadata.uid = Some("stale-cached-node-uid".to_string());
        cached_nodes.push(stale_node);
    }
    let mut substrate =
        substrate_with_inventory_caches_and_pool(cached_pods, cached_nodes, db.pool.clone());
    substrate.k8s.client = client;
    substrate.k8s.sandbox_proxy_port = worker.port;
    substrate.budgets = test_create_budgets(substrate.budgets);
    // A phase timeout far past the budget, so only the create budget can end
    // the joined wait.
    substrate.k8s.create_data_plane_ready_timeout = Duration::from_secs(60);
    if matches!(
        owner_pod,
        OwnerPod::ApiserverThrottled
            | OwnerPod::ReachableStaleUnscheduledCache
            | OwnerPod::ReplacedUidOnFallbackGet
            | OwnerPod::DegradedReflectorStaleNodeCache
    ) {
        substrate.budgets = phase_ending_budgets(substrate.budgets);
    }
    if matches!(owner_pod, OwnerPod::DegradedReflectorStaleNodeCache) {
        substrate.pod_client_index.mark_watch_error();
    }

    // Another create owns the activation.
    let owner_attempt = SandboxActivationAttemptId::new();
    let owner = substrate
        .store
        .begin_activation_execution_row(
            sandbox_id,
            owner_attempt,
            SandboxTransitionTargetState::Started,
        )
        .await?;
    *pod_name.lock().unwrap() = Some(owner.pod_name.clone());
    match owner_pod {
        OwnerPod::Reachable | OwnerPod::ReachableGuestSilent => {
            substrate
                .store
                .persist_pod_metadata(
                    sandbox_id,
                    owner.generation,
                    Some(&format!("{}-uid", owner.pod_name)),
                    Some("127.0.0.1"),
                    None,
                )
                .await?;
        }
        OwnerPod::ApiserverThrottled
        | OwnerPod::ReachableStaleUnscheduledCache
        | OwnerPod::ReplacedUidOnFallbackGet
        | OwnerPod::DegradedReflectorStaleNodeCache => {
            substrate
                .store
                .persist_pod_metadata(
                    sandbox_id,
                    owner.generation,
                    Some(&format!("{}-uid", owner.pod_name)),
                    None,
                    None,
                )
                .await?;
        }
        OwnerPod::NeverAssigned => {}
    }
    let inputs = CreateInputs::new();
    let template_ref = inputs.template_ref();
    let mut request = inputs.create_request(sandbox_id, &template_ref);
    if let OwnerPod::ReachableGuestSilent = owner_pod {
        request.wait_until_ready = true;
        request.command_ready_wait = Some(Duration::from_millis(200));
    }

    let started = Instant::now();
    let outcome =
        tokio::time::timeout(Duration::from_secs(10), substrate.create_execution(request))
            .await
            .map_err(|_| format!("{owner_pod:?}: the joined create must end"))?;

    assert!(
        requests_matching(&log, &Method::POST).is_empty()
            && requests_matching(&log, &Method::DELETE).is_empty(),
        "{owner_pod:?}: a joined create neither creates nor deletes a pod"
    );
    assert_eq!(
        active_attempt(&db.pool, sandbox_id).await?,
        Some(owner_attempt.as_uuid()),
        "{owner_pod:?}: the owner keeps its activation"
    );
    assert!(
        substrate.task_tracker.is_empty(),
        "{owner_pod:?}: a joined create leaves nothing running in the background"
    );
    match owner_pod {
        OwnerPod::Reachable
        | OwnerPod::ReachableStaleUnscheduledCache
        | OwnerPod::DegradedReflectorStaleNodeCache => {
            let outcome =
                outcome.map_err(|error| format!("expected a joined create: {error:?}"))?;
            assert!(
                outcome.lease_completion.is_none(),
                "the lease is the owner's"
            );
            assert_eq!(outcome.initial_lifecycle, "started");
            assert_eq!(outcome.active_node_id, Some(worker_node_id()));
            assert!(outcome.command_ready);
            let binding = outcome
                .binding
                .ok_or("a joined create returns the owner's binding")?;
            assert_eq!(
                binding.execution_object_id,
                format!("{}-uid", owner.pod_name)
            );
            assert_eq!(binding.execution_generation, 1);
            if matches!(owner_pod, OwnerPod::ReachableStaleUnscheduledCache) {
                assert!(
                    requests_matching(&log, &Method::GET)
                        .iter()
                        .any(|r| r.path == pod_path(&owner.pod_name)),
                    "joined create must bypass stale unscheduled cache entry with bounded pod GET"
                );
            }
            if matches!(owner_pod, OwnerPod::DegradedReflectorStaleNodeCache) {
                let named_gets = requests_matching(&log, &Method::GET)
                    .into_iter()
                    .filter(|r| r.path == pod_path(&owner.pod_name))
                    .count();
                assert!(
                    named_gets >= 2,
                    "degraded reflector must bypass post-readiness lookup_sandbox_pod and issue a fresh pod GET, got {named_gets}"
                );
            }
        }
        OwnerPod::ReachableGuestSilent => {
            let outcome = outcome
                .map_err(|error| format!("expected the owner's pod, not yet ready: {error:?}"))?;
            assert!(
                outcome.lease_completion.is_none(),
                "the lease is the owner's"
            );
            assert_eq!(outcome.initial_lifecycle, "started");
            assert_eq!(outcome.active_node_id, Some(worker_node_id()));
            assert!(!outcome.command_ready, "the guest never answered");
            assert!(outcome.binding.is_none());
            assert_eq!(active_execution_count(&db.pool, sandbox_id).await?, 1);
            // A guest probe that outlived the create's 200 ms wait would hold
            // it for a whole probe timeout.
            let elapsed = started.elapsed();
            assert!(
                elapsed < START_WAIT_COMMAND_PROBE_TIMEOUT,
                "the create's own wait ends it: {elapsed:?}"
            );
        }
        OwnerPod::NeverAssigned => {
            let outcome = outcome
                .err()
                .ok_or("expected the joined create to time out")?;
            assert!(
                matches!(
                    outcome,
                    SubstrateError::Timeout {
                        phase: Some(WaitReadyTimeoutPhase::PodNeverReady),
                        ..
                    }
                ),
                "{outcome:?}"
            );
            let elapsed = started.elapsed();
            assert!(
                elapsed < Duration::from_secs(5),
                "the create budget, not the data-plane timeout, must end the wait: {elapsed:?}"
            );
            assert_eq!(active_execution_count(&db.pool, sandbox_id).await?, 1);
        }
        OwnerPod::ApiserverThrottled => {
            let outcome = outcome
                .err()
                .ok_or("expected the joined create to fail fast on 429")?;
            let SubstrateError::Failed { message } = &outcome else {
                panic!(
                    "joined create must demote Unavailable to Failed without pod cleanup: {outcome:?}"
                );
            };
            assert!(
                message.contains("TooManyRequests"),
                "joined create must surface the throttled pod GET cause: {message}"
            );
            let named_gets = requests_matching(&log, &Method::GET)
                .into_iter()
                .filter(|r| r.path == pod_path(&owner.pod_name))
                .count();
            assert_eq!(named_gets, 1, "expected 1 named pod GET before fail-fast");
            let mut tx = db.pool.begin().await?;
            assert!(
                !pplx_space_sandbox_store::create::delete_failed_create_if_unclaimed(
                    &mut *tx, sandbox_id,
                )
                .await?,
                "failed joined create must not delete the owner's claimed sandbox row"
            );
            tx.commit().await?;
            assert_eq!(active_execution_count(&db.pool, sandbox_id).await?, 1);
        }
        OwnerPod::ReplacedUidOnFallbackGet => {
            let outcome = outcome
                .err()
                .ok_or("expected the joined create to reject a foreign UID on fallback GET")?;
            let SubstrateError::Failed { message } = &outcome else {
                panic!("joined create must fail when fallback pod UID mismatches: {outcome:?}");
            };
            assert!(
                message.contains("disappeared or was replaced"),
                "unexpected joined create failure message: {message}"
            );
            let k8s_node: Option<String> = sqlx::query_scalar(sql!(
                "SELECT k8s_node_name FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active"
            ))
            .bind(sandbox_id)
            .fetch_one(&db.pool)
            .await?;
            assert_eq!(
                k8s_node.as_deref(),
                Some(WORKER_NODE),
                "joined create must not overwrite owner node placement with foreign-node from a mismatched pod UID"
            );
        }
    }
    Ok(())
}
