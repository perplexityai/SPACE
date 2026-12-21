//! `create_execution` after its pod exists: the arms that run when the
//! readiness wait fails, and a create that joins an activation already in
//! flight.
//!
//! The substrate's [`SubstrateBudgets`] are shortened so the readiness waits
//! and preserve decisions finish quickly without changing Postgres or the
//! scripted apiserver and worker.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use axum::http::{Method, StatusCode};
use futures_util::FutureExt as _;
use k8s_openapi::api::core::v1::{Node, NodeAddress, NodeStatus};
use pplx_space_accounts::NodeId;
use pplx_space_node_api_sim::{
    CallObserver, ScriptedReply, ScriptedWorker, ScriptedWorkerConfig, start_scripted_worker,
};
use pplx_space_sandbox_model::{SandboxActivationAttemptId, SandboxTransitionTargetState};
use sqlx::{Postgres, Transaction};

use super::super::test_fixtures::substrate_with_inventory_caches_and_pool;
use super::super::test_fixtures::{
    KubeReply, KubeRequest, kube_status, pod_path, pod_reply, requests_matching,
    scripted_kube_client, scripted_kube_client_async,
};
use super::*;
use pplx_space_sandbox_test_fixtures::insert_unplaced_k8s_sandbox;

const SPACED_WAIT_READY: &str = "WorkerApi/SpacedWaitReady";
const PODS_PATH: &str = "/api/v1/namespaces/space/pods";
/// A node the apiserver names but the substrate's node cache does not hold.
const UNCACHED_NODE: &str = "node-uncached";

/// The shortened preserve decision. A preservable pod's decision is a
/// reflector miss, one apiserver GET and a node-cache lookup, all in process.
const TEST_PRESERVE_DECISION: Duration = Duration::from_millis(500);

/// Shortened create budgets over the test substrate's `base`: the inner
/// readiness phases get 300 ms and the outer budget fires 300 ms later. A
/// readiness wait parked on node discovery reaches it after the test
/// substrate's short reflector wait, well inside the outer budget.
fn test_create_budgets(base: SubstrateBudgets) -> SubstrateBudgets {
    SubstrateBudgets {
        create_ready: Duration::from_millis(600),
        create_ready_phase_margin: Duration::from_millis(300),
        preserve_decision: TEST_PRESERVE_DECISION,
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
    Ok(pplx_space_sandbox_store::k8s_executions::active_execution(
        pool,
        sandbox_id,
        IGNORED_AGE_SECS,
    )
    .await?
    .ok_or("no active execution")?
    .activation_attempt_id
    .map(|attempt| attempt.as_uuid()))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum StalledGetOutcome {
    ReadyOnReflector,
    ReadyOnFallbackGet,
    PhaseElapsed,
}

#[rstest::rstest]
#[case::reflector_observes_the_running_pod_without_pod_get(StalledGetOutcome::ReadyOnReflector)]
#[case::degraded_fallback_recovers_after_a_stalled_get(StalledGetOutcome::ReadyOnFallbackGet)]
#[case::the_phase_deadline_preempts_the_get(StalledGetOutcome::PhaseElapsed)]
#[tokio::test(flavor = "current_thread")]
async fn create_bounds_stalled_readiness_pod_gets(
    #[case] expected: StalledGetOutcome,
) -> TestResult {
    if !pplx_space_node_api_sim::enter_sim_worker_process_with_owned_token_files() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "creating").await?;
    let worker = start_scripted_worker(ScriptedWorkerConfig::new([])).await?;
    let (pod_store, pod_indexes, writer) = super::super::sandbox_pod_view::sandbox_pod_cache();
    let writer = Arc::new(Mutex::new(writer));
    let (pod_events, events_tx, _subscribed) =
        super::super::pod_reflector::PodEvents::for_test_with_sender();
    let pod_reflector_ready = super::super::pod_reflector::ReflectorReady::new();
    if expected == StalledGetOutcome::ReadyOnReflector {
        let mut guard = writer.lock().unwrap();
        guard.apply_watcher_event(&kube::runtime::watcher::Event::Init);
        guard.apply_watcher_event(&kube::runtime::watcher::Event::InitDone);
        pod_reflector_ready.mark_ready();
    }
    let pod_name = Arc::new(Mutex::new(String::new()));
    let reply_pod_name = Arc::clone(&pod_name);
    let reply_writer = Arc::clone(&writer);
    let reply_events_tx = events_tx.clone();
    let pod_gets = AtomicUsize::new(0);
    let (client, log) = scripted_kube_client(move |request| {
        let mut pod_name = reply_pod_name.lock().unwrap();
        match request.method {
            Method::POST if request.path == PODS_PATH => {
                *pod_name = requested_pod_name(request);
                let created_name = pod_name.clone();
                let pending = sandbox_pod(
                    &created_name,
                    &format!("{created_name}-uid"),
                    sandbox_id,
                    1,
                    "Pending",
                    None,
                );
                if expected == StalledGetOutcome::ReadyOnReflector {
                    let writer = Arc::clone(&reply_writer);
                    let events_tx = reply_events_tx.clone();
                    tokio::spawn(async move {
                        tokio::task::yield_now().await;
                        let ready = running_pod(&created_name, sandbox_id, Some(WORKER_NODE));
                        writer.lock().unwrap().apply_watcher_event(
                            &kube::runtime::watcher::Event::Apply(ready.into()),
                        );
                        let _ = events_tx.send(super::super::pod_reflector::PodEventSignal::Pod(
                            created_name,
                        ));
                    });
                }
                pod_reply(&pending)
            }
            Method::GET if request.path == pod_path(&pod_name) => {
                let attempt = pod_gets.fetch_add(1, Ordering::Relaxed);
                if attempt == 0 {
                    KubeReply::Hang
                } else if expected == StalledGetOutcome::PhaseElapsed {
                    kube_status(StatusCode::NOT_FOUND, "NotFound")
                } else {
                    pod_reply(&running_pod(&pod_name, sandbox_id, Some(WORKER_NODE)))
                }
            }
            _ => kube_status(StatusCode::BAD_REQUEST, "BadRequest"),
        }
    });
    let mut substrate = substrate_on(db.pool.clone(), client, &worker);
    substrate.pod_store = pod_store;
    substrate.pod_network_slots = pod_indexes.network_slots;
    substrate.pod_client_index = pod_indexes.client_pods;
    substrate.pod_reflector_ready = pod_reflector_ready;
    substrate.pod_events = pod_events;
    if expected == StalledGetOutcome::PhaseElapsed {
        substrate.budgets.readiness_pod_get = Duration::from_secs(1);
    } else {
        substrate.budgets.create_ready = Duration::from_millis(1_300);
        substrate.budgets.readiness_pod_get = Duration::from_millis(40);
    }
    let inputs = CreateInputs::new();
    let template_ref = inputs.template_ref();
    let mut request = inputs.create_request(sandbox_id, &template_ref);
    request.wait_until_ready = false;

    let outcome = tokio::time::timeout(Duration::from_secs(2), substrate.create_execution(request))
        .await
        .map_err(|_| "create exceeded its readiness and cleanup budgets")?;
    let gets = requests_matching(&log, &Method::GET);
    let watched = gets.iter().any(|r| r.path == PODS_PATH);
    assert!(!watched, "pre-IP readiness must never open a per-pod watch");
    let pod_name = pod_name.lock().unwrap();
    let named_pod_path = pod_path(&pod_name);
    let pod_get_count = gets.iter().filter(|r| r.path == named_pod_path).count();
    match expected {
        StalledGetOutcome::PhaseElapsed => {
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
            // 1 readiness fallback GET preempted by the phase deadline + 1
            // preserve-decision GET (`NotFound`) on the failure path.
            assert_eq!(pod_get_count, 2);
        }
        StalledGetOutcome::ReadyOnReflector => {
            let outcome = outcome?;
            assert_eq!(outcome.active_node_id, Some(worker_node_id()));
            assert!(
                outcome.binding.is_some(),
                "create must observe a reachable pod"
            );
            assert_eq!(
                pod_get_count, 0,
                "healthy reflector readiness must not GET the pod"
            );
        }
        StalledGetOutcome::ReadyOnFallbackGet => {
            let outcome = outcome?;
            assert_eq!(outcome.active_node_id, Some(worker_node_id()));
            assert!(
                outcome.binding.is_some(),
                "create must observe a reachable pod"
            );
            assert!(
                pod_get_count >= 2,
                "degraded fallback must retry after the stalled GET: {pod_get_count}"
            );
        }
    }
    assert!(requests_matching(&log, &Method::DELETE).is_empty());
    Ok(())
}

// ── readiness failure ───────────────────────────────────────────────────────

/// How the readiness wait of a create whose pod was accepted fails.
#[derive(Debug, Clone, Copy)]
enum ReadinessFailure {
    /// Discovering the assigned node on a cache miss never answers. Only
    /// the outer create budget ends that wait, with no timeout phase.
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
    /// Initial pod metadata persists, advancing `updated_at`, and readiness
    /// placement then loses a lock race until the cleanup delete arrives.
    LockContentionAfterMetadata,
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
    /// Gone.
    Absent,
}

#[derive(Debug, Clone, Copy)]
enum CleanupDelete {
    Accepted,
    SupersededUid,
    SupersededUidAccepted,
    SupersededUidNotFound,
    SupersededUidBeforeDb,
    Rejected,
    ContendedOwnership,
}

impl CleanupDelete {
    fn records_successor_uid(self) -> bool {
        matches!(
            self,
            Self::SupersededUid | Self::SupersededUidAccepted | Self::SupersededUidNotFound
        )
    }
}

#[derive(Debug, Clone, Copy)]
enum ExpectedEnd {
    /// Returned as started on the worker node, without readiness; the pod
    /// and its execution are kept.
    PreservedOnNode,
    /// The pod is deleted, its execution retired, and the error returned.
    TornDown(ExpectedError),
    /// Nothing is deleted or retired: cleanup is left to reconciliation, and
    /// the error returned.
    Deferred(ExpectedError),
    /// Ownership verification contended during cleanup: nothing is deleted or
    /// retired, cancel-storm backpressure stays untouched, and the error is
    /// demoted.
    ContendedCleanup(ExpectedError),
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
    contended_acquires: std::sync::atomic::AtomicUsize,
    /// Held from the pod create to the cleanup ownership check in the contention case.
    table_lock: tokio::sync::Mutex<Option<Transaction<'static, Postgres>>>,
}

impl ApiserverState {
    async fn release_table_lock(&self) {
        if let Some(lock) = self.table_lock.lock().await.take() {
            lock.rollback()
                .await
                .expect("release the execution table lock");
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
#[case::slow_preserve_decision_tears_down(
    ReadinessFailure::OuterBudget,
    PodAfterFailure::ScheduledOnUncachedNode,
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
#[case::contention_after_metadata_with_accepted_cleanup_stays_retryable(
    ReadinessFailure::LockContentionAfterMetadata,
    PodAfterFailure::ScheduledReachable,
    CleanupDelete::Accepted,
    ExpectedEnd::TornDown(ExpectedError::LockContention)
)]
#[case::contention_with_superseded_uid_cleanup_is_demoted_and_keeps_successor(
    ReadinessFailure::LockContention,
    PodAfterFailure::ScheduledReachable,
    CleanupDelete::SupersededUid,
    ExpectedEnd::TornDown(ExpectedError::Failed)
)]
#[case::contention_with_superseded_uid_and_accepted_delete_is_demoted(
    ReadinessFailure::LockContention,
    PodAfterFailure::ScheduledReachable,
    CleanupDelete::SupersededUidAccepted,
    ExpectedEnd::TornDown(ExpectedError::Failed)
)]
#[case::contention_with_superseded_uid_and_not_found_delete_is_demoted(
    ReadinessFailure::LockContention,
    PodAfterFailure::ScheduledReachable,
    CleanupDelete::SupersededUidNotFound,
    ExpectedEnd::TornDown(ExpectedError::Failed)
)]
#[case::contention_with_apiserver_first_superseded_uid_cleanup_is_demoted(
    ReadinessFailure::LockContention,
    PodAfterFailure::ScheduledReachable,
    CleanupDelete::SupersededUidBeforeDb,
    ExpectedEnd::TornDown(ExpectedError::Failed)
)]
#[case::contention_with_rejected_cleanup_is_demoted(
    ReadinessFailure::LockContention,
    PodAfterFailure::ScheduledReachable,
    CleanupDelete::Rejected,
    ExpectedEnd::TornDown(ExpectedError::Failed)
)]
#[case::contention_during_cleanup_ownership_skips_delete_and_demotes(
    ReadinessFailure::LockContention,
    PodAfterFailure::ScheduledReachable,
    CleanupDelete::ContendedOwnership,
    ExpectedEnd::ContendedCleanup(ExpectedError::Failed)
)]
#[tokio::test(flavor = "current_thread")]
async fn create_readiness_failure_keeps_or_releases_only_what_its_arm_owns(
    #[case] failure: ReadinessFailure,
    #[case] pod_after_failure: PodAfterFailure,
    #[case] cleanup_delete: CleanupDelete,
    #[case] expected: ExpectedEnd,
) -> TestResult {
    if !pplx_space_node_api_sim::enter_sim_worker_process_with_owned_token_files() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "creating").await?;

    let state = Arc::new(ApiserverState::default());
    let probe_reply = match failure {
        ReadinessFailure::NodeMgrUnavailable => {
            ScriptedReply::Status(tonic::Status::unavailable("node-mgr unreachable"))
        }
        // Readiness fails before any probe, or no probe answers.
        ReadinessFailure::OuterBudget
        | ReadinessFailure::LockContention
        | ReadinessFailure::LockContentionAfterMetadata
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
                            return pod_reply(&running_pod(
                                &pod_name,
                                sandbox_id,
                                Some(UNCACHED_NODE),
                            ));
                        }
                        ReadinessFailure::LockContentionAfterMetadata if first_read => {
                            state.readiness_failed.store(true, Ordering::SeqCst);
                            let mut lock = lock_pool.begin().await.expect("begin the table lock");
                            sqlx::query(sql!(
                                "LOCK TABLE sandbox_k8s_executions IN ACCESS EXCLUSIVE MODE"
                            ))
                            .execute(&mut *lock)
                            .await
                            .expect("lock the execution table");
                            *state.table_lock.lock().await = Some(lock);
                        }
                        _ => {}
                    }
                    let after_failure = state.readiness_failed.load(Ordering::SeqCst);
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
                    match cleanup_delete {
                        CleanupDelete::Accepted | CleanupDelete::SupersededUidAccepted => {
                            kube_status(StatusCode::OK, "Success")
                        }
                        CleanupDelete::SupersededUidNotFound => {
                            kube_status(StatusCode::NOT_FOUND, "NotFound")
                        }
                        CleanupDelete::SupersededUid | CleanupDelete::SupersededUidBeforeDb => {
                            kube_status(StatusCode::CONFLICT, "Conflict")
                        }
                        CleanupDelete::Rejected | CleanupDelete::ContendedOwnership => {
                            kube_status(StatusCode::INTERNAL_SERVER_ERROR, "InternalError")
                        }
                    }
                }
                _ => kube_status(StatusCode::BAD_REQUEST, "BadRequest"),
            }
        }
    });
    let pool = match failure {
        // Bound lock waits, as an application login's role-level
        // `lock_timeout` does, so the held table lock aborts the read.
        ReadinessFailure::LockContention | ReadinessFailure::LockContentionAfterMetadata => {
            let release_after =
                usize::from(matches!(failure, ReadinessFailure::LockContention)) + 1;
            let on_checkout = {
                let acq_state = Arc::clone(&state);
                let acq_pool = db.pool.clone();
                Arc::new(move || {
                    let acq_state = Arc::clone(&acq_state);
                    let acq_pool = acq_pool.clone();
                    async move {
                        let held = acq_state.table_lock.lock().await.is_some();
                        if held {
                            let n = acq_state.contended_acquires.fetch_add(1, Ordering::SeqCst) + 1;
                            if n > release_after
                                && !matches!(cleanup_delete, CleanupDelete::ContendedOwnership)
                            {
                                acq_state.release_table_lock().await;
                                if cleanup_delete.records_successor_uid() {
                                    pplx_space_sandbox_store::k8s_executions::materialize::record_pod_metadata(
                                        &acq_pool,
                                        sandbox_id,
                                        1,
                                        Some("successor-uid"),
                                        Some("10.0.0.55"),
                                    )
                                    .await
                                    .unwrap();
                                }
                            }
                        }
                    }
                })
            };
            let on_connect = Arc::clone(&on_checkout);
            sqlx::postgres::PgPoolOptions::new()
                .max_connections(4)
                .after_connect(move |conn, _| {
                    let on_connect = Arc::clone(&on_connect);
                    Box::pin(async move {
                        sqlx::query("SET lock_timeout = '100ms'")
                            .execute(conn)
                            .await?;
                        on_connect().await;
                        Ok(())
                    })
                })
                .before_acquire(move |_, _| {
                    let on_checkout = Arc::clone(&on_checkout);
                    Box::pin(async move {
                        on_checkout().await;
                        Ok(true)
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
        }
        // These end on their own phase; the create budget stays out of reach.
        ReadinessFailure::NodeMgrUnavailable => {
            substrate.budgets = phase_ending_budgets(substrate.budgets);
            substrate.k8s.create_command_ready_timeout = Duration::from_millis(500);
        }
        ReadinessFailure::LockContention | ReadinessFailure::LockContentionAfterMetadata => {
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
    let outcome =
        tokio::time::timeout(Duration::from_secs(10), substrate.create_execution(request))
            .await
            .map_err(|_| format!("{failure:?}/{pod_after_failure:?}: the create must end"))?;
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
            assert!(outcome.binding.is_none() && outcome.lease_completion.is_none());
            assert!(outcome.rollback_attempt.is_some_and(|(g, _)| g == 1));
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
            assert_eq!(
                delete
                    .body
                    .as_ref()
                    .and_then(|b| b["preconditions"]["uid"].as_str()),
                Some(format!("{pod_name}-uid").as_str())
            );
            if cleanup_delete.records_successor_uid() {
                assert_eq!(
                    (
                        active,
                        execution_row(&db.pool, sandbox_id, 1).await?.2.as_deref()
                    ),
                    (1, Some("successor-uid"))
                );
            } else {
                assert_eq!(active, 0, "the execution must be retired");
            }
            assert_eq!(
                substrate.cancel_tracker.current_count(),
                0,
                "a synchronous cleanup is not a cancellation"
            );
        }
        ExpectedEnd::Deferred(error) | ExpectedEnd::ContendedCleanup(error) => {
            let outcome = outcome.err().ok_or("expected the create to fail")?;
            assert!(
                error.matches(&outcome),
                "expected {error:?}, got {outcome:?}"
            );
            assert!(deletes.is_empty(), "nothing may be deleted: {deletes:?}");
            assert_eq!(
                active, 1,
                "the claim is left for reconciliation when cleanup does not run"
            );
            let want_cancels = u64::from(matches!(expected, ExpectedEnd::Deferred(_)));
            assert_eq!(substrate.cancel_tracker.current_count(), want_cancels);
        }
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PostCreatePod {
    SupersededUid,
    StaleSameUidDegradedWatch,
    PostGetUnavailableDeleteConflict,
    TerminatingSameUid,
    TakenOverBySuspend,
    PreScheduledSupersededUid,
    PreScheduledUnregisteredNode,
}

#[rstest::rstest]
#[case::mismatched_uid(PostCreatePod::SupersededUid)]
#[case::stale_same_uid_degraded_watch(PostCreatePod::StaleSameUidDegradedWatch)]
#[case::post_get_unavailable_delete_conflict(PostCreatePod::PostGetUnavailableDeleteConflict)]
#[case::terminating_same_uid(PostCreatePod::TerminatingSameUid)]
#[case::taken_over_by_suspend(PostCreatePod::TakenOverBySuspend)]
#[case::pre_scheduled_superseded_uid(PostCreatePod::PreScheduledSupersededUid)]
#[case::pre_scheduled_unregistered_node(PostCreatePod::PreScheduledUnregisteredNode)]
#[tokio::test(flavor = "current_thread")]
async fn create_execution_ignores_mismatched_uid_on_post_create_placement_lookup(
    #[case] post_pod: PostCreatePod,
) -> TestResult {
    if !pplx_space_node_api_sim::enter_sim_worker_process_with_owned_token_files() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sid = SandboxId::new();
    let pre_node = match post_pod {
        PostCreatePod::PreScheduledSupersededUid => Some(WORKER_NODE),
        PostCreatePod::PreScheduledUnregisteredNode => Some("unregistered-worker"),
        _ => None,
    };
    let pn0 = super::super::store::K8sStore::execution_pod_name(sid, 1);
    let (pod_store, pod_indexes, _) =
        super::super::sandbox_pod_view::seeded_sandbox_pod_cache(pre_node.is_none().then(|| {
            let mut stale = running_pod(&pn0, sid, Some("worker-other"));
            if post_pod != PostCreatePod::StaleSameUidDegradedWatch {
                stale.metadata.uid = Some("stale-cache-uid".into());
            }
            stale
        }));
    let idx_for_ready = pod_indexes.client_pods.clone();
    let obs_pool = db.pool.clone();
    let on_ready: CallObserver = Arc::new(move || {
        let obs_pool = obs_pool.clone();
        let idx_for_ready = idx_for_ready.clone();
        async move {
            if post_pod == PostCreatePod::TakenOverBySuspend {
                sqlx::query(sql!(
                    "UPDATE sandboxes SET lifecycle = 'suspending' WHERE id = $1"
                ))
                .bind(sid)
                .execute(&obs_pool)
                .await
                .unwrap();
            }
            if post_pod == PostCreatePod::StaleSameUidDegradedWatch {
                idx_for_ready.mark_watch_error();
            }
        }
        .boxed()
    });
    let worker = start_scripted_worker(ScriptedWorkerConfig {
        observers: [(SPACED_WAIT_READY, on_ready)].into(),
        ..ScriptedWorkerConfig::new([])
    })
    .await?;
    insert_unplaced_k8s_sandbox(&db.pool, sid, "creating").await?;

    #[derive(Default)]
    struct State {
        seen: Mutex<Option<String>>,
        gets: AtomicUsize,
        sup_gets: AtomicUsize,
        dels: AtomicUsize,
    }
    let st = Arc::new(State::default());
    let (st2, pool2) = (Arc::clone(&st), db.pool.clone());
    let (client, _) = scripted_kube_client_async(move |req| {
        let (st2, pool2) = (Arc::clone(&st2), pool2.clone());
        async move {
            let p = st2.seen.lock().unwrap().clone();
            match req.method {
                Method::POST if req.path == PODS_PATH => {
                    let n = requested_pod_name(&req);
                    *st2.seen.lock().unwrap() = Some(n.clone());
                    pod_reply(&running_pod(&n, sid, pre_node))
                }
                Method::GET if p.as_deref().map(pod_path).as_ref() == Some(&req.path) => {
                    let pn = p.unwrap();
                    let prev_gets = st2.gets.fetch_add(1, Ordering::SeqCst);
                    let pod = if prev_gets == 0
                        && post_pod != PostCreatePod::StaleSameUidDegradedWatch
                    {
                        running_pod(&pn, sid, pre_node.or(Some(WORKER_NODE)))
                    } else {
                        st2.sup_gets.fetch_add(1, Ordering::SeqCst);
                        if post_pod == PostCreatePod::PostGetUnavailableDeleteConflict {
                            return kube_status(
                                StatusCode::SERVICE_UNAVAILABLE,
                                "ServiceUnavailable",
                            );
                        }
                        if post_pod == PostCreatePod::PreScheduledSupersededUid {
                            pplx_space_sandbox_store::k8s_executions::materialize::record_pod_metadata(
                                &pool2, sid, 1, Some("successor-uid"), Some("10.0.0.55"),
                            )
                            .await
                            .unwrap();
                        }
                        match post_pod {
                            PostCreatePod::SupersededUid
                            | PostCreatePod::StaleSameUidDegradedWatch => {
                                let mut sp = running_pod(&pn, sid, Some("worker-other"));
                                sp.metadata.uid = Some("superseded-uid".into());
                                sp
                            }
                            PostCreatePod::TerminatingSameUid => {
                                let mut sp = running_pod(&pn, sid, Some(WORKER_NODE));
                                sp.metadata.deletion_timestamp =
                                    Some(k8s_openapi::apimachinery::pkg::apis::meta::v1::Time(
                                        jiff::Timestamp::now(),
                                    ));
                                sp
                            }
                            _ => running_pod(&pn, sid, pre_node.or(Some(WORKER_NODE))),
                        }
                    };
                    pod_reply(&pod)
                }
                Method::DELETE => {
                    st2.dels.fetch_add(1, Ordering::SeqCst);
                    let code = if post_pod == PostCreatePod::PreScheduledUnregisteredNode {
                        StatusCode::NOT_FOUND
                    } else {
                        StatusCode::CONFLICT
                    };
                    kube_status(code, "DeleteStatus")
                }
                _ => kube_status(StatusCode::BAD_REQUEST, "BadRequest"),
            }
        }
    });

    let mut other_node = worker_node();
    other_node.metadata.name = Some("worker-other".into());
    other_node.metadata.uid = Some("worker-other-uid".into());
    let mut sub = substrate_with_inventory_caches_and_pool(
        Vec::new(),
        vec![worker_node(), other_node],
        db.pool.clone(),
    );
    let inputs = CreateInputs::new();
    sub.k8s.client = client;
    sub.k8s.sandbox_proxy_port = worker.port;
    sub.budgets = test_create_budgets(sub.budgets);
    if pre_node.is_none() {
        let expected_cached_uid = if post_pod == PostCreatePod::StaleSameUidDegradedWatch {
            format!("{pn0}-uid")
        } else {
            "stale-cache-uid".to_owned()
        };
        sub.pod_store = pod_store;
        sub.pod_client_index = pod_indexes.client_pods;
        sub.pod_reflector_ready.mark_ready();
        assert_eq!(
            sub.lookup_sandbox_pod(&pn0)
                .and_then(|p| p.uid().map(str::to_owned)),
            Some(expected_cached_uid)
        );
    }

    let tref = inputs.template_ref();
    let mut req = inputs.create_request(sid, &tref);
    req.wait_until_ready = matches!(
        post_pod,
        PostCreatePod::TakenOverBySuspend | PostCreatePod::StaleSameUidDegradedWatch
    );
    let res = sub.create_execution(req).await;
    let db_node = pplx_space_sandbox_store::get(&db.pool, sid)
        .await?
        .unwrap()
        .active_node_id;
    let cur = sub.store.active_execution_status(sid).await?;
    let active = usize::from(cur.is_some());
    assert!(matches!(res, Err(SubstrateError::Failed { .. })));
    assert_eq!(sub.cancel_tracker.current_count(), 0);
    let expected = match post_pod {
        PostCreatePod::TakenOverBySuspend => ((true, 1, 0), 2, 1),
        PostCreatePod::StaleSameUidDegradedWatch => ((false, 0, 1), 1, 1),
        PostCreatePod::PreScheduledSupersededUid => {
            assert_eq!(
                cur.and_then(|r| r.pod_uid.map(|u| u.to_string()))
                    .as_deref(),
                Some("successor-uid")
            );
            ((true, 1, 1), 2, 1)
        }
        PostCreatePod::PreScheduledUnregisteredNode => ((false, 0, 1), 0, 0),
        _ => ((false, 0, 1), 2, 1),
    };
    assert_eq!(
        (
            (db_node.is_some(), active, st.dels.load(Ordering::SeqCst)),
            st.gets.load(Ordering::SeqCst),
            st.sup_gets.load(Ordering::SeqCst),
        ),
        expected
    );
    Ok(())
}

mod node_refusal;

// ── joined create ───────────────────────────────────────────────────────────

#[derive(Debug, Clone, Copy)]
enum OwnerPod {
    /// The owner's pod is running and its proxy reachable.
    Reachable,
    /// The owner's pod is reachable, but its guest never answers a create
    /// that waits for it.
    ReachableGuestSilent,
    /// The owner's pod never gets an IP.
    NeverAssigned,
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
#[case::keeps_the_owners_pod_when_its_guest_is_slow(OwnerPod::ReachableGuestSilent)]
#[case::times_out_without_disturbing_the_owner(OwnerPod::NeverAssigned)]
#[tokio::test(flavor = "current_thread")]
async fn joined_create_waits_on_the_owners_pod(#[case] owner_pod: OwnerPod) -> TestResult {
    if !pplx_space_node_api_sim::enter_sim_worker_process_with_owned_token_files() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "creating").await?;
    let worker = match owner_pod {
        OwnerPod::ReachableGuestSilent => {
            start_scripted_worker(ScriptedWorkerConfig::new([(
                SPACED_WAIT_READY,
                ScriptedReply::Hang,
            )]))
            .await?
        }
        OwnerPod::Reachable | OwnerPod::NeverAssigned => {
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
                        OwnerPod::Reachable | OwnerPod::ReachableGuestSilent => {
                            pod_reply(&running_pod(&pod_name, sandbox_id, Some(WORKER_NODE)))
                        }
                        OwnerPod::NeverAssigned => pod_reply(&sandbox_pod(
                            &pod_name,
                            &format!("{pod_name}-uid"),
                            sandbox_id,
                            1,
                            "Pending",
                            None,
                        )),
                    }
                }
                _ => kube_status(StatusCode::BAD_REQUEST, "BadRequest"),
            }
        }
    });
    let mut substrate = substrate_on(db.pool.clone(), client, &worker);
    // A phase timeout far past the budget, so only the create budget can end
    // the joined wait.
    substrate.k8s.create_data_plane_ready_timeout = Duration::from_secs(60);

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
    if let OwnerPod::Reachable | OwnerPod::ReachableGuestSilent = owner_pod {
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
        OwnerPod::Reachable => {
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
            assert!(
                outcome
                    .rollback_attempt
                    .is_some_and(|(g, a)| g == 1 && a != owner_attempt)
            );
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
    }
    Ok(())
}

fn kueue_gated_gpu_pod(
    pod_name: &str,
    pod_uid: &str,
    sandbox_id: SandboxId,
    resource_version: &str,
) -> Pod {
    let mut pod = sandbox_pod(pod_name, pod_uid, sandbox_id, 1, "Pending", None);
    pod.metadata.resource_version = Some(resource_version.to_string());
    let spec = pod.spec.get_or_insert_with(Default::default);
    spec.node_name = None;
    spec.scheduling_gates = Some(vec![k8s_openapi::api::core::v1::PodSchedulingGate {
        name: "kueue.x-k8s.io/admission".to_string(),
    }]);
    spec.containers.push(k8s_openapi::api::core::v1::Container {
        name: "sandbox".to_string(),
        resources: Some(k8s_openapi::api::core::v1::ResourceRequirements {
            requests: Some(std::collections::BTreeMap::from([(
                pplx_space_sandbox_pod::NVIDIA_GPU_RESOURCE.to_string(),
                k8s_openapi::apimachinery::pkg::api::resource::Quantity("1".to_string()),
            )])),
            ..Default::default()
        }),
        ..Default::default()
    });
    pod
}

#[tokio::test(flavor = "current_thread")]
async fn kueue_admission_cleanup_across_deadline_409_runs_ordinary_teardown() -> TestResult {
    if !pplx_space_node_api_sim::enter_sim_worker_process_with_owned_token_files() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "creating").await?;
    let worker = start_scripted_worker(ScriptedWorkerConfig::new([])).await?;
    let (pod_store, pod_indexes, writer) = super::super::sandbox_pod_view::sandbox_pod_cache();
    let writer = Arc::new(Mutex::new(writer));
    let (pod_events, events_tx, _subscribed) =
        super::super::pod_reflector::PodEvents::for_test_with_sender();
    let pod_reflector_ready = super::super::pod_reflector::ReflectorReady::new();
    {
        let mut guard = writer.lock().unwrap();
        guard.apply_watcher_event(&kube::runtime::watcher::Event::Init);
        guard.apply_watcher_event(&kube::runtime::watcher::Event::InitDone);
        pod_reflector_ready.mark_ready();
    }

    let pod_name = Arc::new(Mutex::new(String::new()));
    let reply_pod_name = Arc::clone(&pod_name);
    let reply_writer = Arc::clone(&writer);
    let reply_events_tx = events_tx.clone();
    let first_delete_entered = Arc::new(tokio::sync::Notify::new());
    let release_first_delete = Arc::new(tokio::sync::Notify::new());
    let first_delete_returned = Arc::new(AtomicBool::new(false));
    let second_delete_saw_first_returned = Arc::new(AtomicBool::new(false));
    let first_delete_entered_h = Arc::clone(&first_delete_entered);
    let release_first_delete_h = Arc::clone(&release_first_delete);
    let first_delete_returned_h = Arc::clone(&first_delete_returned);
    let second_delete_saw_first_returned_h = Arc::clone(&second_delete_saw_first_returned);
    let (client, log) = scripted_kube_client_async(move |request| {
        let reply_pod_name = Arc::clone(&reply_pod_name);
        let reply_writer = Arc::clone(&reply_writer);
        let reply_events_tx = reply_events_tx.clone();
        let first_delete_entered_h = Arc::clone(&first_delete_entered_h);
        let release_first_delete_h = Arc::clone(&release_first_delete_h);
        let first_delete_returned_h = Arc::clone(&first_delete_returned_h);
        let second_delete_saw_first_returned_h = Arc::clone(&second_delete_saw_first_returned_h);
        async move {
            match request.method {
                Method::POST if request.path == PODS_PATH => {
                    let created_name = requested_pod_name(&request);
                    *reply_pod_name.lock().unwrap() = created_name.clone();
                    let gated = kueue_gated_gpu_pod(
                        &created_name,
                        &format!("{created_name}-uid"),
                        sandbox_id,
                        "42",
                    );
                    reply_writer.lock().unwrap().apply_watcher_event(
                        &kube::runtime::watcher::Event::Apply(gated.clone().into()),
                    );
                    let _ = reply_events_tx.send(super::super::pod_reflector::PodEventSignal::Pod(
                        created_name,
                    ));
                    pod_reply(&gated)
                }
                Method::DELETE => {
                    if request
                        .body
                        .as_ref()
                        .and_then(|body| body.pointer("/preconditions/resourceVersion"))
                        .is_some()
                    {
                        // Block the resourceVersion-fenced DELETE on a test
                        // barrier until the outer `create_ready` deadline has
                        // passed, then release its 409 PreconditionFailed
                        // response. Ordinary UID-fenced teardown DELETE must
                        // only be issued AFTER this handler returns.
                        first_delete_entered_h.notify_one();
                        release_first_delete_h.notified().await;
                        let name = reply_pod_name.lock().unwrap().clone();
                        let mut admitted = sandbox_pod(
                            &name,
                            &format!("{name}-uid"),
                            sandbox_id,
                            1,
                            "Pending",
                            None,
                        );
                        admitted.metadata.resource_version = Some("43".to_string());
                        reply_writer.lock().unwrap().apply_watcher_event(
                            &kube::runtime::watcher::Event::Apply(admitted.into()),
                        );
                        let _ = reply_events_tx
                            .send(super::super::pod_reflector::PodEventSignal::Pod(name));
                        first_delete_returned_h.store(true, Ordering::SeqCst);
                        kube_status(StatusCode::CONFLICT, "PreconditionFailed")
                    } else {
                        // Ordinary UID-fenced teardown DELETE after deadline expiry.
                        second_delete_saw_first_returned_h.store(
                            first_delete_returned_h.load(Ordering::SeqCst),
                            Ordering::SeqCst,
                        );
                        kube_status(StatusCode::OK, "Success")
                    }
                }
                Method::GET => {
                    let name = reply_pod_name.lock().unwrap().clone();
                    let mut admitted = sandbox_pod(
                        &name,
                        &format!("{name}-uid"),
                        sandbox_id,
                        1,
                        "Pending",
                        None,
                    );
                    admitted.metadata.resource_version = Some("43".to_string());
                    pod_reply(&admitted)
                }
                _ => kube_status(StatusCode::BAD_REQUEST, "BadRequest"),
            }
        }
    });
    let mut substrate = substrate_on(db.pool.clone(), client, &worker);
    substrate.pod_store = pod_store;
    substrate.pod_network_slots = pod_indexes.network_slots;
    substrate.pod_client_index = pod_indexes.client_pods;
    substrate.pod_reflector_ready = pod_reflector_ready;
    substrate.pod_events = pod_events;
    substrate.k8s.kueue_admission_timeout = Some(Duration::from_millis(50));
    substrate.budgets.create_ready_phase_margin = Duration::from_millis(50);
    substrate.budgets.create_ready = Duration::from_millis(200);
    substrate.k8s.create_data_plane_ready_timeout = Duration::from_secs(5);

    let inputs = CreateInputs::new();
    let template_ref = inputs.template_ref();
    let mut request = inputs.create_request(sandbox_id, &template_ref);
    request.wait_until_ready = false;

    let create_fut = substrate.create_execution(request);
    tokio::pin!(create_fut);
    tokio::select! {
        _ = first_delete_entered.notified() => {}
        outcome = &mut create_fut => {
            panic!("create_execution exited before first fenced DELETE entered barrier: {:?}", outcome.err());
        }
    }
    // Keep polling `create_fut` across the 200ms `create_ready` deadline while
    // the first DELETE barrier stays closed; ordinary teardown must NOT fire
    // until after the barrier releases.
    tokio::select! {
        _ = tokio::time::sleep(Duration::from_millis(250)) => {}
        outcome = &mut create_fut => {
            panic!(
                "create_execution exited while first fenced DELETE was still blocked past create_ready: {:?}",
                outcome.err()
            );
        }
    }
    assert_eq!(
        requests_matching(&log, &Method::DELETE).len(),
        1,
        "ordinary teardown DELETE must not be sent while the first fenced DELETE is still in flight"
    );
    release_first_delete.notify_one();

    let outcome = tokio::time::timeout(Duration::from_secs(3), &mut create_fut)
        .await
        .map_err(|_| "create_execution exceeded its outer timeout")?;
    let Err(err) = outcome else {
        panic!("expected Timeout when fenced Kueue DELETE finishes with 409 past create_ready");
    };
    assert!(
        matches!(err, SubstrateError::Timeout { .. }),
        "expected SubstrateError::Timeout, got {err:?}"
    );
    assert!(
        second_delete_saw_first_returned.load(Ordering::SeqCst),
        "ordinary UID-fenced teardown DELETE must only be sent after the first DELETE handler returned"
    );
    let deletes = requests_matching(&log, &Method::DELETE);
    assert_eq!(
        deletes.len(),
        2,
        "must complete the resourceVersion-fenced Kueue DELETE and then run ordinary UID-fenced teardown"
    );
    assert_eq!(
        deletes[0]
            .body
            .as_ref()
            .and_then(|body| body.pointer("/preconditions/resourceVersion"))
            .and_then(|v| v.as_str()),
        Some("42"),
        "first DELETE must be the resourceVersion-fenced Kueue admission cleanup"
    );
    assert!(
        deletes[1]
            .body
            .as_ref()
            .and_then(|body| body.pointer("/preconditions/uid"))
            .and_then(|v| v.as_str())
            .is_some(),
        "ordinary teardown DELETE must pin pod UID"
    );
    assert!(
        deletes[1]
            .body
            .as_ref()
            .and_then(|body| body.pointer("/preconditions/resourceVersion"))
            .is_none(),
        "ordinary teardown DELETE must not carry the stale Kueue resourceVersion"
    );
    assert_eq!(
        active_execution_count(&db.pool, sandbox_id).await?,
        0,
        "ordinary teardown must retire the execution so no admitted pod is left without a cleanup owner"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn kueue_409_retry_preserves_original_data_plane_readiness_deadline() -> TestResult {
    if !pplx_space_node_api_sim::enter_sim_worker_process_with_owned_token_files() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "creating").await?;
    let worker = start_scripted_worker(ScriptedWorkerConfig::new([])).await?;
    let (pod_store, pod_indexes, writer) = super::super::sandbox_pod_view::sandbox_pod_cache();
    let writer = Arc::new(Mutex::new(writer));
    let (pod_events, events_tx, subscribed) =
        super::super::pod_reflector::PodEvents::for_test_with_sender();
    let pod_reflector_ready = super::super::pod_reflector::ReflectorReady::new();
    {
        let mut guard = writer.lock().unwrap();
        guard.apply_watcher_event(&kube::runtime::watcher::Event::Init);
        guard.apply_watcher_event(&kube::runtime::watcher::Event::InitDone);
        pod_reflector_ready.mark_ready();
    }

    let pod_name = Arc::new(Mutex::new(String::new()));
    let reply_pod_name = Arc::clone(&pod_name);
    let reply_writer = Arc::clone(&writer);
    let reply_events_tx = events_tx.clone();
    let delete_409_observed = Arc::new(tokio::sync::Notify::new());
    let delete_409_observed_for_handler = Arc::clone(&delete_409_observed);
    let (client, log) = scripted_kube_client(move |request| {
        let mut pod_name = reply_pod_name.lock().unwrap();
        match request.method {
            Method::POST if request.path == PODS_PATH => {
                *pod_name = requested_pod_name(request);
                let created_name = pod_name.clone();
                let gated = kueue_gated_gpu_pod(
                    &created_name,
                    &format!("{created_name}-uid"),
                    sandbox_id,
                    "42",
                );
                reply_writer.lock().unwrap().apply_watcher_event(
                    &kube::runtime::watcher::Event::Apply(gated.clone().into()),
                );
                let _ = reply_events_tx.send(super::super::pod_reflector::PodEventSignal::Pod(
                    created_name,
                ));
                pod_reply(&gated)
            }
            Method::DELETE => {
                if request
                    .body
                    .as_ref()
                    .and_then(|body| body.pointer("/preconditions/resourceVersion"))
                    .is_some()
                {
                    // Simulate Kueue admitting/mutating the pod right before
                    // the fenced DELETE lands, then publish the ungated Pending
                    // pod (still without IP) so readiness waits out its
                    // remaining original data-plane deadline.
                    let name = pod_name.clone();
                    let mut ungated = sandbox_pod(
                        &name,
                        &format!("{name}-uid"),
                        sandbox_id,
                        1,
                        "Pending",
                        None,
                    );
                    ungated.metadata.resource_version = Some("43".to_string());
                    reply_writer
                        .lock()
                        .unwrap()
                        .apply_watcher_event(&kube::runtime::watcher::Event::Apply(ungated.into()));
                    let _ = reply_events_tx
                        .send(super::super::pod_reflector::PodEventSignal::Pod(name));
                    delete_409_observed_for_handler.notify_one();
                    kube_status(StatusCode::CONFLICT, "PreconditionFailed")
                } else {
                    // Ordinary teardown DELETE after data-plane readiness expires.
                    kube_status(StatusCode::OK, "Success")
                }
            }
            Method::GET if request.path == pod_path(&pod_name) => {
                let mut ungated = sandbox_pod(
                    &pod_name,
                    &format!("{}-uid", *pod_name),
                    sandbox_id,
                    1,
                    "Pending",
                    None,
                );
                ungated.metadata.resource_version = Some("43".to_string());
                pod_reply(&ungated)
            }
            _ => kube_status(StatusCode::BAD_REQUEST, "BadRequest"),
        }
    });
    let mut substrate = substrate_on(db.pool.clone(), client, &worker);
    substrate.pod_store = pod_store;
    substrate.pod_network_slots = pod_indexes.network_slots;
    substrate.pod_client_index = pod_indexes.client_pods;
    substrate.pod_reflector_ready = pod_reflector_ready;
    substrate.pod_events = pod_events;
    // Distinct budgets: kueue_admission_timeout = 10s, data_plane_ready = 20s,
    // outer create_ready = 60s. After the 409 at t=10s, readiness must expire
    // at the original t=20s data-plane deadline (not 10s+20s=30s and not 60s).
    substrate.k8s.kueue_admission_timeout = Some(Duration::from_secs(10));
    substrate.k8s.create_data_plane_ready_timeout = Duration::from_secs(20);
    substrate.budgets.create_ready = Duration::from_secs(60);

    let inputs = CreateInputs::new();
    let template_ref = inputs.template_ref();
    let mut request = inputs.create_request(sandbox_id, &template_ref);
    request.wait_until_ready = false;

    let started = Instant::now();
    let create_fut = substrate.create_execution(request);
    tokio::pin!(create_fut);

    let first_wait_subscribed = subscribed.notified();
    tokio::pin!(first_wait_subscribed);
    first_wait_subscribed.as_mut().enable();
    tokio::select! {
        res = &mut create_fut => panic!("create finished unexpectedly before initial readiness wait: {:?}", res.err()),
        () = &mut first_wait_subscribed => {}
    }
    // Let wait_for_pod_ip_via_reflector observe the cached gated pod and park.
    for _ in 0..4 {
        tokio::select! {
            biased;
            res = &mut create_fut => panic!("create finished unexpectedly before Kueue timeout: {:?}", res.err()),
            () = tokio::task::yield_now() => {}
        }
    }

    // Arm the second-wait subscription notifier BEFORE triggering the 409 retry.
    let retry_wait_subscribed = subscribed.notified();
    tokio::pin!(retry_wait_subscribed);
    retry_wait_subscribed.as_mut().enable();
    let delete_notified = delete_409_observed.notified();
    tokio::pin!(delete_notified);
    delete_notified.as_mut().enable();

    // Advance 10s + 50ms margin to trigger the Kueue admission timeout and 409 PreconditionFailed.
    tokio::time::pause();
    tokio::time::advance(Duration::from_millis(10_050)).await;
    tokio::time::resume();

    tokio::select! {
        res = &mut create_fut => panic!("create finished unexpectedly before 409 retry: {:?}", res.err()),
        () = &mut delete_notified => {}
    }
    tokio::select! {
        res = &mut create_fut => panic!("create finished unexpectedly before retried readiness wait: {:?}", res.err()),
        () = &mut retry_wait_subscribed => {}
    }
    // Let the retried readiness wait park on the remaining original data-plane deadline.
    for _ in 0..4 {
        tokio::select! {
            biased;
            res = &mut create_fut => panic!("create finished unexpectedly before data-plane deadline: {:?}", res.err()),
            () = tokio::task::yield_now() => {}
        }
    }

    // Advance 10s to t=20.05s (past the original 20s data-plane deadline, 10s before
    // a reset deadline at t=30s and 40s before the 60s outer create_ready budget).
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(10)).await;
    tokio::time::resume();

    let outcome = tokio::time::timeout(Duration::from_secs(2), &mut create_fut)
        .await
        .map_err(|_| "retried readiness did not expire at the original 20s data-plane deadline")?;
    let elapsed = started.elapsed();

    let Err(err) = outcome else {
        panic!("expected data-plane readiness timeout after 409 retry");
    };
    assert!(
        matches!(
            err,
            SubstrateError::Timeout {
                phase: Some(WaitReadyTimeoutPhase::PodNeverReady),
                ..
            }
        ),
        "expected PodNeverReady timeout, got {err:?}"
    );
    assert!(
        requests_matching(&log, &Method::DELETE).iter().any(|r| {
            r.body
                .as_ref()
                .and_then(|body| body.pointer("/preconditions/resourceVersion"))
                .and_then(|v| v.as_str())
                == Some("42")
        }),
        "expected resourceVersion-fenced Kueue DELETE before retrying readiness"
    );
    assert!(
        elapsed >= Duration::from_secs(20) && elapsed < Duration::from_secs(25),
        "retried readiness must honor the original 20s data-plane deadline rather than extending to 30s or the 60s phase deadline (elapsed={elapsed:?})"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn kueue_409_metadata_only_update_preserves_elapsed_admission_timer() -> TestResult {
    if !pplx_space_node_api_sim::enter_sim_worker_process_with_owned_token_files() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "creating").await?;
    let worker = start_scripted_worker(ScriptedWorkerConfig::new([])).await?;
    let (pod_store, pod_indexes, writer) = super::super::sandbox_pod_view::sandbox_pod_cache();
    let writer = Arc::new(Mutex::new(writer));
    let (pod_events, events_tx, _subscribed) =
        super::super::pod_reflector::PodEvents::for_test_with_sender();
    let pod_reflector_ready = super::super::pod_reflector::ReflectorReady::new();
    {
        let mut guard = writer.lock().unwrap();
        guard.apply_watcher_event(&kube::runtime::watcher::Event::Init);
        guard.apply_watcher_event(&kube::runtime::watcher::Event::InitDone);
        pod_reflector_ready.mark_ready();
    }

    let pod_name = Arc::new(Mutex::new(String::new()));
    let reply_pod_name = Arc::clone(&pod_name);
    let reply_writer = Arc::clone(&writer);
    let reply_events_tx = events_tx.clone();
    let delete_times = Arc::new(Mutex::new(Vec::<Instant>::new()));
    let delete_times_h = Arc::clone(&delete_times);
    let deleted = Arc::new(AtomicBool::new(false));
    let deleted_h = Arc::clone(&deleted);
    let (client, log) = scripted_kube_client(move |request| {
        let mut pod_name = reply_pod_name.lock().unwrap();
        match request.method {
            Method::POST if request.path == PODS_PATH => {
                *pod_name = requested_pod_name(request);
                let created_name = pod_name.clone();
                let gated = kueue_gated_gpu_pod(
                    &created_name,
                    &format!("{created_name}-uid"),
                    sandbox_id,
                    "42",
                );
                reply_writer.lock().unwrap().apply_watcher_event(
                    &kube::runtime::watcher::Event::Apply(gated.clone().into()),
                );
                let _ = reply_events_tx.send(super::super::pod_reflector::PodEventSignal::Pod(
                    created_name,
                ));
                pod_reply(&gated)
            }
            Method::DELETE => {
                let mut times = delete_times_h.lock().unwrap();
                times.push(Instant::now());
                let rv = request
                    .body
                    .as_ref()
                    .and_then(|b| b.pointer("/preconditions/resourceVersion"))
                    .and_then(|v| v.as_str());
                if rv == Some("42") {
                    // Metadata-only update: same UID, still Kueue-gated, new RV "43".
                    let updated = kueue_gated_gpu_pod(
                        &pod_name,
                        &format!("{}-uid", *pod_name),
                        sandbox_id,
                        "43",
                    );
                    reply_writer
                        .lock()
                        .unwrap()
                        .apply_watcher_event(&kube::runtime::watcher::Event::Apply(updated.into()));
                    let _ = reply_events_tx.send(super::super::pod_reflector::PodEventSignal::Pod(
                        pod_name.clone(),
                    ));
                    kube_status(StatusCode::CONFLICT, "PreconditionFailed")
                } else {
                    deleted_h.store(true, Ordering::SeqCst);
                    let deleted = kueue_gated_gpu_pod(
                        &pod_name,
                        &format!("{}-uid", *pod_name),
                        sandbox_id,
                        "43",
                    );
                    reply_writer.lock().unwrap().apply_watcher_event(
                        &kube::runtime::watcher::Event::Delete(deleted.into()),
                    );
                    let _ = reply_events_tx.send(super::super::pod_reflector::PodEventSignal::Pod(
                        pod_name.clone(),
                    ));
                    kube_status(StatusCode::OK, "Success")
                }
            }
            Method::GET => {
                if deleted_h.load(Ordering::SeqCst) {
                    kube_status(StatusCode::NOT_FOUND, "NotFound")
                } else {
                    let updated = kueue_gated_gpu_pod(
                        &pod_name,
                        &format!("{}-uid", *pod_name),
                        sandbox_id,
                        "43",
                    );
                    pod_reply(&updated)
                }
            }
            _ => kube_status(StatusCode::BAD_REQUEST, "BadRequest"),
        }
    });

    let mut substrate = substrate_on(db.pool.clone(), client, &worker);
    substrate.pod_store = pod_store;
    substrate.pod_network_slots = pod_indexes.network_slots;
    substrate.pod_client_index = pod_indexes.client_pods;
    substrate.pod_reflector_ready = pod_reflector_ready;
    substrate.pod_events = pod_events;
    substrate.k8s.kueue_admission_timeout = Some(Duration::from_millis(400));
    substrate.budgets.create_ready_phase_margin = Duration::from_millis(50);
    substrate.budgets.create_ready = Duration::from_secs(5);
    substrate.k8s.create_data_plane_ready_timeout = Duration::from_secs(5);

    let inputs = CreateInputs::new();
    let template_ref = inputs.template_ref();
    let mut request = inputs.create_request(sandbox_id, &template_ref);
    request.wait_until_ready = false;

    let outcome =
        tokio::time::timeout(Duration::from_secs(10), substrate.create_execution(request))
            .await
            .map_err(|_| "create_execution exceeded its outer timeout")?;
    let Err(err) = outcome else {
        panic!("expected GpuCapacityUnavailable after metadata-only 409 retry");
    };
    assert!(
        matches!(err, SubstrateError::GpuCapacityUnavailable { .. }),
        "expected GpuCapacityUnavailable, got {err:?}"
    );
    let deletes = requests_matching(&log, &Method::DELETE);
    assert_eq!(deletes.len(), 2, "expected fenced DELETE for RV 42 then 43");
    let rvs: Vec<_> = deletes
        .iter()
        .map(|r| {
            r.body
                .as_ref()
                .and_then(|b| b.pointer("/preconditions/resourceVersion"))
                .and_then(|v| v.as_str())
        })
        .collect();
    assert_eq!(rvs, vec![Some("42"), Some("43")]);
    let gap = {
        let times = delete_times.lock().unwrap();
        times[1].saturating_duration_since(times[0])
    };
    assert!(
        gap < Duration::from_millis(250),
        "metadata-only 409 must preserve elapsed admission timer instead of resetting to a fresh 400ms window (gap={gap:?})"
    );
    assert_eq!(active_execution_count(&db.pool, sandbox_id).await?, 0);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn kueue_transient_503_delete_retries_same_rv_and_returns_gpu_capacity_unavailable()
-> TestResult {
    if !pplx_space_node_api_sim::enter_sim_worker_process_with_owned_token_files() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "creating").await?;
    let worker = start_scripted_worker(ScriptedWorkerConfig::new([])).await?;
    let (pod_store, pod_indexes, writer) = super::super::sandbox_pod_view::sandbox_pod_cache();
    let writer = Arc::new(Mutex::new(writer));
    let (pod_events, events_tx, _subscribed) =
        super::super::pod_reflector::PodEvents::for_test_with_sender();
    let pod_reflector_ready = super::super::pod_reflector::ReflectorReady::new();
    {
        let mut guard = writer.lock().unwrap();
        guard.apply_watcher_event(&kube::runtime::watcher::Event::Init);
        guard.apply_watcher_event(&kube::runtime::watcher::Event::InitDone);
        pod_reflector_ready.mark_ready();
    }

    let pod_name = Arc::new(Mutex::new(String::new()));
    let reply_pod_name = Arc::clone(&pod_name);
    let reply_writer = Arc::clone(&writer);
    let reply_events_tx = events_tx.clone();
    let delete_attempts = Arc::new(AtomicUsize::new(0));
    let delete_attempts_h = Arc::clone(&delete_attempts);
    let (client, log) = scripted_kube_client(move |request| {
        let mut pod_name = reply_pod_name.lock().unwrap();
        match request.method {
            Method::POST if request.path == PODS_PATH => {
                *pod_name = requested_pod_name(request);
                let created_name = pod_name.clone();
                let gated = kueue_gated_gpu_pod(
                    &created_name,
                    &format!("{created_name}-uid"),
                    sandbox_id,
                    "42",
                );
                reply_writer.lock().unwrap().apply_watcher_event(
                    &kube::runtime::watcher::Event::Apply(gated.clone().into()),
                );
                let _ = reply_events_tx.send(super::super::pod_reflector::PodEventSignal::Pod(
                    created_name,
                ));
                pod_reply(&gated)
            }
            Method::DELETE => {
                let attempt = delete_attempts_h.fetch_add(1, Ordering::SeqCst);
                if attempt == 0 {
                    kube_status(StatusCode::SERVICE_UNAVAILABLE, "ServiceUnavailable")
                } else {
                    let gated = kueue_gated_gpu_pod(
                        &pod_name,
                        &format!("{}-uid", *pod_name),
                        sandbox_id,
                        "42",
                    );
                    reply_writer
                        .lock()
                        .unwrap()
                        .apply_watcher_event(&kube::runtime::watcher::Event::Delete(gated.into()));
                    let _ = reply_events_tx.send(super::super::pod_reflector::PodEventSignal::Pod(
                        pod_name.clone(),
                    ));
                    kube_status(StatusCode::OK, "Success")
                }
            }
            Method::GET => {
                if delete_attempts_h.load(Ordering::SeqCst) >= 2 {
                    kube_status(StatusCode::NOT_FOUND, "NotFound")
                } else {
                    let gated = kueue_gated_gpu_pod(
                        &pod_name,
                        &format!("{}-uid", *pod_name),
                        sandbox_id,
                        "42",
                    );
                    pod_reply(&gated)
                }
            }
            _ => kube_status(StatusCode::BAD_REQUEST, "BadRequest"),
        }
    });

    let mut substrate = substrate_on(db.pool.clone(), client, &worker);
    substrate.pod_store = pod_store;
    substrate.pod_network_slots = pod_indexes.network_slots;
    substrate.pod_client_index = pod_indexes.client_pods;
    substrate.pod_reflector_ready = pod_reflector_ready;
    substrate.pod_events = pod_events;
    substrate.k8s.kueue_admission_timeout = Some(Duration::from_millis(50));
    substrate.budgets.create_ready_phase_margin = Duration::from_millis(50);
    substrate.budgets.create_ready = Duration::from_secs(2);
    substrate.k8s.create_data_plane_ready_timeout = Duration::from_secs(2);

    let inputs = CreateInputs::new();
    let template_ref = inputs.template_ref();
    let mut request = inputs.create_request(sandbox_id, &template_ref);
    request.wait_until_ready = false;

    let outcome = tokio::time::timeout(Duration::from_secs(3), substrate.create_execution(request))
        .await
        .map_err(|_| "create_execution exceeded its outer timeout")?;
    let Err(err) = outcome else {
        panic!("expected GpuCapacityUnavailable after transient 503 recovery");
    };
    assert!(
        matches!(err, SubstrateError::GpuCapacityUnavailable { .. }),
        "expected GpuCapacityUnavailable after 503 recovery, got {err:?}"
    );
    let deletes = requests_matching(&log, &Method::DELETE);
    assert_eq!(
        deletes.len(),
        2,
        "transient 503 must retry fenced DELETE with unchanged RV"
    );
    for (i, del) in deletes.iter().enumerate() {
        assert_eq!(
            del.body
                .as_ref()
                .and_then(|b| b.pointer("/preconditions/resourceVersion"))
                .and_then(|v| v.as_str()),
            Some("42"),
            "DELETE #{i} must preserve resourceVersion 42"
        );
        assert!(
            del.body
                .as_ref()
                .and_then(|b| b.pointer("/preconditions/uid"))
                .and_then(|v| v.as_str())
                .is_some(),
            "DELETE #{i} must preserve UID precondition"
        );
    }
    assert_eq!(
        active_execution_count(&db.pool, sandbox_id).await?,
        0,
        "execution must be retired once the retried fenced DELETE is accepted"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn kueue_cleanup_timeout_bounds_response_and_preserves_active_execution() -> TestResult {
    if !pplx_space_node_api_sim::enter_sim_worker_process_with_owned_token_files() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "creating").await?;
    let worker = start_scripted_worker(ScriptedWorkerConfig::new([])).await?;
    let (pod_store, pod_indexes, writer) = super::super::sandbox_pod_view::sandbox_pod_cache();
    let writer = Arc::new(Mutex::new(writer));
    let (pod_events, events_tx, _subscribed) =
        super::super::pod_reflector::PodEvents::for_test_with_sender();
    let pod_reflector_ready = super::super::pod_reflector::ReflectorReady::new();
    {
        let mut guard = writer.lock().unwrap();
        guard.apply_watcher_event(&kube::runtime::watcher::Event::Init);
        guard.apply_watcher_event(&kube::runtime::watcher::Event::InitDone);
        pod_reflector_ready.mark_ready();
    }

    let pod_name = Arc::new(Mutex::new(String::new()));
    let reply_pod_name = Arc::clone(&pod_name);
    let reply_writer = Arc::clone(&writer);
    let reply_events_tx = events_tx.clone();
    let (client, log) = scripted_kube_client_async(move |request| {
        let reply_pod_name = Arc::clone(&reply_pod_name);
        let reply_writer = Arc::clone(&reply_writer);
        let reply_events_tx = reply_events_tx.clone();
        async move {
            match request.method {
                Method::POST if request.path == PODS_PATH => {
                    let created_name = requested_pod_name(&request);
                    *reply_pod_name.lock().unwrap() = created_name.clone();
                    let gated = kueue_gated_gpu_pod(
                        &created_name,
                        &format!("{created_name}-uid"),
                        sandbox_id,
                        "42",
                    );
                    reply_writer.lock().unwrap().apply_watcher_event(
                        &kube::runtime::watcher::Event::Apply(gated.clone().into()),
                    );
                    let _ = reply_events_tx.send(super::super::pod_reflector::PodEventSignal::Pod(
                        created_name,
                    ));
                    pod_reply(&gated)
                }
                Method::DELETE => {
                    // Stall far beyond `budgets.kueue_cleanup` so cleanup times
                    // out with an unknown DELETE outcome.
                    tokio::time::sleep(Duration::from_secs(10)).await;
                    kube_status(StatusCode::OK, "Success")
                }
                _ => kube_status(StatusCode::BAD_REQUEST, "BadRequest"),
            }
        }
    });

    let mut substrate = substrate_on(db.pool.clone(), client, &worker);
    substrate.pod_store = pod_store;
    substrate.pod_network_slots = pod_indexes.network_slots;
    substrate.pod_client_index = pod_indexes.client_pods;
    substrate.pod_reflector_ready = pod_reflector_ready;
    substrate.pod_events = pod_events;
    substrate.k8s.kueue_admission_timeout = Some(Duration::from_millis(50));
    substrate.budgets.kueue_cleanup = Duration::from_millis(150);
    substrate.budgets.create_ready_phase_margin = Duration::from_millis(50);
    substrate.budgets.create_ready = Duration::from_millis(400);
    substrate.k8s.create_data_plane_ready_timeout = Duration::from_secs(2);

    let inputs = CreateInputs::new();
    let template_ref = inputs.template_ref();
    let mut request = inputs.create_request(sandbox_id, &template_ref);
    request.wait_until_ready = false;

    let started = Instant::now();
    let outcome = tokio::time::timeout(Duration::from_secs(2), substrate.create_execution(request))
        .await
        .map_err(|_| "stalled Kueue cleanup did not return within its bounded budget")?;
    let elapsed = started.elapsed();

    let Err(err) = outcome else {
        panic!("expected error when Kueue cleanup DELETE stalls past kueue_cleanup budget");
    };
    assert!(
        matches!(err, SubstrateError::Timeout { .. }),
        "expected SubstrateError::Timeout after resuming readiness until create_ready, got {err:?}"
    );
    assert!(
        elapsed < Duration::from_secs(1),
        "create_execution must return boundedly after kueue_cleanup (150ms) and create_ready (400ms), took {elapsed:?}"
    );
    assert_eq!(
        requests_matching(&log, &Method::DELETE).len(),
        1,
        "must not issue an overlapping teardown DELETE when fenced DELETE outcome is unknown"
    );
    assert_eq!(
        active_execution_count(&db.pool, sandbox_id).await?,
        1,
        "active execution must NOT be retired when fenced DELETE outcome is unknown so the reconciler remains its durable UID-fenced cleanup owner"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn kueue_cleanup_cancel_drop_preserves_active_execution_tracking() -> TestResult {
    if !pplx_space_node_api_sim::enter_sim_worker_process_with_owned_token_files() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "creating").await?;
    let worker = start_scripted_worker(ScriptedWorkerConfig::new([])).await?;
    let (pod_store, pod_indexes, writer) = super::super::sandbox_pod_view::sandbox_pod_cache();
    let writer = Arc::new(Mutex::new(writer));
    let (pod_events, events_tx, _subscribed) =
        super::super::pod_reflector::PodEvents::for_test_with_sender();
    let pod_reflector_ready = super::super::pod_reflector::ReflectorReady::new();
    {
        let mut guard = writer.lock().unwrap();
        guard.apply_watcher_event(&kube::runtime::watcher::Event::Init);
        guard.apply_watcher_event(&kube::runtime::watcher::Event::InitDone);
        pod_reflector_ready.mark_ready();
    }

    let delete_entered = Arc::new(tokio::sync::Notify::new());
    let delete_entered_h = Arc::clone(&delete_entered);
    let reply_writer = Arc::clone(&writer);
    let reply_events_tx = events_tx.clone();
    let (client, log) = scripted_kube_client_async(move |request| {
        let delete_entered_h = Arc::clone(&delete_entered_h);
        let reply_writer = Arc::clone(&reply_writer);
        let reply_events_tx = reply_events_tx.clone();
        async move {
            match request.method {
                Method::POST if request.path == PODS_PATH => {
                    let created_name = requested_pod_name(&request);
                    let gated = kueue_gated_gpu_pod(
                        &created_name,
                        &format!("{created_name}-uid"),
                        sandbox_id,
                        "42",
                    );
                    reply_writer.lock().unwrap().apply_watcher_event(
                        &kube::runtime::watcher::Event::Apply(gated.clone().into()),
                    );
                    let _ = reply_events_tx.send(super::super::pod_reflector::PodEventSignal::Pod(
                        created_name,
                    ));
                    pod_reply(&gated)
                }
                Method::DELETE => {
                    delete_entered_h.notify_one();
                    tokio::time::sleep(Duration::from_secs(10)).await;
                    kube_status(StatusCode::OK, "Success")
                }
                _ => kube_status(StatusCode::BAD_REQUEST, "BadRequest"),
            }
        }
    });

    let mut substrate = substrate_on(db.pool.clone(), client, &worker);
    substrate.pod_store = pod_store;
    substrate.pod_network_slots = pod_indexes.network_slots;
    substrate.pod_client_index = pod_indexes.client_pods;
    substrate.pod_reflector_ready = pod_reflector_ready;
    substrate.pod_events = pod_events;
    substrate.k8s.kueue_admission_timeout = Some(Duration::from_millis(50));
    substrate.budgets.kueue_cleanup = Duration::from_secs(5);
    substrate.budgets.create_ready_phase_margin = Duration::from_millis(50);
    substrate.budgets.create_ready = Duration::from_secs(2);
    substrate.k8s.create_data_plane_ready_timeout = Duration::from_secs(2);

    let inputs = CreateInputs::new();
    let template_ref = inputs.template_ref();
    let mut request = inputs.create_request(sandbox_id, &template_ref);
    request.wait_until_ready = false;

    {
        let create_fut = substrate.create_execution(request);
        tokio::pin!(create_fut);
        tokio::select! {
            _ = delete_entered.notified() => {}
            outcome = &mut create_fut => {
                panic!("create_execution exited before fenced DELETE started: {:?}", outcome.err());
            }
        }
        // Dropping `create_fut` here triggers `CancelGuard::drop` while Kueue
        // cleanup is in flight with an unconfirmed DELETE outcome.
    }
    substrate.task_tracker.close();
    substrate.task_tracker.wait().await;

    assert_eq!(
        requests_matching(&log, &Method::DELETE).len(),
        1,
        "CancelGuard must not spawn a second delete while Kueue cleanup is in flight"
    );
    assert_eq!(
        active_execution_count(&db.pool, sandbox_id).await?,
        1,
        "dropping create_execution during Kueue cleanup must preserve active execution tracking for the reconciler"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn kueue_transient_503_delete_past_create_deadline_preserves_active_execution_tracking()
-> TestResult {
    if !pplx_space_node_api_sim::enter_sim_worker_process_with_owned_token_files() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "creating").await?;
    let worker = start_scripted_worker(ScriptedWorkerConfig::new([])).await?;
    let (pod_store, pod_indexes, writer) = super::super::sandbox_pod_view::sandbox_pod_cache();
    let writer = Arc::new(Mutex::new(writer));
    let (pod_events, events_tx, _subscribed) =
        super::super::pod_reflector::PodEvents::for_test_with_sender();
    let pod_reflector_ready = super::super::pod_reflector::ReflectorReady::new();
    {
        let mut guard = writer.lock().unwrap();
        guard.apply_watcher_event(&kube::runtime::watcher::Event::Init);
        guard.apply_watcher_event(&kube::runtime::watcher::Event::InitDone);
        pod_reflector_ready.mark_ready();
    }

    let reply_writer = Arc::clone(&writer);
    let reply_events_tx = events_tx.clone();
    let (client, log) = scripted_kube_client_async(move |request| {
        let reply_writer = Arc::clone(&reply_writer);
        let reply_events_tx = reply_events_tx.clone();
        async move {
            match request.method {
                Method::POST if request.path == PODS_PATH => {
                    let created_name = requested_pod_name(&request);
                    let gated = kueue_gated_gpu_pod(
                        &created_name,
                        &format!("{created_name}-uid"),
                        sandbox_id,
                        "42",
                    );
                    reply_writer.lock().unwrap().apply_watcher_event(
                        &kube::runtime::watcher::Event::Apply(gated.clone().into()),
                    );
                    let _ = reply_events_tx.send(super::super::pod_reflector::PodEventSignal::Pod(
                        created_name,
                    ));
                    pod_reply(&gated)
                }
                Method::DELETE => {
                    // Delay past `create_ready` (150ms) and then fail transiently with 503.
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    kube_status(StatusCode::SERVICE_UNAVAILABLE, "ServiceUnavailable")
                }
                _ => kube_status(StatusCode::BAD_REQUEST, "BadRequest"),
            }
        }
    });

    let mut substrate = substrate_on(db.pool.clone(), client, &worker);
    substrate.pod_store = pod_store;
    substrate.pod_network_slots = pod_indexes.network_slots;
    substrate.pod_client_index = pod_indexes.client_pods;
    substrate.pod_reflector_ready = pod_reflector_ready;
    substrate.pod_events = pod_events;
    substrate.k8s.kueue_admission_timeout = Some(Duration::from_millis(50));
    substrate.budgets.kueue_cleanup = Duration::from_secs(2);
    substrate.budgets.create_ready_phase_margin = Duration::from_millis(50);
    substrate.budgets.create_ready = Duration::from_millis(150);
    substrate.k8s.create_data_plane_ready_timeout = Duration::from_secs(2);

    let inputs = CreateInputs::new();
    let template_ref = inputs.template_ref();
    let mut request = inputs.create_request(sandbox_id, &template_ref);
    request.wait_until_ready = false;

    let outcome = tokio::time::timeout(Duration::from_secs(3), substrate.create_execution(request))
        .await
        .map_err(|_| "create_execution exceeded its outer timeout")?;
    let Err(err) = outcome else {
        panic!("expected Timeout when transient Kueue DELETE fails past create_ready");
    };
    assert!(
        matches!(err, SubstrateError::Timeout { .. }),
        "expected SubstrateError::Timeout, got {err:?}"
    );
    assert_eq!(
        requests_matching(&log, &Method::DELETE).len(),
        1,
        "must not fall through to ordinary teardown DELETE after transient Kueue delete failure"
    );
    assert_eq!(
        active_execution_count(&db.pool, sandbox_id).await?,
        1,
        "active execution tracking must be preserved for the reconciler when transient DELETE retry window closes"
    );
    Ok(())
}
