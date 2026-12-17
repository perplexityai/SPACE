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
    /// Answers past half of `preserve_decision` but before the full deadline.
    ScheduledAfterHalfPreserve,
    /// Marked for deletion.
    Terminating,
    /// Gone.
    Absent,
    /// Present on preserve's GET while DB placement is briefly locked, then 404 on the absence check.
    AbsentDuringPreserve,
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
    /// Same teardown contract with `bounded_failed_create_cleanup = false`.
    TornDownFlagOff(ExpectedError),
    /// Nothing is deleted or retired: cleanup is left to reconciliation, and
    /// the error returned.
    Deferred(ExpectedError),
    /// Ownership verification contended during cleanup: nothing is deleted or
    /// retired, cancel-storm backpressure stays untouched, and the error is
    /// demoted.
    ContendedCleanup(ExpectedError, bool),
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
    delete_during_table_lock: std::sync::atomic::AtomicUsize,
    table_lock_held: AtomicBool,
    /// Held from the pod create to the cleanup ownership check in the contention case.
    table_lock: tokio::sync::Mutex<Option<Transaction<'static, Postgres>>>,
}

impl ApiserverState {
    async fn release_table_lock(&self) {
        if let Some(lock) = self.table_lock.lock().await.take() {
            lock.rollback()
                .await
                .expect("release the execution table lock");
            self.table_lock_held.store(false, Ordering::SeqCst);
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
#[case::second_half_preserve_decision_preserves_pod(
    ReadinessFailure::OuterBudget,
    PodAfterFailure::ScheduledAfterHalfPreserve,
    CleanupDelete::Accepted,
    ExpectedEnd::PreservedOnNode
)]
#[case::outer_budget_defers_cleanup_of_a_vanished_pod(
    ReadinessFailure::OuterBudget,
    PodAfterFailure::Absent,
    CleanupDelete::Accepted,
    ExpectedEnd::Deferred(ExpectedError::TimeoutWithoutPhase)
)]
#[case::outer_budget_suppresses_preserve_when_absence_check_confirms_404(
    ReadinessFailure::OuterBudget,
    PodAfterFailure::AbsentDuringPreserve,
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
#[case::contention_with_accepted_cleanup_flag_off_stays_retryable(
    ReadinessFailure::LockContention,
    PodAfterFailure::ScheduledReachable,
    CleanupDelete::Accepted,
    ExpectedEnd::TornDownFlagOff(ExpectedError::LockContention)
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
    ExpectedEnd::ContendedCleanup(ExpectedError::Failed, true)
)]
#[case::contention_during_cleanup_ownership_flag_off_skips_delete(
    ReadinessFailure::LockContention,
    PodAfterFailure::ScheduledReachable,
    CleanupDelete::ContendedOwnership,
    ExpectedEnd::ContendedCleanup(ExpectedError::Failed, false)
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
                        state.table_lock_held.store(true, Ordering::SeqCst);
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
                            state.table_lock_held.store(true, Ordering::SeqCst);
                        }
                        _ => {}
                    }
                    let after_failure = state.readiness_failed.load(Ordering::SeqCst);
                    match (after_failure, pod_after_failure) {
                        (true, PodAfterFailure::Absent) => {
                            kube_status(StatusCode::NOT_FOUND, "NotFound")
                        }
                        (true, PodAfterFailure::AbsentDuringPreserve) => {
                            if state
                                .delete_during_table_lock
                                .fetch_add(1, Ordering::SeqCst)
                                == 0
                            {
                                let lp = lock_pool.clone();
                                let mut tx = lp.begin().await.expect("lock tx");
                                sqlx::query(sql!("SELECT 1 FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active FOR UPDATE"))
                                    .bind(sandbox_id.as_uuid())
                                    .execute(&mut *tx)
                                    .await
                                    .expect("lock exec");
                                tokio::spawn(async move {
                                    tokio::time::sleep(TEST_PRESERVE_DECISION * 3 / 5).await;
                                    let _ = tx.rollback().await;
                                });
                                pod_reply(&running_pod(&pod_name, sandbox_id, Some(WORKER_NODE)))
                            } else {
                                kube_status(StatusCode::NOT_FOUND, "NotFound")
                            }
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
                        (true, PodAfterFailure::ScheduledAfterHalfPreserve) => {
                            tokio::time::sleep(TEST_PRESERVE_DECISION * 3 / 5).await;
                            pod_reply(&running_pod(&pod_name, sandbox_id, Some(WORKER_NODE)))
                        }
                        _ => {
                            let mut pod = running_pod(&pod_name, sandbox_id, Some(WORKER_NODE));
                            if after_failure
                                && matches!(cleanup_delete, CleanupDelete::SupersededUidBeforeDb)
                            {
                                pod.metadata.uid = Some("successor-uid".to_owned());
                            }
                            pod_reply(&pod)
                        }
                    }
                }
                Method::GET if request.path == format!("/api/v1/nodes/{UNCACHED_NODE}") => {
                    KubeReply::Hang
                }
                Method::DELETE if Some(&request.path) == at_pod.as_ref() => {
                    if state.table_lock_held.load(Ordering::SeqCst) {
                        state
                            .delete_during_table_lock
                            .fetch_add(1, Ordering::SeqCst);
                    }
                    state.readiness_failed.store(true, Ordering::SeqCst);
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
    substrate.budgets.bounded_failed_create_cleanup = !matches!(
        expected,
        ExpectedEnd::ContendedCleanup(_, false) | ExpectedEnd::TornDownFlagOff(_)
    );
    substrate.store.revoked_cleanup_max_delay = Some(Duration::from_millis(250));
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
    if matches!(
        (expected, cleanup_delete),
        (ExpectedEnd::ContendedCleanup(_, true), _) | (_, CleanupDelete::Rejected)
    ) {
        substrate.task_tracker.close();
        tokio::time::timeout(Duration::from_secs(10), substrate.task_tracker.wait())
            .await
            .map_err(|_| "cancel guard")?;
    } else {
        assert!(substrate.task_tracker.is_empty(), "no background cleanup");
    }
    let pod_name = state
        .pod_name
        .lock()
        .unwrap()
        .clone()
        .expect("the pod was created");
    let deletes = requests_matching(&log, &Method::DELETE);
    let uid_s = format!("{pod_name}-uid");
    let assert_fenced_delete = |d: &crate::test_fixtures::KubeRequest| {
        let b = d.body.as_ref();
        let u = b.and_then(|v| v["preconditions"]["uid"].as_str());
        assert_eq!((&d.path, u), (&pod_path(&pod_name), Some(uid_s.as_str())));
    };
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
            assert_eq!(substrate.cancel_tracker.recorded_cancels(), 0);
        }
        ExpectedEnd::TornDown(error) | ExpectedEnd::TornDownFlagOff(error) => {
            let outcome = outcome.err().ok_or("expected the create to fail")?;
            assert!(
                error.matches(&outcome),
                "expected {error:?}, got {outcome:?}"
            );
            // Rejected DELETEs (500) hand off to CancelGuard's bounded retry worker, so >= 2 UID-fenced DELETEs occur.
            let rejected = matches!(cleanup_delete, CleanupDelete::Rejected);
            assert!(
                if rejected {
                    deletes.len() >= 2
                } else {
                    deletes.len() == 1
                },
                "{deletes:?}"
            );
            deletes.iter().for_each(assert_fenced_delete);
            if cleanup_delete.records_successor_uid() {
                assert_eq!(
                    (
                        active,
                        execution_row(&db.pool, sandbox_id, 1).await?.2.as_deref()
                    ),
                    (1, Some("successor-uid"))
                );
            } else if matches!(cleanup_delete, CleanupDelete::Rejected) {
                assert_eq!(active, 1, "rejected DELETE retains active execution");
            } else {
                assert_eq!(active, 0, "the execution must be retired");
            }
            assert_eq!(
                substrate.cancel_tracker.recorded_cancels(),
                u64::from(rejected)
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
                "the claim is left for reconciliation when cleanup does not run"
            );
            assert_eq!(substrate.cancel_tracker.recorded_cancels(), 1);
        }
        ExpectedEnd::ContendedCleanup(error, bounded) => {
            let err = outcome.err().ok_or("expected create to fail")?;
            assert!(
                error.matches(&err) && state.delete_during_table_lock.load(Ordering::SeqCst) == 0
            );
            if !bounded {
                assert!(
                    deletes.is_empty()
                        && active == 1
                        && substrate.cancel_tracker.recorded_cancels() == 0
                );
                return Ok(());
            }
            assert!(!deletes.is_empty());
            deletes.iter().for_each(assert_fenced_delete);
            let q = sql!(
                "SELECT s.lifecycle, e.activation_attempt_target_state FROM sandboxes s LEFT JOIN sandbox_k8s_executions e ON e.sandbox_id = s.id AND e.active WHERE s.id = $1"
            );
            let r: (String, Option<String>) = sqlx::query_as(q)
                .bind(sandbox_id.as_uuid())
                .fetch_one(&db.pool)
                .await?;
            assert!(active == 1 && r.1.is_none() && r.0 == "creating");
            assert_eq!(substrate.cancel_tracker.recorded_cancels(), 1);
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
    sub.budgets.bounded_failed_create_cleanup = true;
    sub.store.revoked_cleanup_max_delay = Some(Duration::from_millis(250));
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
    let fg = (
        st.dels.load(Ordering::SeqCst),
        st.gets.load(Ordering::SeqCst),
        st.sup_gets.load(Ordering::SeqCst),
    );
    sub.task_tracker.close();
    tokio::time::timeout(Duration::from_secs(10), sub.task_tracker.wait())
        .await
        .expect("background cancel cleanup");
    let db_node = pplx_space_sandbox_store::get(&db.pool, sid)
        .await?
        .unwrap()
        .active_node_id;
    let cur = sub.store.active_execution_status(sid).await?;
    let active = usize::from(cur.is_some());
    assert!(matches!(res, Err(SubstrateError::Failed { .. })));
    // Unconfirmed DELETEs hand off to CancelGuard's bounded retry worker, adding background DELETE/GET retries while retaining tracking.
    let bg = matches!(
        post_pod,
        PostCreatePod::PostGetUnavailableDeleteConflict | PostCreatePod::TerminatingSameUid
    );
    assert_eq!(sub.cancel_tracker.recorded_cancels(), u64::from(bg));
    if bg {
        assert!(fg.0 == 1 && fg.1 >= 3 && fg.2 >= 2);
        let d = st.dels.load(Ordering::SeqCst);
        let g = st.gets.load(Ordering::SeqCst);
        let s = st.sup_gets.load(Ordering::SeqCst);
        assert!(db_node.is_some() && active == 1 && d >= 2 && g >= 4 && s >= 3);
        return Ok(());
    }
    let expected = match post_pod {
        PostCreatePod::TakenOverBySuspend => ((true, 1, 0), 2, 1),
        PostCreatePod::StaleSameUidDegradedWatch => ((false, 0, 1), 2, 2),
        PostCreatePod::PreScheduledSupersededUid => {
            assert_eq!(
                cur.and_then(|r| r.pod_uid.map(|u| u.to_string()))
                    .as_deref(),
                Some("successor-uid")
            );
            ((true, 1, 1), 3, 2)
        }
        PostCreatePod::PreScheduledUnregisteredNode => ((false, 0, 1), 0, 0),
        _ => ((false, 0, 1), 3, 2),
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
