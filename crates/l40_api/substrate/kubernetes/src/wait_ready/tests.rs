mod fallback_and_proxy;
pub(crate) mod pre_probe_deferral;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::http::{Method, StatusCode};
use k8s_openapi::api::core::v1::{
    Container, Node, NodeAddress, NodeStatus, Pod, PodCondition, PodSchedulingGate,
    ResourceRequirements,
};
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use kube::runtime::watcher::Event;
use pplx_space_node_api_sim::{
    ScriptedWorker, ScriptedWorkerConfig, WORKER_NODE, start_scripted_worker,
};
use pplx_space_sandbox_model::{SandboxActivationAttemptId, SandboxId};
use sqlx::PgPool;

use super::super::pod_reflector::{PodEventSignal, PodEvents};
use super::super::sandbox_pod_view::{SandboxPodView, SandboxPodWriter, sandbox_pod_cache};
use super::super::test_fixtures::sandbox_pod;
use super::super::test_fixtures::{
    BoxError, KubeLog, KubeReply, kube_status, pod_path, pod_reply, requests_matching,
    scripted_kube_client, scripted_kube_client_async,
};
use super::super::test_fixtures::{node_api_pod_on_node, substrate_with_inventory_caches_and_pool};
use super::*;
use crate::adapter::{KueueTimeoutCleanupTarget, KueueTimeoutResolution};
use crate::metrics::sandbox::api::SandboxApiMetricIdentity;
use pplx_space_sandbox_test_fixtures::{insert_running_k8s_execution, insert_unplaced_k8s_sandbox};

const PODS_PATH: &str = "/api/v1/namespaces/space/pods";

/// The age limit the execution reads take for their `create_age_expired`
/// flag, which these tests don't read.
const IGNORED_AGE_SECS: i64 = 0;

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

fn build_reflector_substrate(
    pool: PgPool,
    client: Client,
    worker: Option<&ScriptedWorker>,
) -> (
    KubernetesSubstrate,
    Arc<Mutex<SandboxPodWriter>>,
    tokio::sync::broadcast::Sender<PodEventSignal>,
) {
    let node_api_pods = if worker.is_some() {
        let mut pod = node_api_pod_on_node("node-api-a", WORKER_NODE);
        pod.status.as_mut().unwrap().pod_ip = Some("127.0.0.1".to_string());
        vec![pod]
    } else {
        Vec::new()
    };
    let mut substrate =
        substrate_with_inventory_caches_and_pool(node_api_pods, vec![worker_node()], pool);
    let (pod_store, pod_indexes, mut writer) = sandbox_pod_cache();
    writer.apply_watcher_event(&Event::Init);
    writer.apply_watcher_event(&Event::InitDone);
    let (pod_events, events_tx, _subscribed) = PodEvents::for_test_with_sender();
    substrate.k8s.client = client;
    if let Some(w) = worker {
        substrate.k8s.sandbox_proxy_port = w.port;
        substrate.k8s.node_api_port = w.port;
    }
    substrate.pod_store = pod_store;
    substrate.pod_network_slots = pod_indexes.network_slots;
    substrate.pod_client_index = pod_indexes.client_pods;
    substrate.pod_events = pod_events;
    (substrate, Arc::new(Mutex::new(writer)), events_tx)
}

fn apply_pod(
    writer: &Mutex<SandboxPodWriter>,
    events_tx: &tokio::sync::broadcast::Sender<PodEventSignal>,
    pod_name: &str,
    pod: Pod,
) {
    writer
        .lock()
        .unwrap()
        .apply_watcher_event(&Event::Apply(SandboxPodView::from(pod)));
    let _ = events_tx.send(PodEventSignal::Pod(pod_name.to_string()));
}

/// Seed generation 1's active execution as a create claims it: `creating`
/// with no pod, or, with a pod UID, `recovering` with its pod recorded.
async fn insert_execution_state(
    pool: &PgPool,
    sandbox_id: SandboxId,
    pod_name: &str,
    pod_uid: Option<&str>,
    state: &str,
) -> Result<(), BoxError> {
    use pplx_space_sandbox_store::k8s_executions::{claim, materialize, transition};

    claim::insert_creating_claim(pool, sandbox_id, 1, pod_name, "space")
        .await?
        .ok_or("the execution claim conflicted")?;
    if state == "recovering"
        && transition::compare_and_set_active_state(pool, sandbox_id, 1, "recovering", "creating")
            .await?
            .is_none()
    {
        return Err("no creating claim to mark recovering".into());
    }
    if pod_uid.is_some()
        && !materialize::record_pod_metadata(pool, sandbox_id, 1, pod_uid, None).await?
    {
        return Err("no execution to record the pod on".into());
    }
    let seeded = pplx_space_sandbox_store::debug_reads::executions(pool, sandbox_id)
        .await?
        .into_iter()
        .find(|execution| execution.generation == 1)
        .ok_or("no generation-1 execution")?
        .state;
    if seeded != state {
        return Err(format!("seeded {seeded}, not {state}").into());
    }
    Ok(())
}

async fn wait_create_ip(
    substrate: &KubernetesSubstrate,
    sandbox_id: SandboxId,
    target: &PodProxyWaitTarget<'_>,
    budget: Duration,
) -> Result<Option<(PodIp, PodIpSource)>, SubstrateError> {
    match wait_ip_with_kueue_action(
        substrate,
        sandbox_id,
        target,
        budget,
        KueueAdmissionTimeoutAction::DetectOwnedPod,
    )
    .await?
    {
        PodIpWaitOutcome::Assigned(ip, src) => Ok(Some((ip, src))),
        PodIpWaitOutcome::TimedOut => Ok(None),
        PodIpWaitOutcome::KueueAdmissionTimedOut(timeout) => {
            panic!("unexpected KueueAdmissionTimedOut in wait_create_ip: {timeout:?}")
        }
    }
}

async fn wait_ip_with_kueue_action(
    substrate: &KubernetesSubstrate,
    sandbox_id: SandboxId,
    target: &PodProxyWaitTarget<'_>,
    budget: Duration,
    kueue_timeout_action: KueueAdmissionTimeoutAction,
) -> Result<PodIpWaitOutcome, SubstrateError> {
    substrate
        .wait_for_pod_ip_assignment(
            SandboxApiMetricIdentity::native("create"),
            sandbox_id,
            target,
            Instant::now() + budget,
            None,
            PreIpWaitOptions {
                handoff: None,
                kueue_timeout_action,
                refused_kueue_rvs: None,
                kueue_gate_timer: None,
            },
        )
        .await
}

fn assert_no_kube_gets_or_watches(log: &KubeLog) {
    let gets = requests_matching(log, &Method::GET);
    assert!(
        gets.is_empty(),
        "healthy reflector readiness must issue zero GET/watch requests: {gets:?}"
    );
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum HealthyReflectorResolution {
    PublishedIp,
    NodeReportedBeforePublish,
}

#[rstest::rstest]
#[case::published_ip_after_scheduling(HealthyReflectorResolution::PublishedIp)]
#[case::node_reported_ip_on_scheduled_event(HealthyReflectorResolution::NodeReportedBeforePublish)]
#[tokio::test(flavor = "current_thread")]
async fn reflector_resolves_pod_ip_without_kube_gets_or_watches(
    #[case] mode: HealthyReflectorResolution,
) -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process_with_owned_token_files() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let (pod_name, pod_uid) = ("space-sbx-reflector-ready-g1", "reflector-ready-uid");
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "creating").await?;
    insert_running_k8s_execution(&db.pool, sandbox_id, 1, pod_name, pod_uid, None, true).await?;

    let worker = start_scripted_worker(ScriptedWorkerConfig::new([])).await?;
    if mode == HealthyReflectorResolution::NodeReportedBeforePublish {
        let mut record = pplx_space_node_api_sim::SandboxRecord::new_creating(
            sandbox_id.to_string(),
            "seed".into(),
            "fc".into(),
            "test".into(),
            None,
            false,
        )
        .with_allocation(1, pod_uid, "198.51.100.42");
        record.status = "running".into();
        worker.sim.insert_new(record).await?;
    }

    let (client, log) =
        scripted_kube_client(|_| kube_status(StatusCode::BAD_REQUEST, "BadRequest"));
    let (substrate, writer, events_tx) =
        build_reflector_substrate(db.pool.clone(), client, Some(&worker));

    // Keep `events_tx` alive across `wait_create_ip`: dropping the last sender
    // when `driver` exits closes `PodEvents`, causing `pod_reflector_degrade_at`
    // to arm a fallback GET after `TEST_REFLECTOR_WAIT` (20ms) while
    // `node_reported_pod_ip` is still in flight.
    let driver = tokio::spawn({
        let writer = Arc::clone(&writer);
        let events_tx = events_tx.clone();
        async move {
            tokio::task::yield_now().await;
            let mut unscheduled = sandbox_pod(pod_name, pod_uid, sandbox_id, 1, "Pending", None);
            unscheduled.spec.as_mut().unwrap().node_name = None;
            apply_pod(&writer, &events_tx, pod_name, unscheduled);
            tokio::task::yield_now().await;

            apply_pod(
                &writer,
                &events_tx,
                pod_name,
                sandbox_pod(pod_name, pod_uid, sandbox_id, 1, "Pending", None),
            );
            if mode == HealthyReflectorResolution::PublishedIp {
                tokio::task::yield_now().await;
                apply_pod(
                    &writer,
                    &events_tx,
                    pod_name,
                    sandbox_pod(
                        pod_name,
                        pod_uid,
                        sandbox_id,
                        1,
                        "Running",
                        Some("127.0.0.1"),
                    ),
                );
            }
        }
    });

    let target = PodProxyWaitTarget {
        generation: 1,
        pod_name,
        pod_uid: Some(pod_uid),
    };
    let (ip, source) = wait_create_ip(&substrate, sandbox_id, &target, Duration::from_secs(2))
        .await?
        .expect("pod IP resolved");
    driver.await?;
    drop(events_tx);

    assert_no_kube_gets_or_watches(&log);
    let expected = match mode {
        HealthyReflectorResolution::PublishedIp => ("127.0.0.1", PodIpSource::Published),
        HealthyReflectorResolution::NodeReportedBeforePublish => {
            ("198.51.100.42", PodIpSource::NodeReported)
        }
    };
    assert_eq!((ip, source), (PodIp::parse(expected.0)?, expected.1));
    let stored_node = pplx_space_sandbox_store::debug_reads::executions(&db.pool, sandbox_id)
        .await?
        .into_iter()
        .find(|execution| execution.generation == 1)
        .ok_or("no generation-1 execution")?
        .k8s_node_name;
    assert_eq!(stored_node.as_deref(), Some(WORKER_NODE));
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ReflectorWakeEdge {
    InitDoneRelist,
    BroadcastLag,
}

#[rstest::rstest]
#[case::relist_init_done_swaps_store(ReflectorWakeEdge::InitDoneRelist)]
#[case::lagged_receiver_rechecks_store(ReflectorWakeEdge::BroadcastLag)]
#[tokio::test(flavor = "current_thread")]
async fn reflector_recovers_relist_and_lag_without_kube_gets(
    #[case] edge: ReflectorWakeEdge,
) -> Result<(), BoxError> {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let (pod_name, pod_uid) = ("space-sbx-reflector-edge-g1", "reflector-edge-uid");
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "creating").await?;
    insert_running_k8s_execution(&db.pool, sandbox_id, 1, pod_name, pod_uid, None, true).await?;

    let (client, log) =
        scripted_kube_client(|_| kube_status(StatusCode::BAD_REQUEST, "BadRequest"));
    let (mut substrate, writer, events_tx) =
        build_reflector_substrate(db.pool.clone(), client, None);
    substrate.budgets.reflector_wait = Duration::from_millis(200);

    let driver = tokio::spawn({
        let writer = Arc::clone(&writer);
        async move {
            tokio::task::yield_now().await;
            let ready = sandbox_pod(
                pod_name,
                pod_uid,
                sandbox_id,
                1,
                "Running",
                Some("192.0.2.15"),
            );
            match edge {
                ReflectorWakeEdge::InitDoneRelist => {
                    writer.lock().unwrap().apply_watcher_event(&Event::Init);
                    let _ = events_tx.send(PodEventSignal::CacheDegraded);
                    tokio::task::yield_now().await;
                    {
                        let mut guard = writer.lock().unwrap();
                        guard.apply_watcher_event(&Event::InitApply(SandboxPodView::from(ready)));
                        guard.apply_watcher_event(&Event::InitDone);
                    }
                    let _ = events_tx.send(PodEventSignal::Relisted);
                }
                ReflectorWakeEdge::BroadcastLag => {
                    apply_pod(&writer, &events_tx, pod_name, ready);
                    for idx in 0..1_100 {
                        let _ = events_tx.send(PodEventSignal::Pod(format!("other-pod-{idx}")));
                    }
                }
            }
        }
    });

    let target = PodProxyWaitTarget {
        generation: 1,
        pod_name,
        pod_uid: Some(pod_uid),
    };
    let (ip, source) = wait_create_ip(&substrate, sandbox_id, &target, Duration::from_secs(2))
        .await?
        .expect("pod IP resolved");
    driver.await?;

    assert_eq!(
        (ip, source),
        (PodIp::parse("192.0.2.15")?, PodIpSource::Published)
    );
    assert_no_kube_gets_or_watches(&log);
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum DegradedWatchCase {
    SamePodPending,
    StaleReplacedUidSettled,
    UnpersistedCreateMetadata,
    RecoveringExecution,
    SignalStormDuringRelist,
}

#[rstest::rstest]
#[case::same_pod_pending(DegradedWatchCase::SamePodPending)]
#[case::stale_replaced_uid_settled(DegradedWatchCase::StaleReplacedUidSettled)]
#[case::unpersisted_create_metadata(DegradedWatchCase::UnpersistedCreateMetadata)]
#[case::recovering_execution(DegradedWatchCase::RecoveringExecution)]
#[case::signal_storm_during_relist(DegradedWatchCase::SignalStormDuringRelist)]
#[tokio::test(flavor = "current_thread")]
async fn degraded_watch_falls_back_to_bounded_get_and_stops_polling_once_healthy(
    #[case] case: DegradedWatchCase,
) -> Result<(), BoxError> {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let (pod_name, pod_uid) = ("space-sbx-degraded-watch-g1", "degraded-watch-uid");
    let lifecycle = if case == DegradedWatchCase::RecoveringExecution {
        "started"
    } else {
        "creating"
    };
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, lifecycle).await?;
    match case {
        DegradedWatchCase::UnpersistedCreateMetadata => {
            insert_execution_state(&db.pool, sandbox_id, pod_name, None, "creating").await?;
        }
        DegradedWatchCase::RecoveringExecution => {
            insert_execution_state(&db.pool, sandbox_id, pod_name, Some(pod_uid), "recovering")
                .await?;
        }
        _ => {
            insert_running_k8s_execution(&db.pool, sandbox_id, 1, pod_name, pod_uid, None, true)
                .await?;
        }
    }

    let get_count = Arc::new(AtomicUsize::new(0));
    let get_notify = Arc::new(tokio::sync::Notify::new());
    let (reply_gets, reply_notify) = (Arc::clone(&get_count), Arc::clone(&get_notify));
    let get_returns_ready = matches!(
        case,
        DegradedWatchCase::UnpersistedCreateMetadata
            | DegradedWatchCase::RecoveringExecution
            | DegradedWatchCase::SignalStormDuringRelist
    );
    let (client, log) = scripted_kube_client(move |request| {
        if request.method == Method::GET && request.path == pod_path(pod_name) {
            reply_gets.fetch_add(1, Ordering::SeqCst);
            reply_notify.notify_waiters();
            let (phase, ip) = if get_returns_ready {
                ("Running", Some("192.0.2.99"))
            } else {
                ("Pending", None)
            };
            pod_reply(&sandbox_pod(pod_name, pod_uid, sandbox_id, 1, phase, ip))
        } else {
            kube_status(StatusCode::BAD_REQUEST, "BadRequest")
        }
    });
    let (substrate, writer, events_tx) = build_reflector_substrate(db.pool.clone(), client, None);
    let initial_cached = match case {
        DegradedWatchCase::StaleReplacedUidSettled => Some(sandbox_pod(
            pod_name,
            "stale-prior-uid",
            sandbox_id,
            1,
            "Running",
            Some("192.0.2.1"),
        )),
        DegradedWatchCase::SamePodPending => Some(sandbox_pod(
            pod_name, pod_uid, sandbox_id, 1, "Pending", None,
        )),
        _ => None,
    };
    if let Some(pod) = initial_cached {
        writer
            .lock()
            .unwrap()
            .apply_watcher_event(&Event::Apply(SandboxPodView::from(pod)));
    }

    let driver = tokio::spawn({
        let (writer, get_count) = (Arc::clone(&writer), Arc::clone(&get_count));
        async move {
            tokio::task::yield_now().await;
            assert_eq!(get_count.load(Ordering::SeqCst), 0);
            writer.lock().unwrap().mark_watch_error();
            let _ = events_tx.send(PodEventSignal::CacheDegraded);
            if case == DegradedWatchCase::SignalStormDuringRelist {
                let (storm_tx, storm_gets) = (events_tx.clone(), Arc::clone(&get_count));
                tokio::spawn(async move {
                    while storm_gets.load(Ordering::SeqCst) == 0 {
                        let _ = storm_tx.send(PodEventSignal::Pod(pod_name.to_string()));
                        tokio::time::sleep(Duration::from_millis(4)).await;
                    }
                });
            }
            get_notify.notified().await;
            assert_eq!(get_count.load(Ordering::SeqCst), 1);
            if get_returns_ready {
                return;
            }
            {
                let mut guard = writer.lock().unwrap();
                guard.apply_watcher_event(&Event::Init);
                if case == DegradedWatchCase::SamePodPending {
                    guard.apply_watcher_event(&Event::InitApply(SandboxPodView::from(
                        sandbox_pod(pod_name, pod_uid, sandbox_id, 1, "Pending", None),
                    )));
                }
                guard.apply_watcher_event(&Event::InitDone);
            }
            let _ = events_tx.send(PodEventSignal::Relisted);
            tokio::task::yield_now().await;
            apply_pod(
                &writer,
                &events_tx,
                pod_name,
                sandbox_pod(
                    pod_name,
                    pod_uid,
                    sandbox_id,
                    1,
                    "Running",
                    Some("192.0.2.99"),
                ),
            );
        }
    });

    let target = PodProxyWaitTarget {
        generation: 1,
        pod_name,
        pod_uid: (case != DegradedWatchCase::RecoveringExecution).then_some(pod_uid),
    };
    // Only a bound: every case resolves from the fallback GET or from the
    // pod applied after the relist, never by running this out. The wait makes
    // Postgres round trips, and the Postgres the tests share has stalled for
    // longer than the 2 s this used to allow.
    let handoff = PreIpHandoff::default();
    let PodIpWaitOutcome::Assigned(ip, source) = substrate
        .wait_for_pod_ip_assignment(
            SandboxApiMetricIdentity::native("create"),
            sandbox_id,
            &target,
            Instant::now() + Duration::from_secs(30),
            None,
            PreIpWaitOptions {
                handoff: Some(&handoff),
                ..Default::default()
            },
        )
        .await?
    else {
        panic!("pod IP resolved");
    };
    driver.await?;

    assert_eq!(
        (ip, source),
        (PodIp::parse("192.0.2.99")?, PodIpSource::Published)
    );
    let read_exec = || async {
        let execution = pplx_space_sandbox_store::debug_reads::executions(&db.pool, sandbox_id)
            .await?
            .into_iter()
            .find(|execution| execution.generation == 1 && execution.active)
            .ok_or("no active generation-1 execution")?;
        Ok::<_, BoxError>((
            execution.pod_uid.map(|uid| uid.as_str().to_owned()),
            execution.pod_ip,
            execution.state,
        ))
    };
    if case == DegradedWatchCase::RecoveringExecution {
        let (pre_uid, pre_ip, pre_state) = read_exec().await?;
        assert_eq!(pre_uid.as_deref(), Some(pod_uid));
        assert_eq!(pre_ip.as_deref(), None);
        assert_eq!(pre_state, "recovering");
        let mut post = PostIpProxyState::new(&substrate, &target, (ip, source), &handoff);
        assert!(
            substrate
                .record_confirmed(sandbox_id, ip, source, &target, &mut post)
                .await?
        );
    }
    let (stored_uid, stored_ip, stored_state) = read_exec().await?;
    assert_eq!(stored_uid.as_deref(), Some(pod_uid));
    assert_eq!(stored_ip.as_deref(), Some("192.0.2.99"));
    assert_eq!(
        stored_state,
        if case == DegradedWatchCase::RecoveringExecution {
            "recovering"
        } else {
            "running"
        }
    );
    let gets = requests_matching(&log, &Method::GET);
    assert!(gets.iter().all(|r| r.path != PODS_PATH));
    assert_eq!(gets.len(), 1);
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum StaleWaiterGuardCase {
    SuccessorGeneration,
    SameGenerationReplacedUid,
    SameGenerationCreatingReplacement404,
}

#[rstest::rstest]
#[case::successor_generation(StaleWaiterGuardCase::SuccessorGeneration)]
#[case::same_generation_replaced_uid(StaleWaiterGuardCase::SameGenerationReplacedUid)]
#[case::same_generation_creating_replacement_404(
    StaleWaiterGuardCase::SameGenerationCreatingReplacement404
)]
#[tokio::test(flavor = "current_thread")]
async fn stale_waiter_fallback_preserves_replacement_execution(
    #[case] case: StaleWaiterGuardCase,
) -> Result<(), BoxError> {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let pod_name = "space-sbx-successor-g1";
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "creating").await?;
    match case {
        StaleWaiterGuardCase::SuccessorGeneration => {
            insert_running_k8s_execution(&db.pool, sandbox_id, 2, "sbx-g2", "gen2-uid", None, true)
                .await?;
        }
        StaleWaiterGuardCase::SameGenerationReplacedUid => {
            insert_running_k8s_execution(&db.pool, sandbox_id, 1, pod_name, "gen1-new", None, true)
                .await?;
        }
        StaleWaiterGuardCase::SameGenerationCreatingReplacement404 => {
            insert_execution_state(&db.pool, sandbox_id, pod_name, None, "creating").await?;
        }
    }

    let (client, log) = scripted_kube_client(move |request| {
        if case == StaleWaiterGuardCase::SameGenerationCreatingReplacement404
            && request.method == Method::GET
            && request.path == pod_path(pod_name)
        {
            kube_status(StatusCode::NOT_FOUND, "NotFound")
        } else {
            kube_status(StatusCode::BAD_REQUEST, "BadRequest")
        }
    });
    let (substrate, writer, events_tx) = build_reflector_substrate(db.pool.clone(), client, None);
    if case == StaleWaiterGuardCase::SameGenerationCreatingReplacement404 {
        let old_pod = sandbox_pod(pod_name, "gen1-uid", sandbox_id, 1, "Pending", None);
        apply_pod(&writer, &events_tx, pod_name, old_pod.clone());
        tokio::spawn(async move {
            tokio::task::yield_now().await;
            writer
                .lock()
                .unwrap()
                .apply_watcher_event(&Event::Delete(SandboxPodView::from(old_pod)));
            let _ = events_tx.send(PodEventSignal::Pod(pod_name.to_string()));
        });
    } else {
        writer.lock().unwrap().mark_watch_error();
    }

    let target = PodProxyWaitTarget {
        generation: 1,
        pod_name,
        pod_uid: Some("gen1-uid"),
    };
    let resolved =
        wait_create_ip(&substrate, sandbox_id, &target, Duration::from_millis(60)).await?;
    assert_eq!(resolved, None);
    if case != StaleWaiterGuardCase::SameGenerationCreatingReplacement404 {
        assert_no_kube_gets_or_watches(&log);
    }
    let active_state = pplx_space_sandbox_store::k8s_executions::active_execution(
        &db.pool,
        sandbox_id,
        IGNORED_AGE_SECS,
    )
    .await?
    .map(|execution| execution.state);
    assert!(
        active_state.is_some(),
        "replacement execution must stay active"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn terminal_verification_retries_after_bounded_get_timeout() -> Result<(), BoxError> {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let (pod_name, pod_uid) = ("space-sbx-terminal-retry-g1", "terminal-retry-uid");
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "creating").await?;
    insert_running_k8s_execution(&db.pool, sandbox_id, 1, pod_name, pod_uid, None, true).await?;

    let (get_attempts, deleted) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let delete_notify = Arc::new(tokio::sync::Notify::new());
    let failed_pod = sandbox_pod(pod_name, pod_uid, sandbox_id, 1, "Failed", None);
    let (reply_gets, reply_deleted, reply_notify, reply_pod) = (
        Arc::clone(&get_attempts),
        Arc::clone(&deleted),
        Arc::clone(&delete_notify),
        failed_pod.clone(),
    );
    let (client, _) = scripted_kube_client(move |request| {
        if request.method == Method::GET && request.path == pod_path(pod_name) {
            if reply_deleted.load(Ordering::SeqCst) > 0 {
                kube_status(StatusCode::NOT_FOUND, "NotFound")
            } else if reply_gets.fetch_add(1, Ordering::SeqCst) == 0 {
                KubeReply::Hang
            } else {
                pod_reply(&reply_pod)
            }
        } else if request.method == Method::DELETE && request.path == pod_path(pod_name) {
            reply_deleted.fetch_add(1, Ordering::SeqCst);
            reply_notify.notify_waiters();
            kube_status(StatusCode::OK, "Success")
        } else {
            kube_status(StatusCode::BAD_REQUEST, "BadRequest")
        }
    });
    let (mut substrate, writer, events_tx) =
        build_reflector_substrate(db.pool.clone(), client, None);
    substrate.budgets.readiness_pod_get = Duration::from_millis(20);
    tokio::spawn(async move {
        tokio::task::yield_now().await;
        apply_pod(&writer, &events_tx, pod_name, failed_pod);
    });

    let target = PodProxyWaitTarget {
        generation: 1,
        pod_name,
        pod_uid: Some(pod_uid),
    };
    let (_, resolved) = tokio::join!(
        delete_notify.notified(),
        wait_create_ip(&substrate, sandbox_id, &target, Duration::from_millis(450)),
    );
    assert_eq!(resolved?, None);
    assert!(get_attempts.load(Ordering::SeqCst) >= 2);
    assert_eq!(deleted.load(Ordering::SeqCst), 1);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn reflector_fails_fast_when_cached_pod_turns_unschedulable() -> Result<(), BoxError> {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let (pod_name, pod_uid) = ("space-sbx-unschedulable-g1", "unschedulable-uid");
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "creating").await?;
    insert_running_k8s_execution(&db.pool, sandbox_id, 1, pod_name, pod_uid, None, true).await?;

    let (client, log) =
        scripted_kube_client(|_| kube_status(StatusCode::BAD_REQUEST, "BadRequest"));
    let (substrate, writer, events_tx) = build_reflector_substrate(db.pool.clone(), client, None);
    let driver = tokio::spawn(async move {
        tokio::task::yield_now().await;
        let mut pod = sandbox_pod(pod_name, pod_uid, sandbox_id, 1, "Pending", None);
        pod.spec.as_mut().unwrap().node_name = None;
        pod.status.as_mut().unwrap().conditions = Some(vec![PodCondition {
            type_: "PodScheduled".to_string(),
            status: "False".to_string(),
            reason: Some("Unschedulable".to_string()),
            message: Some("0/3 nodes are available: Insufficient cpu.".to_string()),
            ..Default::default()
        }]);
        apply_pod(&writer, &events_tx, pod_name, pod);
    });

    let target = PodProxyWaitTarget {
        generation: 1,
        pod_name,
        pod_uid: Some(pod_uid),
    };
    let err = wait_create_ip(&substrate, sandbox_id, &target, Duration::from_secs(2))
        .await
        .expect_err("unschedulable pod must fail fast");
    driver.await?;
    assert!(matches!(err, SubstrateError::Unschedulable { .. }));
    assert_no_kube_gets_or_watches(&log);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn read_sandbox_pod_keeps_waiting_past_unsettled_relist() -> Result<(), BoxError> {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let (pod_name, pod_uid) = ("space-sbx-relist-read-g1", "relist-read-uid");
    let gets = Arc::new(AtomicUsize::new(0));
    let reply_gets = Arc::clone(&gets);
    let (client, _) = scripted_kube_client(move |_| {
        reply_gets.fetch_add(1, Ordering::SeqCst);
        kube_status(StatusCode::INTERNAL_SERVER_ERROR, "UnexpectedGet")
    });
    let (mut substrate, writer, events_tx) = build_reflector_substrate(db.pool, client, None);
    substrate.budgets.reflector_wait = Duration::from_secs(2);
    let read_fut = substrate.read_sandbox_pod(pod_name);
    let drive_fut = async {
        tokio::task::yield_now().await;
        let _ = events_tx.send(PodEventSignal::Relisted);
        tokio::task::yield_now().await;
        apply_pod(
            &writer,
            &events_tx,
            pod_name,
            sandbox_pod(
                pod_name,
                pod_uid,
                sandbox_id,
                1,
                "Running",
                Some("10.0.9.9"),
            ),
        );
    };
    let (pod, ()) = tokio::join!(read_fut, drive_fut);
    assert_eq!(pod?.expect("settled pod").pod_ip(), Some("10.0.9.9"));
    assert_eq!(gets.load(Ordering::SeqCst), 0);
    Ok(())
}

#[tokio::test]
async fn unpinned_wait_revalidates_stale_cached_unschedulable_and_adopts_replacement()
-> Result<(), BoxError> {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sbx = SandboxId::new();
    let (pod_name, old_uid, new_uid) = ("space-sbx-unpinned-replace-g1", "old-uid-1", "new-uid-2");
    insert_unplaced_k8s_sandbox(&db.pool, sbx, "started").await?;
    insert_running_k8s_execution(&db.pool, sbx, 1, pod_name, old_uid, Some("10.0.1.1"), true)
        .await?;
    let running_pod = |uid: &str, ip: &str, rv: Option<&str>| {
        let mut p = sandbox_pod(pod_name, uid, sbx, 1, "Running", Some(ip));
        p.metadata.resource_version = rv.map(str::to_owned);
        p
    };
    let init_p = running_pod(new_uid, "10.0.8.8", Some("10"));
    let reply_pod = Arc::new(std::sync::Mutex::new(init_p));
    let served = Arc::clone(&reply_pod);
    let (client, log) = scripted_kube_client(move |_| pod_reply(&served.lock().unwrap()));
    let (sub, writer, events_tx) = build_reflector_substrate(db.pool.clone(), client, None);
    let row_uid_ip = || async {
        let r = sub.store.active_execution_status(sbx).await?.unwrap();
        Ok::<_, BoxError>((r.pod_uid.map(|u| u.to_string()), r.pod_ip))
    };
    let mut stale_unsched = sandbox_pod(pod_name, old_uid, sbx, 1, "Pending", None);
    stale_unsched.spec.as_mut().unwrap().node_name = None;
    let mut cond = PodCondition::default();
    (cond.type_, cond.status, cond.reason) = (
        "PodScheduled".into(),
        "False".into(),
        Some("Unschedulable".into()),
    );
    stale_unsched.status.as_mut().unwrap().conditions = Some(vec![cond]);
    apply_pod(&writer, &events_tx, pod_name, stale_unsched);
    let mut target = PodProxyWaitTarget {
        generation: 1,
        pod_name: "",
        pod_uid: None,
    };
    target.pod_name = pod_name;
    let (obs_tx, _) = tokio::sync::watch::channel(None);
    let (handoff, def_ps) = (
        proxy_reresolve::PreIpHandoff::default(),
        ReadinessPersistedState::default(),
    );
    let mut dirty = def_ps.clone();
    (dirty.0, dirty.1) = (Some("stale".into()), Some("stale".into()));
    handoff.set_persisted(dirty);
    handoff.set_persisted(def_ps.clone());
    assert_eq!(handoff.persisted(), Some(def_ps));
    let dl = Instant::now() + Duration::from_secs(2);
    let rf = sub.reflect_until_pod_ip_assigned(
        sbx,
        &target,
        dl,
        &obs_tx,
        PreIpWaitOptions {
            handoff: Some(&handoff),
            kueue_timeout_action: KueueAdmissionTimeoutAction::ObserveOnly,
            refused_kueue_rvs: None,
            kueue_gate_timer: None,
        },
    );
    let ReflectPodIpOutcome::Assigned(resolved_ip, _) = rf.await? else {
        panic!("expected ReflectPodIpOutcome::Assigned");
    };
    let ip = |s| PodIp::parse(s).unwrap();
    let pub_ip = |s| Some((ip(s), PodIpSource::Published));
    let pp = pod_path(pod_name);
    let gets = || {
        let m = requests_matching(&log, &Method::GET);
        m.into_iter().filter(|r| r.path == pp).count()
    };
    let exp_row = |u: &str, i: Option<&str>| (Some(u.into()), i.map(str::to_owned));
    let g0 = (resolved_ip.0, gets(), row_uid_ip().await?);
    assert_eq!(g0, (ip("10.0.8.8"), 1, exp_row(old_uid, Some("10.0.1.1"))));
    let mut post = proxy_reresolve::PostIpProxyState::new(&sub, &target, resolved_ip, &handoff);
    assert!(
        sub.record_confirmed(sbx, resolved_ip.0, resolved_ip.1, &target, &mut post)
            .await?
    );
    assert_eq!(row_uid_ip().await?, exp_row(new_uid, Some("10.0.8.8")));
    let (far, store) = (Instant::now() + Duration::from_secs(5), &sub.store);
    macro_rules! step_post {
        () => {
            step_post!(None)
        };
        ($pre:expr) => {{
            sub.reresolve_post_ip_proxy_candidate(sbx, &target, far, Instant::now(), &mut post)
                .await?;
            if let Some(expected_pre) = $pre {
                assert_eq!(row_uid_ip().await?, expected_pre);
            }
            if let Some((cand_ip, cand_src)) = post.candidate {
                assert!(
                    sub.record_confirmed(sbx, cand_ip, cand_src, &target, &mut post)
                        .await?
                );
            }
            (post.candidate, gets(), row_uid_ip().await?)
        }};
    }
    let feed_pod = |p: Pod| {
        *reply_pod.lock().unwrap() = p.clone();
        apply_pod(&writer, &events_tx, pod_name, p);
    };
    let p20 = running_pod(new_uid, "10.0.8.9", Some("20"));
    apply_pod(&writer, &events_tx, pod_name, p20);
    let s9 = step_post!(Some(exp_row(new_uid, Some("10.0.8.8"))));
    assert_eq!(s9.0, pub_ip("10.0.8.9"));
    assert_eq!(s9.2, exp_row(new_uid, Some("10.0.8.9")));
    let r9 = store.active_execution_status(sbx).await?.unwrap();
    let h9 = PreIpHandoff::default();
    let ps9 = ReadinessPersistedState(
        Some("node-a".into()),
        Some(new_uid.into()),
        Some(r9.updated_at),
        true,
    );
    h9.set_persisted(ps9);
    post = proxy_reresolve::PostIpProxyState::new(
        &sub,
        &target,
        (ip("10.0.8.9"), PodIpSource::Published),
        &h9,
    );
    store
        .persist_pod_metadata(sbx, 1, Some(new_uid), Some("10.0.8.99"), None)
        .await?;
    apply_pod(
        &writer,
        &events_tx,
        pod_name,
        running_pod(new_uid, "10.0.8.90", Some("21")),
    );
    *reply_pod.lock().unwrap() = running_pod(new_uid, "10.0.8.99", Some("25"));
    assert_eq!(
        step_post!(),
        (pub_ip("10.0.8.99"), 2, exp_row(new_uid, Some("10.0.8.99")))
    );
    assert_eq!(
        step_post!(),
        (pub_ip("10.0.8.99"), 2, exp_row(new_uid, Some("10.0.8.99")))
    );
    let r99 = store.active_execution_status(sbx).await?.unwrap();
    let h99 = PreIpHandoff::default();
    h99.set_persisted(ReadinessPersistedState(
        Some("node-a".into()),
        Some(new_uid.into()),
        Some(r99.updated_at),
        true,
    ));
    post = proxy_reresolve::PostIpProxyState::new(
        &sub,
        &target,
        (ip("10.0.8.99"), PodIpSource::Published),
        &h99,
    );
    store
        .persist_pod_metadata(sbx, 1, Some(new_uid), Some("10.0.8.100"), None)
        .await?;
    apply_pod(
        &writer,
        &events_tx,
        pod_name,
        running_pod(new_uid, "10.0.8.90", Some("26")),
    );
    let mut pend27 = sandbox_pod(pod_name, new_uid, sbx, 1, "Pending", None);
    pend27.metadata.resource_version = Some("27".into());
    *reply_pod.lock().unwrap() = pend27;
    assert_eq!(
        step_post!(),
        (None, 3, exp_row(new_uid, Some("10.0.8.100")))
    );
    assert_eq!(
        step_post!(),
        (None, 3, exp_row(new_uid, Some("10.0.8.100")))
    );
    let h_nots = PreIpHandoff::default();
    let ps_nots = ReadinessPersistedState(Some("node-a".into()), Some(new_uid.into()), None, true);
    h_nots.set_persisted(ps_nots);
    let init100 = (ip("10.0.8.100"), PodIpSource::Published);
    post = proxy_reresolve::PostIpProxyState::new(&sub, &target, init100, &h_nots);
    store
        .persist_pod_metadata(sbx, 1, Some(new_uid), Some("10.0.8.101"), None)
        .await?;
    apply_pod(
        &writer,
        &events_tx,
        pod_name,
        running_pod(new_uid, "10.0.8.90", Some("28")),
    );
    *reply_pod.lock().unwrap() = running_pod(new_uid, "10.0.8.101", Some("29"));
    let s101 = step_post!();
    assert_eq!(
        s101,
        (
            pub_ip("10.0.8.101"),
            4,
            exp_row(new_uid, Some("10.0.8.101"))
        )
    );
    store
        .persist_pod_metadata(sbx, 1, Some(new_uid), Some("10.0.8.102"), None)
        .await?;
    apply_pod(
        &writer,
        &events_tx,
        pod_name,
        running_pod(new_uid, "10.0.8.90", Some("30")),
    );
    let mut del31 = running_pod(new_uid, "10.0.8.102", Some("31"));
    let del_ts = k8s_openapi::jiff::Timestamp::now();
    del31.metadata.deletion_timestamp =
        Some(k8s_openapi::apimachinery::pkg::apis::meta::v1::Time(del_ts));
    *reply_pod.lock().unwrap() = del31;
    // Deferring pre-probe metadata writes on unpinned waits avoids two
    // redundant pre-probe revalidation GETs (dropping cumulative counts from
    // 7 -> 5 here, 8 -> 6 at the creating reset, and 9 -> 7 at deletion).
    let s102 = step_post!();
    assert_eq!(s102, (None, 5, exp_row(new_uid, Some("10.0.8.102"))));
    let c3 = ("new-uid-3", "10.0.8.10", "32", false, 5, 6);
    let c4 = ("new-uid-4", "10.0.8.11", "40", true, 6, 6);
    for (u, ip_s, rv, pre, pend_gets, run_gets) in [c3, c4] {
        if pre {
            let f = store.persist_pod_metadata(sbx, 1, Some(u), None, None);
            f.await?;
        }
        let pre_row = row_uid_ip().await?;
        let mut pend_u = sandbox_pod(pod_name, u, sbx, 1, "Pending", None);
        pend_u.metadata.resource_version = Some(rv.into());
        feed_pod(pend_u);
        assert_eq!(step_post!(), (None, pend_gets, pre_row.clone()));
        assert_eq!(row_uid_ip().await?, pre_row);
        feed_pod(running_pod(u, ip_s, Some(rv)));
        let s_u = step_post!(Some(pre_row.clone()));
        assert_eq!(s_u, (pub_ip(ip_s), run_gets, exp_row(u, Some(ip_s))));
    }
    let cq = pplx_space_sql_locator::sql!(
        "UPDATE sandbox_k8s_executions SET state = 'creating', pod_uid = NULL, pod_ip = NULL, updated_at = updated_at + INTERVAL '1 ms' WHERE sandbox_id = $1"
    );
    sqlx::query(cq).bind(sbx).execute(&db.pool).await?;
    let mut stale_c = running_pod("new-uid-4", "10.0.8.11", Some("42"));
    stale_c.spec.get_or_insert_with(Default::default).node_name = Some("worker-b".into());
    apply_pod(&writer, &events_tx, pod_name, stale_c);
    *reply_pod.lock().unwrap() = sandbox_pod(pod_name, "new-uid-5", sbx, 1, "Pending", None);
    assert_eq!(step_post!(), (None, 6, (None, None)));
    store
        .persist_pod_metadata(sbx, 1, Some("new-uid-4"), Some("10.0.8.11"), None)
        .await?;
    feed_pod(running_pod("new-uid-4", "10.0.8.11", Some("45")));
    let _ = step_post!();
    pplx_space_sandbox_test_fixtures::matrix::stored_lifecycle(&db.pool, sbx, "deleting").await?;
    let mut del_p = running_pod("new-uid-4", "10.0.8.12", Some("50"));
    del_p.spec.get_or_insert_with(Default::default).node_name = Some("worker-del".into());
    feed_pod(del_p);
    sub.reresolve_post_ip_proxy_candidate(sbx, &target, far, Instant::now(), &mut post)
        .await?;
    assert_eq!(post.candidate, pub_ip("10.0.8.12"));
    assert!(
        !sub.record_confirmed(
            sbx,
            ip("10.0.8.12"),
            PodIpSource::Published,
            &target,
            &mut post
        )
        .await?
    );
    assert!(post.is_execution_retired());
    let del_r = store.active_execution_status(sbx).await?.unwrap();
    assert_eq!(del_r.k8s_node_name.as_deref(), Some("node-a"));
    // Fresh state to exercise terminal-pod verification after the deleting rejection retired `post`.
    post = proxy_reresolve::PostIpProxyState::new(
        &sub,
        &target,
        (ip("10.0.8.12"), PodIpSource::Published),
        &PreIpHandoff::default(),
    );
    let mut term_p = running_pod("new-uid-4", "10.0.8.12", Some("55"));
    let ts_now = k8s_openapi::jiff::Timestamp::now();
    term_p.metadata.deletion_timestamp =
        Some(k8s_openapi::apimachinery::pkg::apis::meta::v1::Time(ts_now));
    feed_pod(term_p);
    let st_t = step_post!();
    assert_eq!((st_t.0, st_t.1), (None, 7));
    store
        .persist_pod_metadata(sbx, 1, Some("new-uid-4"), Some("10.0.8.12"), None)
        .await?;
    let (mut snap, mut skip) = (sub.live_execution_snapshot(sbx, 1).await?, None);
    store
        .persist_pod_metadata(sbx, 1, Some("new-uid-4"), Some("10.0.8.13"), None)
        .await?;
    let mut pend58 = sandbox_pod(pod_name, "new-uid-4", sbx, 1, "Pending", None);
    pend58.metadata.resource_version = Some("58".into());
    *reply_pod.lock().unwrap() = pend58.clone();
    let rv56 = running_pod("new-uid-4", "10.0.8.12", Some("56"));
    apply_pod(&writer, &events_tx, pod_name, rv56.clone());
    let step_t0 = Instant::now();
    let (ctx, obs) = ((sbx, &target, (step_t0, far)), (&obs_tx, None));
    macro_rules! step_w {
        () => {{
            let cp = sub.lookup_sandbox_pod(pod_name).unwrap();
            sub.step_cached_wait_pod(ctx, cp, (&mut snap, &mut skip), obs)
                .await?
        }};
    }
    assert!(matches!(step_w!(), Some(Err(false))) && snap.is_some());
    assert!(is_skipped_cached_pod(
        skip.as_ref(),
        &SandboxPodView::from(rv56),
        step_t0
    ));
    assert!(!is_skipped_cached_pod(
        skip.as_ref(),
        &SandboxPodView::from(pend58),
        step_t0
    ));
    let c = crate::store::PodTrackingCleanupCause::ExplicitTeardown;
    store.forget_pod_tracking_if_generation(sbx, 1, c).await?;
    feed_pod(running_pod("new-uid-4", "10.0.8.12", Some("60")));
    assert!(step_w!().is_none());
    Ok(())
}

const KUEUE_GATED_RV: &str = "101";

fn gated_pending_pod(
    pod_name: &str,
    pod_uid: &str,
    sandbox_id: SandboxId,
    gate_name: &str,
    resource_version: Option<&str>,
    requests_gpu: bool,
) -> Pod {
    let mut pod = sandbox_pod(pod_name, pod_uid, sandbox_id, 1, "Pending", None);
    pod.metadata.resource_version = resource_version.map(str::to_owned);
    let spec = pod.spec.get_or_insert_with(Default::default);
    spec.node_name = None;
    spec.scheduling_gates = Some(vec![PodSchedulingGate {
        name: gate_name.to_string(),
    }]);
    if requests_gpu {
        let mut resources = BTreeMap::new();
        resources.insert(
            pplx_space_sandbox_pod::NVIDIA_GPU_RESOURCE.to_string(),
            Quantity("1".to_string()),
        );
        spec.containers = vec![Container {
            name: "sandbox".to_string(),
            resources: Some(ResourceRequirements {
                requests: Some(resources.clone()),
                limits: Some(resources),
                ..Default::default()
            }),
            ..Default::default()
        }];
    }
    pod.status.get_or_insert_with(Default::default).conditions = Some(vec![PodCondition {
        type_: "PodScheduled".to_string(),
        status: "False".to_string(),
        reason: Some("SchedulingGated".to_string()),
        message: Some("Scheduling is blocked due to non-empty scheduling gates".to_string()),
        ..Default::default()
    }]);
    pod
}

fn kueue_gated_pending_pod(pod_name: &str, pod_uid: &str, sandbox_id: SandboxId) -> Pod {
    gated_pending_pod(
        pod_name,
        pod_uid,
        sandbox_id,
        "kueue.x-k8s.io/admission",
        Some(KUEUE_GATED_RV),
        true,
    )
}

#[tokio::test(flavor = "current_thread")]
async fn reflector_kueue_admission_timeout_reports_timed_out_without_deleting_pod()
-> Result<(), BoxError> {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let (pod_name, pod_uid) = ("space-sbx-kueue-timeout-g1", "kueue-timeout-uid");
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "creating").await?;
    insert_running_k8s_execution(&db.pool, sandbox_id, 1, pod_name, pod_uid, None, true).await?;

    let gated_pod = kueue_gated_pending_pod(pod_name, pod_uid, sandbox_id);
    let (client, log) =
        scripted_kube_client(|_| kube_status(StatusCode::BAD_REQUEST, "BadRequest"));
    let (mut substrate, writer, events_tx) =
        build_reflector_substrate(db.pool.clone(), client, None);
    substrate.k8s.kueue_admission_timeout = Some(Duration::from_millis(80));

    let driver_tx = events_tx.clone();
    let driver = tokio::spawn(async move {
        tokio::task::yield_now().await;
        apply_pod(&writer, &driver_tx, pod_name, gated_pod);
    });

    let target = PodProxyWaitTarget {
        generation: 1,
        pod_name,
        pod_uid: Some(pod_uid),
    };
    let outcome = wait_ip_with_kueue_action(
        &substrate,
        sandbox_id,
        &target,
        Duration::from_secs(2),
        KueueAdmissionTimeoutAction::DetectOwnedPod,
    )
    .await?;
    driver.await?;
    match outcome {
        PodIpWaitOutcome::KueueAdmissionTimedOut(timeout) => {
            assert_eq!(timeout.pod_uid, PodUid::parse(pod_uid)?);
            assert_eq!(timeout.resource_version.as_str(), KUEUE_GATED_RV);
            assert_eq!(timeout.timeout, Duration::from_millis(80));
        }
        other => panic!("expected KueueAdmissionTimedOut, got {other:?}"),
    }
    assert!(
        requests_matching(&log, &Method::DELETE).is_empty(),
        "wait_ready must not delete the pod before create_execution retires execution tracking"
    );
    assert_no_kube_gets_or_watches(&log);
    Ok(())
}

#[derive(Clone, Copy)]
enum KueueTimeoutDeleteReply {
    Deleted,
    NotFound,
}

async fn setup_claimed_k8s_create_execution(
    pool: &PgPool,
    sandbox_id: SandboxId,
    pod_name: &str,
    pod_uid: &str,
) -> Result<(SandboxActivationAttemptId, time::OffsetDateTime), BoxError> {
    insert_unplaced_k8s_sandbox(pool, sandbox_id, "creating").await?;
    insert_running_k8s_execution(pool, sandbox_id, 1, pod_name, pod_uid, None, true).await?;
    let attempt_id = SandboxActivationAttemptId::new();
    let updated_at: time::OffsetDateTime = sqlx::query_scalar(
        "UPDATE sandbox_k8s_executions \
         SET activation_attempt_id = $1, \
             activation_attempt_expires_at = NOW() + INTERVAL '5 minutes' \
         WHERE sandbox_id = $2 AND generation = 1 \
         RETURNING updated_at",
    )
    .bind(attempt_id.as_uuid())
    .bind(sandbox_id.as_uuid())
    .fetch_one(pool)
    .await?;
    Ok((attempt_id, updated_at))
}

#[rstest::rstest]
#[case::deleted(KueueTimeoutDeleteReply::Deleted)]
#[case::not_found(KueueTimeoutDeleteReply::NotFound)]
#[tokio::test(flavor = "current_thread")]
async fn cleanup_kueue_admission_timed_out_create_deletes_then_retires_and_returns_gpu_capacity_unavailable(
    #[case] reply: KueueTimeoutDeleteReply,
) -> Result<(), BoxError> {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let (pod_name, pod_uid) = ("space-sbx-kueue-cleanup-g1", "kueue-cleanup-uid");
    let (attempt_id, updated_at) =
        setup_claimed_k8s_create_execution(&db.pool, sandbox_id, pod_name, pod_uid).await?;

    let gated_pod = kueue_gated_pending_pod(pod_name, pod_uid, sandbox_id);
    let expected_path = pod_path(pod_name);
    let retired_during_delete = Arc::new(Mutex::new(None));
    let retired_during_delete_for_handler = Arc::clone(&retired_during_delete);
    let store_for_handler = crate::store::K8sStore::new(
        db.pool.clone(),
        "space".to_string(),
        pplx_space_substrate::ActivationClientAttribution::default(),
    );
    let (client, log) = scripted_kube_client_async(move |req| {
        let gated_pod = gated_pod.clone();
        let expected_path = expected_path.clone();
        let retired_during_delete = Arc::clone(&retired_during_delete_for_handler);
        let store = store_for_handler.clone();
        async move {
            if req.method == Method::DELETE && req.path == expected_path {
                let retired_now = store
                    .execution_generation_retired(sandbox_id, 1, pod_name)
                    .await
                    .expect("check execution_generation_retired during DELETE");
                *retired_during_delete.lock().unwrap() = Some(retired_now);
                return match reply {
                    KueueTimeoutDeleteReply::Deleted => pod_reply(&gated_pod),
                    KueueTimeoutDeleteReply::NotFound => {
                        kube_status(StatusCode::NOT_FOUND, "NotFound")
                    }
                };
            }
            if req.method == Method::GET && req.path == expected_path {
                return kube_status(StatusCode::NOT_FOUND, "NotFound");
            }
            kube_status(StatusCode::BAD_REQUEST, "BadRequest")
        }
    });
    let (substrate, _writer, _events_tx) = build_reflector_substrate(db.pool.clone(), client, None);
    let timeout = KueueAdmissionTimeout {
        pod_uid: PodUid::parse(pod_uid)?,
        resource_version: PodResourceVersion::parse(KUEUE_GATED_RV)?,
        timeout: Duration::from_millis(80),
    };

    let resolution = substrate
        .cleanup_kueue_admission_timed_out_create(
            KueueTimeoutCleanupTarget {
                sandbox_id,
                pod_name,
                generation: 1,
                activation_attempt_id: attempt_id,
                execution_updated_at: updated_at,
            },
            &timeout,
            tokio::time::Instant::now() + Duration::from_secs(10),
        )
        .await;
    assert!(
        matches!(
            resolution,
            KueueTimeoutResolution::Finished(SubstrateError::GpuCapacityUnavailable { .. })
        ),
        "expected Finished(GpuCapacityUnavailable), got {resolution:?}"
    );
    assert_eq!(
        *retired_during_delete.lock().unwrap(),
        Some(false),
        "execution must remain active while the fenced DELETE is in flight"
    );
    let retired = substrate
        .store
        .execution_generation_retired(sandbox_id, 1, pod_name)
        .await?;
    assert!(
        retired,
        "execution must be retired after fenced DELETE succeeds"
    );
    let deletes = requests_matching(&log, &Method::DELETE);
    assert_eq!(deletes.len(), 1, "timed-out pod must be deleted once");
    assert_eq!(deletes[0].path, pod_path(pod_name));
    assert_eq!(
        deletes[0]
            .body
            .as_ref()
            .and_then(|body| body.pointer("/preconditions/uid"))
            .and_then(|v| v.as_str()),
        Some(pod_uid),
    );
    assert_eq!(
        deletes[0]
            .body
            .as_ref()
            .and_then(|body| body.pointer("/preconditions/resourceVersion"))
            .and_then(|v| v.as_str()),
        Some(KUEUE_GATED_RV),
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn cleanup_kueue_admission_timed_out_create_retirement_failure_after_delete_returns_failed()
-> Result<(), BoxError> {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let (pod_name, pod_uid) = ("space-sbx-kueue-retire-fail-g1", "kueue-retire-fail-uid");
    let (_attempt_id, updated_at) =
        setup_claimed_k8s_create_execution(&db.pool, sandbox_id, pod_name, pod_uid).await?;

    let gated_pod = kueue_gated_pending_pod(pod_name, pod_uid, sandbox_id);
    let expected_path = pod_path(pod_name);
    let (client, log) = scripted_kube_client(move |req| {
        if req.method == Method::DELETE && req.path == expected_path {
            return pod_reply(&gated_pod);
        }
        kube_status(StatusCode::BAD_REQUEST, "BadRequest")
    });
    let (substrate, _writer, _events_tx) = build_reflector_substrate(db.pool.clone(), client, None);
    let timeout = KueueAdmissionTimeout {
        pod_uid: PodUid::parse(pod_uid)?,
        resource_version: PodResourceVersion::parse(KUEUE_GATED_RV)?,
        timeout: Duration::from_millis(80),
    };

    // Case 1: unretired unmatched attempt (different activation_attempt_id) -> must return Failed, not GpuCapacityUnavailable.
    let wrong_attempt = SandboxActivationAttemptId::new();
    let res_unmatched = substrate
        .cleanup_kueue_admission_timed_out_create(
            KueueTimeoutCleanupTarget {
                sandbox_id,
                pod_name,
                generation: 1,
                activation_attempt_id: wrong_attempt,
                execution_updated_at: updated_at,
            },
            &timeout,
            tokio::time::Instant::now() + Duration::from_secs(10),
        )
        .await;
    assert!(
        matches!(
            res_unmatched,
            KueueTimeoutResolution::Finished(SubstrateError::Failed { .. })
        ),
        "unconfirmed retirement must return Finished(Failed), got {res_unmatched:?}"
    );
    let deletes_case1 = requests_matching(&log, &Method::DELETE);
    assert!(
        deletes_case1.is_empty(),
        "unauthorized attempt must fail closed before issuing DELETE, got {} DELETEs",
        deletes_case1.len()
    );
    assert!(
        !substrate
            .store
            .execution_generation_retired(sandbox_id, 1, pod_name)
            .await?,
        "unmatched attempt must leave execution active"
    );

    // Case 2: authorized attempt succeeds DELETE and confirms pod absence, then
    // the store fails during retirement -> must issue exactly one fenced DELETE
    // and return Finished(Failed), never GpuCapacityUnavailable.
    let sandbox_id_retire = SandboxId::new();
    let (pod_name_retire, pod_uid_retire) = (
        "space-sbx-kueue-retire-after-del-g1",
        "kueue-retire-after-del-uid",
    );
    let (attempt_id_retire, updated_at_retire) = setup_claimed_k8s_create_execution(
        &db.pool,
        sandbox_id_retire,
        pod_name_retire,
        pod_uid_retire,
    )
    .await?;
    let gated_pod_retire =
        kueue_gated_pending_pod(pod_name_retire, pod_uid_retire, sandbox_id_retire);
    let gated_pod_retire_delete = gated_pod_retire.clone();
    let gated_pod_retire_reply = gated_pod_retire.clone();
    let expected_path_retire = pod_path(pod_name_retire);
    let (delete_seen_tx, delete_seen_rx) = tokio::sync::oneshot::channel::<()>();
    let delete_seen_tx = Arc::new(Mutex::new(Some(delete_seen_tx)));
    let pool_closed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let pool_closed_h = Arc::clone(&pool_closed);
    let (client_retire, log_retire) = scripted_kube_client(move |req| {
        if req.method == Method::DELETE && req.path == expected_path_retire {
            if let Some(tx) = delete_seen_tx.lock().unwrap().take() {
                let _ = tx.send(());
            }
            return pod_reply(&gated_pod_retire_reply);
        }
        if req.method == Method::GET && req.path == expected_path_retire {
            if pool_closed_h.load(Ordering::SeqCst) {
                return kube_status(StatusCode::NOT_FOUND, "NotFound");
            }
            return pod_reply(&gated_pod_retire_reply);
        }
        kube_status(StatusCode::BAD_REQUEST, "BadRequest")
    });
    let (substrate_retire, writer_retire, events_tx_retire) =
        build_reflector_substrate(db.pool.clone(), client_retire, None);
    writer_retire
        .lock()
        .unwrap()
        .apply_watcher_event(&Event::Apply(gated_pod_retire.into()));
    let timeout_retire = KueueAdmissionTimeout {
        pod_uid: PodUid::parse(pod_uid_retire)?,
        resource_version: PodResourceVersion::parse(KUEUE_GATED_RV)?,
        timeout: Duration::from_millis(80),
    };

    let (res_retire_err, ()) = tokio::join!(
        substrate_retire.cleanup_kueue_admission_timed_out_create(
            KueueTimeoutCleanupTarget {
                sandbox_id: sandbox_id_retire,
                pod_name: pod_name_retire,
                generation: 1,
                activation_attempt_id: attempt_id_retire,
                execution_updated_at: updated_at_retire,
            },
            &timeout_retire,
            tokio::time::Instant::now() + Duration::from_secs(10),
        ),
        async {
            let _ = delete_seen_rx.await;
            db.pool.close().await;
            pool_closed.store(true, Ordering::SeqCst);
            writer_retire
                .lock()
                .unwrap()
                .apply_watcher_event(&Event::Delete(gated_pod_retire_delete.into()));
            let _ = events_tx_retire.send(PodEventSignal::Pod(pod_name_retire.to_owned()));
        }
    );
    let deletes_case2_retire = requests_matching(&log_retire, &Method::DELETE);
    assert_eq!(
        deletes_case2_retire.len(),
        1,
        "post-DELETE retirement failure must have issued exactly one fenced DELETE, got {}",
        deletes_case2_retire.len()
    );
    assert!(
        matches!(
            res_retire_err,
            KueueTimeoutResolution::Finished(SubstrateError::Failed { .. })
        ),
        "store failure during retirement after accepted DELETE must return Finished(Failed), got {res_retire_err:?}"
    );

    // Case 3: closed pool during pre-DELETE authorization check -> must not issue DELETE and return TransientAuthCheckFailure.
    let sandbox_id_2 = SandboxId::new();
    let (pod_name_2, pod_uid_2) = ("space-sbx-kueue-retire-err-g1", "kueue-retire-err-uid");
    let attempt_id_2 = SandboxActivationAttemptId::new();
    let updated_at_2 = updated_at;
    let gated_pod_2 = kueue_gated_pending_pod(pod_name_2, pod_uid_2, sandbox_id_2);
    let expected_path_2 = pod_path(pod_name_2);
    let (client_2, log_2) = scripted_kube_client(move |req| {
        if req.method == Method::DELETE && req.path == expected_path_2 {
            return pod_reply(&gated_pod_2);
        }
        kube_status(StatusCode::BAD_REQUEST, "BadRequest")
    });
    let (substrate_2, _writer_2, _events_tx_2) =
        build_reflector_substrate(db.pool.clone(), client_2, None);
    let timeout_2 = KueueAdmissionTimeout {
        pod_uid: PodUid::parse(pod_uid_2)?,
        resource_version: PodResourceVersion::parse(KUEUE_GATED_RV)?,
        timeout: Duration::from_millis(80),
    };

    let res_store = substrate_2
        .cleanup_kueue_admission_timed_out_create(
            KueueTimeoutCleanupTarget {
                sandbox_id: sandbox_id_2,
                pod_name: pod_name_2,
                generation: 1,
                activation_attempt_id: attempt_id_2,
                execution_updated_at: updated_at_2,
            },
            &timeout_2,
            tokio::time::Instant::now() + Duration::from_secs(10),
        )
        .await;
    let deletes_case3 = requests_matching(&log_2, &Method::DELETE);
    assert!(
        deletes_case3.is_empty(),
        "closed-pool pre-DELETE authorization failure must not issue DELETE, got {} DELETEs",
        deletes_case3.len()
    );
    assert!(
        matches!(res_store, KueueTimeoutResolution::TransientAuthCheckFailure),
        "store failure during pre-DELETE authorization check must return TransientAuthCheckFailure, got {res_store:?}"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn cleanup_kueue_admission_timed_out_create_precondition_failed_resumes_readiness_with_active_execution()
-> Result<(), BoxError> {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let (pod_name, pod_uid) = ("space-sbx-kueue-admit-race-g1", "kueue-admit-race-uid");
    let (attempt_id, updated_at) =
        setup_claimed_k8s_create_execution(&db.pool, sandbox_id, pod_name, pod_uid).await?;

    let stale_gated = kueue_gated_pending_pod(pod_name, pod_uid, sandbox_id);
    let stale_gated_for_get = stale_gated.clone();
    let first_get_observed = Arc::new(tokio::sync::Notify::new());
    let first_get_observed_for_handler = Arc::clone(&first_get_observed);
    let expected_path = pod_path(pod_name);
    let (client, log) = scripted_kube_client(move |req| {
        if req.method == Method::DELETE && req.path == expected_path {
            return kube_status(StatusCode::CONFLICT, "Conflict");
        }
        if req.method == Method::GET && req.path == expected_path {
            first_get_observed_for_handler.notify_one();
            return pod_reply(&stale_gated_for_get);
        }
        kube_status(StatusCode::BAD_REQUEST, "BadRequest")
    });
    let (mut substrate, writer, events_tx) =
        build_reflector_substrate(db.pool.clone(), client, None);
    substrate.k8s.kueue_admission_timeout = Some(Duration::from_millis(50));

    let timeout = KueueAdmissionTimeout {
        pod_uid: PodUid::parse(pod_uid)?,
        resource_version: PodResourceVersion::parse(KUEUE_GATED_RV)?,
        timeout: Duration::from_millis(50),
    };
    let resolution = substrate
        .cleanup_kueue_admission_timed_out_create(
            KueueTimeoutCleanupTarget {
                sandbox_id,
                pod_name,
                generation: 1,
                activation_attempt_id: attempt_id,
                execution_updated_at: updated_at,
            },
            &timeout,
            tokio::time::Instant::now() + Duration::from_secs(10),
        )
        .await;
    assert!(
        matches!(resolution, KueueTimeoutResolution::PreconditionConflict),
        "409 PreconditionFailed must return PreconditionConflict, got {resolution:?}"
    );
    assert!(
        !substrate
            .store
            .execution_generation_retired(sandbox_id, 1, pod_name)
            .await?,
        "execution must remain active after 409 PreconditionFailed so admitted pod is never orphaned"
    );
    let deletes = requests_matching(&log, &Method::DELETE);
    assert_eq!(deletes.len(), 1);
    assert_eq!(
        deletes[0]
            .body
            .as_ref()
            .and_then(|body| body.pointer("/preconditions/resourceVersion"))
            .and_then(|v| v.as_str()),
        Some(KUEUE_GATED_RV),
    );

    // Resuming readiness with `refused_kueue_rvs` must not suppress live
    // fallback GETs while the reflector is healthy, must not re-trigger
    // KueueAdmissionTimedOut on any refused RV even after the Kueue timeout
    // elapses, and must resolve the pod IP once the admitted pod arrives.
    apply_pod(&writer, &events_tx, pod_name, stale_gated);
    let (done_tx, done_rx) = tokio::sync::oneshot::channel::<()>();
    let driver = tokio::spawn(async move {
        tokio::select! {
            _ = first_get_observed.notified() => {}
            _ = done_rx => return,
        }
        tokio::time::sleep(Duration::from_millis(80)).await;
        let mut admitted = sandbox_pod(
            pod_name,
            pod_uid,
            sandbox_id,
            1,
            "Running",
            Some("10.0.0.77"),
        );
        admitted.metadata.resource_version = Some("43".to_string());
        admitted.spec.get_or_insert_with(Default::default).node_name =
            Some(WORKER_NODE.to_string());
        apply_pod(&writer, &events_tx, pod_name, admitted);
    });
    let target = PodProxyWaitTarget {
        generation: 1,
        pod_name,
        pod_uid: Some(pod_uid),
    };
    let refused_rvs = std::collections::HashSet::from([
        "41".to_string(),
        timeout.resource_version.as_str().to_owned(),
    ]);
    let outcome = substrate
        .wait_for_pod_ip_assignment(
            SandboxApiMetricIdentity::native("create"),
            sandbox_id,
            &target,
            Instant::now() + Duration::from_secs(2),
            None,
            PreIpWaitOptions {
                handoff: None,
                kueue_timeout_action: KueueAdmissionTimeoutAction::DetectOwnedPod,
                refused_kueue_rvs: Some(&refused_rvs),
                kueue_gate_timer: None,
            },
        )
        .await?;
    let _ = done_tx.send(());
    driver.await?;
    assert!(
        !requests_matching(&log, &Method::GET).is_empty(),
        "refused cached RV must allow live fallback GETs while reflector is healthy"
    );
    match outcome {
        PodIpWaitOutcome::Assigned(ip, _) => assert_eq!(ip.to_string(), "10.0.0.77"),
        other => panic!("expected Assigned after resuming readiness, got {other:?}"),
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn cleanup_kueue_admission_timed_out_create_delete_error_preserves_active_execution()
-> Result<(), BoxError> {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let (pod_name, pod_uid) = ("space-sbx-kueue-del-err-g1", "kueue-del-err-uid");
    let (attempt_id, updated_at) =
        setup_claimed_k8s_create_execution(&db.pool, sandbox_id, pod_name, pod_uid).await?;

    let expected_path = pod_path(pod_name);
    let (client, log) = scripted_kube_client(move |req| {
        if req.method == Method::DELETE && req.path == expected_path {
            return kube_status(StatusCode::INTERNAL_SERVER_ERROR, "InternalError");
        }
        kube_status(StatusCode::BAD_REQUEST, "BadRequest")
    });
    let (substrate, _writer, _events_tx) = build_reflector_substrate(db.pool.clone(), client, None);
    let timeout = KueueAdmissionTimeout {
        pod_uid: PodUid::parse(pod_uid)?,
        resource_version: PodResourceVersion::parse(KUEUE_GATED_RV)?,
        timeout: Duration::from_millis(80),
    };

    let resolution = substrate
        .cleanup_kueue_admission_timed_out_create(
            KueueTimeoutCleanupTarget {
                sandbox_id,
                pod_name,
                generation: 1,
                activation_attempt_id: attempt_id,
                execution_updated_at: updated_at,
            },
            &timeout,
            tokio::time::Instant::now() + Duration::from_secs(10),
        )
        .await;
    assert!(
        matches!(resolution, KueueTimeoutResolution::TransientDeleteFailure),
        "transient delete error must return TransientDeleteFailure, got {resolution:?}"
    );
    assert!(
        !substrate
            .store
            .execution_generation_retired(sandbox_id, 1, pod_name)
            .await?,
        "execution must remain active after delete error so create stays alive and ownership is preserved"
    );
    let deletes = requests_matching(&log, &Method::DELETE);
    assert_eq!(deletes.len(), 1);
    assert_eq!(
        deletes[0]
            .body
            .as_ref()
            .and_then(|body| body.pointer("/preconditions/uid"))
            .and_then(|v| v.as_str()),
        Some(pod_uid),
    );
    assert_eq!(
        deletes[0]
            .body
            .as_ref()
            .and_then(|body| body.pointer("/preconditions/resourceVersion"))
            .and_then(|v| v.as_str()),
        Some(KUEUE_GATED_RV),
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn reflector_kueue_admission_timeout_ignores_cpu_only_pod() -> Result<(), BoxError> {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let (pod_name, pod_uid) = ("space-sbx-kueue-cpu-only-g1", "kueue-cpu-only-uid");
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "creating").await?;
    insert_running_k8s_execution(&db.pool, sandbox_id, 1, pod_name, pod_uid, None, true).await?;

    let (client, log) =
        scripted_kube_client(|_| kube_status(StatusCode::BAD_REQUEST, "BadRequest"));
    let (mut substrate, writer, events_tx) =
        build_reflector_substrate(db.pool.clone(), client, None);
    substrate.k8s.kueue_admission_timeout = Some(Duration::from_millis(50));

    let cpu_gated_pod = gated_pending_pod(
        pod_name,
        pod_uid,
        sandbox_id,
        "kueue.x-k8s.io/admission",
        Some(KUEUE_GATED_RV),
        false,
    );
    let driver_tx = events_tx.clone();
    let driver = tokio::spawn(async move {
        tokio::task::yield_now().await;
        apply_pod(&writer, &driver_tx, pod_name, cpu_gated_pod);
    });

    let target = PodProxyWaitTarget {
        generation: 1,
        pod_name,
        pod_uid: Some(pod_uid),
    };
    let outcome = wait_ip_with_kueue_action(
        &substrate,
        sandbox_id,
        &target,
        Duration::from_millis(160),
        KueueAdmissionTimeoutAction::DetectOwnedPod,
    )
    .await?;
    driver.await?;
    assert!(
        matches!(outcome, PodIpWaitOutcome::TimedOut),
        "CPU-only Kueue-gated pod must not trigger KueueAdmissionTimedOut, got {outcome:?}"
    );
    assert!(requests_matching(&log, &Method::DELETE).is_empty());
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn reflector_kueue_admission_timeout_triggers_from_fallback_get_when_cache_empty()
-> Result<(), BoxError> {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let (pod_name, pod_uid) = ("space-sbx-kueue-fallback-g1", "kueue-fallback-uid");
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "creating").await?;
    insert_running_k8s_execution(&db.pool, sandbox_id, 1, pod_name, pod_uid, None, true).await?;

    let gated_pod = kueue_gated_pending_pod(pod_name, pod_uid, sandbox_id);
    let expected_path = pod_path(pod_name);
    let (client, log) = scripted_kube_client(move |req| {
        if req.method == Method::GET && req.path == expected_path {
            return pod_reply(&gated_pod);
        }
        kube_status(StatusCode::BAD_REQUEST, "BadRequest")
    });
    // Reflector cache stays completely empty and watch is unhealthy so only
    // fallback GETs observe the pod.
    let (mut substrate, writer, _events_tx) =
        build_reflector_substrate(db.pool.clone(), client, None);
    writer.lock().unwrap().mark_watch_error();
    substrate.budgets.readiness_quiet_reflector = Duration::from_millis(10);
    substrate.k8s.kueue_admission_timeout = Some(Duration::from_millis(80));

    let target = PodProxyWaitTarget {
        generation: 1,
        pod_name,
        pod_uid: Some(pod_uid),
    };
    let outcome = wait_ip_with_kueue_action(
        &substrate,
        sandbox_id,
        &target,
        Duration::from_secs(3),
        KueueAdmissionTimeoutAction::DetectOwnedPod,
    )
    .await?;
    match outcome {
        PodIpWaitOutcome::KueueAdmissionTimedOut(timeout) => {
            assert_eq!(timeout.pod_uid, PodUid::parse(pod_uid)?);
            assert_eq!(timeout.resource_version.as_str(), KUEUE_GATED_RV);
            assert_eq!(timeout.timeout, Duration::from_millis(80));
        }
        other => panic!("expected KueueAdmissionTimedOut from fallback GETs, got {other:?}"),
    }
    assert!(
        !requests_matching(&log, &Method::GET).is_empty(),
        "expected fallback GETs to observe the Kueue-gated GPU pod"
    );
    assert!(requests_matching(&log, &Method::DELETE).is_empty());
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn reflector_kueue_admission_timeout_keeps_timing_after_reflector_loses_pod()
-> Result<(), BoxError> {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let (pod_name, pod_uid) = ("space-sbx-kueue-drop-g1", "kueue-drop-uid");
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "creating").await?;
    insert_running_k8s_execution(&db.pool, sandbox_id, 1, pod_name, pod_uid, None, true).await?;

    let kueue_timeout = Duration::from_secs(10);
    let gated_pod = kueue_gated_pending_pod(pod_name, pod_uid, sandbox_id);
    let gated_pod_for_get = gated_pod.clone();
    let first_get_at: Arc<Mutex<Option<Instant>>> = Arc::new(Mutex::new(None));
    let first_get_at_for_handler = Arc::clone(&first_get_at);
    let first_get_observed = Arc::new(tokio::sync::Notify::new());
    let first_get_observed_for_handler = Arc::clone(&first_get_observed);
    let expected_path = pod_path(pod_name);
    let (client, log) = scripted_kube_client(move |req| {
        if req.method == Method::GET && req.path == expected_path {
            let mut guard = first_get_at_for_handler.lock().unwrap();
            guard.get_or_insert_with(Instant::now);
            first_get_observed_for_handler.notify_one();
            return pod_reply(&gated_pod_for_get);
        }
        kube_status(StatusCode::BAD_REQUEST, "BadRequest")
    });
    let (mut substrate, writer, _old_events_tx) =
        build_reflector_substrate(db.pool.clone(), client, None);
    let (pod_events, events_tx, subscribed) = PodEvents::for_test_with_sender();
    substrate.pod_events = pod_events;
    substrate.budgets.readiness_quiet_reflector = Duration::from_millis(10);
    substrate.k8s.kueue_admission_timeout = Some(kueue_timeout);

    // Seed the pod in the reflector store so `seen_in_store` becomes `true`
    // immediately on wait entry, then advance controlled time, drop the pod on
    // a watch fault, wait for fallback GET confirmation, and advance to the
    // original deadline to prove the timer was not restarted.
    apply_pod(&writer, &events_tx, pod_name, gated_pod);

    let target = PodProxyWaitTarget {
        generation: 1,
        pod_name,
        pod_uid: Some(pod_uid),
    };
    let wait_started_at = Instant::now();
    let wait_fut = wait_ip_with_kueue_action(
        &substrate,
        sandbox_id,
        &target,
        Duration::from_secs(30),
        KueueAdmissionTimeoutAction::DetectOwnedPod,
    );
    tokio::pin!(wait_fut);

    // Wait until `wait_for_pod_ip_via_reflector` subscribes (after the initial
    // DB snapshot query), then yield briefly so it observes the cached gated
    // pod, sets `seen_in_store = true` and `gated_since`, and parks.
    let sub_notified = subscribed.notified();
    tokio::pin!(sub_notified);
    sub_notified.as_mut().enable();
    tokio::select! {
        res = &mut wait_fut => panic!("wait finished unexpectedly before reflector subscription: {res:?}"),
        () = &mut sub_notified => {}
    }
    for _ in 0..4 {
        tokio::select! {
            biased;
            res = &mut wait_fut => panic!("wait finished unexpectedly before watch fault: {res:?}"),
            () = tokio::task::yield_now() => {}
        }
    }

    // Advance 4s under controlled time, then drop the pod on a watch fault.
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(4)).await;
    tokio::time::resume();
    {
        let mut guard = writer.lock().unwrap();
        guard.apply_watcher_event(&Event::Init);
        guard.apply_watcher_event(&Event::InitDone);
        guard.mark_watch_error();
    }
    let _ = events_tx.send(PodEventSignal::CacheDegraded);

    // Drive the wait until the fallback GET confirms the gated pod (at t >= 4s).
    let notified = first_get_observed.notified();
    tokio::pin!(notified);
    notified.as_mut().enable();
    tokio::select! {
        res = &mut wait_fut => panic!("wait finished unexpectedly before fallback GET: {res:?}"),
        () = &mut notified => {}
    }
    // Let the wait process the PendingAlive fallback reply and park on kueue_due.
    for _ in 0..8 {
        tokio::select! {
            biased;
            res = &mut wait_fut => panic!("wait finished unexpectedly before original deadline: {res:?}"),
            () = tokio::task::yield_now() => {}
        }
    }

    // Advance 6s + 50ms margin to t=10.05s (past the original 10s deadline,
    // ~4s before a restarted 10s timer from the fallback GET could expire).
    tokio::time::pause();
    tokio::time::advance(Duration::from_millis(6_050)).await;
    tokio::time::resume();

    let outcome = tokio::time::timeout(Duration::from_secs(1), &mut wait_fut)
        .await
        .map_err(
            |_| "timeout did not fire at original 10s deadline (timer was likely restarted)",
        )??;
    let finished_at = Instant::now();
    match outcome {
        PodIpWaitOutcome::KueueAdmissionTimedOut(timeout) => {
            assert_eq!(timeout.pod_uid, PodUid::parse(pod_uid)?);
            assert_eq!(timeout.resource_version.as_str(), KUEUE_GATED_RV);
            assert_eq!(timeout.timeout, kueue_timeout);
        }
        other => {
            panic!("expected KueueAdmissionTimedOut after reflector dropped pod, got {other:?}")
        }
    }
    assert!(
        !requests_matching(&log, &Method::GET).is_empty(),
        "expected fallback GETs to verify the gated pod after watch fault"
    );
    let first_get_at = first_get_at
        .lock()
        .unwrap()
        .expect("fallback GET timestamp must be recorded");
    assert!(
        first_get_at.duration_since(wait_started_at) >= Duration::from_secs(4),
        "fallback GET must happen after the initial cached observation window"
    );
    assert!(
        finished_at.duration_since(first_get_at) < kueue_timeout,
        "timeout must fire at the original deadline rather than restarting a full {kueue_timeout:?} interval after fallback GET (delta={:?})",
        finished_at.duration_since(first_get_at),
    );
    assert!(
        finished_at.duration_since(wait_started_at) < Duration::from_secs(12),
        "timeout must fire near the original {kueue_timeout:?} deadline (elapsed={:?})",
        finished_at.duration_since(wait_started_at),
    );
    assert!(requests_matching(&log, &Method::DELETE).is_empty());
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn reflector_kueue_admission_timeout_skips_without_resource_version() -> Result<(), BoxError>
{
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let (pod_name, pod_uid) = ("space-sbx-kueue-no-rv-g1", "kueue-no-rv-uid");
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "creating").await?;
    insert_running_k8s_execution(&db.pool, sandbox_id, 1, pod_name, pod_uid, None, true).await?;

    let (client, log) =
        scripted_kube_client(|_| kube_status(StatusCode::BAD_REQUEST, "BadRequest"));
    let (mut substrate, writer, events_tx) =
        build_reflector_substrate(db.pool.clone(), client, None);
    substrate.k8s.kueue_admission_timeout = Some(Duration::from_millis(50));

    let gated_pod = gated_pending_pod(
        pod_name,
        pod_uid,
        sandbox_id,
        "kueue.x-k8s.io/admission",
        None,
        true,
    );
    let driver_tx = events_tx.clone();
    let driver = tokio::spawn(async move {
        tokio::task::yield_now().await;
        apply_pod(&writer, &driver_tx, pod_name, gated_pod);
    });

    let target = PodProxyWaitTarget {
        generation: 1,
        pod_name,
        pod_uid: Some(pod_uid),
    };
    let outcome = wait_ip_with_kueue_action(
        &substrate,
        sandbox_id,
        &target,
        Duration::from_millis(160),
        KueueAdmissionTimeoutAction::DetectOwnedPod,
    )
    .await?;
    driver.await?;
    assert!(
        matches!(outcome, PodIpWaitOutcome::TimedOut),
        "missing resourceVersion must not report KueueAdmissionTimedOut"
    );
    assert!(requests_matching(&log, &Method::DELETE).is_empty());
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn reflector_kueue_admission_timeout_ignores_non_kueue_scheduling_gate()
-> Result<(), BoxError> {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let (pod_name, pod_uid) = ("space-sbx-other-gate-g1", "other-gate-uid");
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "creating").await?;
    insert_running_k8s_execution(&db.pool, sandbox_id, 1, pod_name, pod_uid, None, true).await?;

    let (client, log) =
        scripted_kube_client(|_| kube_status(StatusCode::BAD_REQUEST, "BadRequest"));
    let (mut substrate, writer, events_tx) =
        build_reflector_substrate(db.pool.clone(), client, None);
    substrate.k8s.kueue_admission_timeout = Some(Duration::from_millis(50));

    let gated_pod = gated_pending_pod(
        pod_name,
        pod_uid,
        sandbox_id,
        "example.com/custom-gate",
        Some(KUEUE_GATED_RV),
        true,
    );
    let driver_tx = events_tx.clone();
    let driver = tokio::spawn(async move {
        tokio::task::yield_now().await;
        apply_pod(&writer, &driver_tx, pod_name, gated_pod);
    });

    let target = PodProxyWaitTarget {
        generation: 1,
        pod_name,
        pod_uid: Some(pod_uid),
    };
    let outcome = wait_ip_with_kueue_action(
        &substrate,
        sandbox_id,
        &target,
        Duration::from_millis(160),
        KueueAdmissionTimeoutAction::DetectOwnedPod,
    )
    .await?;
    driver.await?;
    assert!(
        matches!(outcome, PodIpWaitOutcome::TimedOut),
        "non-Kueue scheduling gate must not trigger KueueAdmissionTimedOut"
    );
    assert!(requests_matching(&log, &Method::DELETE).is_empty());
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn reflector_kueue_gated_pod_admitted_before_timeout_succeeds_without_delete()
-> Result<(), BoxError> {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let (pod_name, pod_uid) = ("space-sbx-kueue-admitted-g1", "kueue-admitted-uid");
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "creating").await?;
    insert_running_k8s_execution(&db.pool, sandbox_id, 1, pod_name, pod_uid, None, true).await?;

    let (client, log) =
        scripted_kube_client(|_| kube_status(StatusCode::BAD_REQUEST, "BadRequest"));
    let (mut substrate, writer, events_tx) =
        build_reflector_substrate(db.pool.clone(), client, None);
    substrate.k8s.kueue_admission_timeout = Some(Duration::from_secs(2));

    let gated_pod = kueue_gated_pending_pod(pod_name, pod_uid, sandbox_id);
    let driver = tokio::spawn(async move {
        tokio::task::yield_now().await;
        apply_pod(&writer, &events_tx, pod_name, gated_pod);
        tokio::time::sleep(Duration::from_millis(30)).await;
        let mut admitted = sandbox_pod(
            pod_name,
            pod_uid,
            sandbox_id,
            1,
            "Running",
            Some("10.0.0.42"),
        );
        admitted.spec.get_or_insert_with(Default::default).node_name =
            Some(WORKER_NODE.to_string());
        apply_pod(&writer, &events_tx, pod_name, admitted);
    });

    let target = PodProxyWaitTarget {
        generation: 1,
        pod_name,
        pod_uid: Some(pod_uid),
    };
    let (ip, _) = wait_create_ip(&substrate, sandbox_id, &target, Duration::from_secs(2))
        .await?
        .expect("admitted pod must resolve an IP");
    driver.await?;
    assert_eq!(ip.to_string(), "10.0.0.42");
    assert!(requests_matching(&log, &Method::DELETE).is_empty());
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn reflector_kueue_timeout_preserves_unschedulable_for_non_gated_pod() -> Result<(), BoxError>
{
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let (pod_name, pod_uid) = ("space-sbx-non-gated-unsched-g1", "non-gated-unsched-uid");
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "creating").await?;
    insert_running_k8s_execution(&db.pool, sandbox_id, 1, pod_name, pod_uid, None, true).await?;

    let (client, log) =
        scripted_kube_client(|_| kube_status(StatusCode::BAD_REQUEST, "BadRequest"));
    let (mut substrate, writer, events_tx) =
        build_reflector_substrate(db.pool.clone(), client, None);
    substrate.k8s.kueue_admission_timeout = Some(Duration::from_millis(80));

    let driver = tokio::spawn(async move {
        tokio::task::yield_now().await;
        let mut pod = sandbox_pod(pod_name, pod_uid, sandbox_id, 1, "Pending", None);
        pod.spec.as_mut().unwrap().node_name = None;
        pod.status.as_mut().unwrap().conditions = Some(vec![PodCondition {
            type_: "PodScheduled".to_string(),
            status: "False".to_string(),
            reason: Some("Unschedulable".to_string()),
            message: Some("0/3 nodes are available: Insufficient cpu.".to_string()),
            ..Default::default()
        }]);
        apply_pod(&writer, &events_tx, pod_name, pod);
    });

    let target = PodProxyWaitTarget {
        generation: 1,
        pod_name,
        pod_uid: Some(pod_uid),
    };
    let err = wait_create_ip(&substrate, sandbox_id, &target, Duration::from_secs(2))
        .await
        .expect_err("non-gated unschedulable pod must still fail as Unschedulable");
    driver.await?;
    assert!(matches!(err, SubstrateError::Unschedulable { .. }));
    assert!(requests_matching(&log, &Method::DELETE).is_empty());
    assert_no_kube_gets_or_watches(&log);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn reflector_kueue_timeout_none_preserves_default_behavior_for_gated_pod()
-> Result<(), BoxError> {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let (pod_name, pod_uid) = ("space-sbx-kueue-none-g1", "kueue-none-uid");
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "creating").await?;
    insert_running_k8s_execution(&db.pool, sandbox_id, 1, pod_name, pod_uid, None, true).await?;

    let (client, log) =
        scripted_kube_client(|_| kube_status(StatusCode::BAD_REQUEST, "BadRequest"));
    let (substrate, writer, events_tx) = build_reflector_substrate(db.pool.clone(), client, None);
    assert!(substrate.k8s.kueue_admission_timeout.is_none());

    let gated_pod = kueue_gated_pending_pod(pod_name, pod_uid, sandbox_id);
    let driver_tx = events_tx.clone();
    let driver = tokio::spawn(async move {
        tokio::task::yield_now().await;
        apply_pod(&writer, &driver_tx, pod_name, gated_pod);
    });

    let target = PodProxyWaitTarget {
        generation: 1,
        pod_name,
        pod_uid: Some(pod_uid),
    };
    let resolved =
        wait_create_ip(&substrate, sandbox_id, &target, Duration::from_millis(120)).await?;
    driver.await?;
    assert!(
        resolved.is_none(),
        "without kueue_admission_timeout, gated pod should keep waiting until the caller deadline"
    );
    assert!(requests_matching(&log, &Method::DELETE).is_empty());
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn reflector_kueue_timeout_observe_only_does_not_delete_gated_pod() -> Result<(), BoxError> {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let (pod_name, pod_uid) = ("space-sbx-kueue-observe-g1", "kueue-observe-uid");
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "creating").await?;
    insert_running_k8s_execution(&db.pool, sandbox_id, 1, pod_name, pod_uid, None, true).await?;

    let (client, log) =
        scripted_kube_client(|_| kube_status(StatusCode::BAD_REQUEST, "BadRequest"));
    let (mut substrate, writer, events_tx) =
        build_reflector_substrate(db.pool.clone(), client, None);
    substrate.k8s.kueue_admission_timeout = Some(Duration::from_millis(30));

    let gated_pod = kueue_gated_pending_pod(pod_name, pod_uid, sandbox_id);
    let driver_tx = events_tx.clone();
    let driver = tokio::spawn(async move {
        tokio::task::yield_now().await;
        apply_pod(&writer, &driver_tx, pod_name, gated_pod);
    });

    let target = PodProxyWaitTarget {
        generation: 1,
        pod_name,
        pod_uid: Some(pod_uid),
    };
    let resolved = wait_ip_with_kueue_action(
        &substrate,
        sandbox_id,
        &target,
        Duration::from_millis(120),
        KueueAdmissionTimeoutAction::ObserveOnly,
    )
    .await?;
    driver.await?;
    assert!(
        matches!(resolved, PodIpWaitOutcome::TimedOut),
        "observe-only wait (wake / joined create) must not report KueueAdmissionTimedOut"
    );
    assert!(
        requests_matching(&log, &Method::DELETE).is_empty(),
        "observe-only wait must never delete a Kueue-gated pod"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn reflector_kueue_timeout_unpinned_pod_uid_does_not_delete_gated_pod() -> Result<(), BoxError>
{
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let (pod_name, pod_uid) = ("space-sbx-kueue-unpinned-g1", "kueue-unpinned-uid");
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "creating").await?;
    insert_running_k8s_execution(&db.pool, sandbox_id, 1, pod_name, pod_uid, None, true).await?;

    let (client, log) =
        scripted_kube_client(|_| kube_status(StatusCode::BAD_REQUEST, "BadRequest"));
    let (mut substrate, writer, events_tx) =
        build_reflector_substrate(db.pool.clone(), client, None);
    substrate.k8s.kueue_admission_timeout = Some(Duration::from_millis(30));

    let gated_pod = kueue_gated_pending_pod(pod_name, pod_uid, sandbox_id);
    let driver_tx = events_tx.clone();
    let driver = tokio::spawn(async move {
        tokio::task::yield_now().await;
        apply_pod(&writer, &driver_tx, pod_name, gated_pod);
    });

    let target = PodProxyWaitTarget {
        generation: 1,
        pod_name,
        pod_uid: None,
    };
    let resolved = wait_ip_with_kueue_action(
        &substrate,
        sandbox_id,
        &target,
        Duration::from_millis(120),
        KueueAdmissionTimeoutAction::DetectOwnedPod,
    )
    .await?;
    driver.await?;
    assert!(
        matches!(resolved, PodIpWaitOutcome::TimedOut),
        "wait without a pinned pod_uid must not report KueueAdmissionTimedOut"
    );
    assert!(
        requests_matching(&log, &Method::DELETE).is_empty(),
        "wait without a pinned pod_uid must never delete a Kueue-gated pod"
    );
    Ok(())
}

#[test]
fn kueue_gate_timer_resets_when_pod_uid_changes() {
    let mut timer = KueueGateTimer::default();
    let t0 = Instant::now();
    let t1 = t0 + Duration::from_secs(5);
    let t2 = t0 + Duration::from_secs(12);

    assert_eq!(timer.record_gated(Some("uid-1"), t0), t0);
    assert!(timer.matches_uid(Some("uid-1")));
    assert_eq!(timer.record_gated(Some("uid-1"), t1), t0);

    // A same-name replacement pod observed without an intervening absent event
    // must start a fresh timer rather than inheriting the predecessor's `since`.
    assert!(!timer.matches_uid(Some("uid-2")));
    assert_eq!(timer.record_gated(Some("uid-2"), t2), t2);
    assert!(timer.matches_uid(Some("uid-2")));
    assert!(!timer.matches_uid(Some("uid-1")));
    assert_eq!(timer.since(), Some(t2));

    timer.clear();
    assert_eq!(timer.since(), None);
    assert!(!timer.matches_uid(Some("uid-2")));
}

#[tokio::test(flavor = "current_thread")]
async fn fallback_kueue_missing_rv_yields_and_valid_snapshot_times_out() -> Result<(), BoxError> {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let (pod_name, pod_uid) = ("space-sbx-kueue-missing-rv-g1", "kueue-missing-rv-uid");
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "creating").await?;
    insert_running_k8s_execution(&db.pool, sandbox_id, 1, pod_name, pod_uid, None, true).await?;

    let mut missing_rv_pod = kueue_gated_pending_pod(pod_name, pod_uid, sandbox_id);
    missing_rv_pod.metadata.resource_version = None;
    let valid_pod = kueue_gated_pending_pod(pod_name, pod_uid, sandbox_id);
    let expected_path = pod_path(pod_name);
    let get_calls = Arc::new(AtomicUsize::new(0));
    let get_calls_handler = Arc::clone(&get_calls);
    let (client, log) = scripted_kube_client(move |req| {
        if req.method == Method::GET && req.path == expected_path {
            let n = get_calls_handler.fetch_add(1, Ordering::SeqCst);
            return if n == 0 {
                pod_reply(&missing_rv_pod)
            } else {
                pod_reply(&valid_pod)
            };
        }
        kube_status(StatusCode::BAD_REQUEST, "BadRequest")
    });

    // Empty reflector cache + faulted watch so only fallback GETs observe the pod.
    let (mut substrate, writer, _events_tx) =
        build_reflector_substrate(db.pool.clone(), client, None);
    writer.lock().unwrap().mark_watch_error();
    substrate.budgets.readiness_quiet_reflector = Duration::from_millis(10);
    substrate.k8s.kueue_admission_timeout = Some(Duration::from_millis(30));

    let target = PodProxyWaitTarget {
        generation: 1,
        pod_name,
        pod_uid: Some(pod_uid),
    };
    let outcome = tokio::time::timeout(
        Duration::from_secs(2),
        wait_ip_with_kueue_action(
            &substrate,
            sandbox_id,
            &target,
            Duration::from_secs(2),
            KueueAdmissionTimeoutAction::DetectOwnedPod,
        ),
    )
    .await
    .map_err(
        |_| "fallback wait hung or spun instead of yielding after missing resourceVersion",
    )??;

    match outcome {
        PodIpWaitOutcome::KueueAdmissionTimedOut(timeout) => {
            assert_eq!(timeout.pod_uid, PodUid::parse(pod_uid)?);
            assert_eq!(timeout.resource_version.as_str(), KUEUE_GATED_RV);
        }
        other => {
            panic!("expected KueueAdmissionTimedOut once valid snapshot arrived, got {other:?}")
        }
    }
    let gets = requests_matching(&log, &Method::GET);
    assert!(
        gets.len() >= 2 && gets.len() <= 5,
        "loop must yield after missing resourceVersion and observe the valid snapshot without spinning; got {} GETs",
        gets.len()
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn kueue_admission_timeout_respects_readiness_deadline_order() -> Result<(), BoxError> {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;

    // Case 1: deadline < due, including a late wake past both instants -> TimedOut.
    let sandbox_id_1 = SandboxId::new();
    let (pod_name_1, pod_uid_1) = ("space-sbx-kueue-dl-before-due-g1", "kueue-dl-before-due");
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id_1, "creating").await?;
    insert_running_k8s_execution(&db.pool, sandbox_id_1, 1, pod_name_1, pod_uid_1, None, true)
        .await?;
    let (client_1, _) =
        scripted_kube_client(|_| kube_status(StatusCode::BAD_REQUEST, "BadRequest"));
    let (mut substrate_1, writer_1, events_tx_1) =
        build_reflector_substrate(db.pool.clone(), client_1, None);
    substrate_1.k8s.kueue_admission_timeout = Some(Duration::from_secs(80));
    apply_pod(
        &writer_1,
        &events_tx_1,
        pod_name_1,
        kueue_gated_pending_pod(pod_name_1, pod_uid_1, sandbox_id_1),
    );
    let target_1 = PodProxyWaitTarget {
        generation: 1,
        pod_name: pod_name_1,
        pod_uid: Some(pod_uid_1),
    };
    let (obs_tx, _obs_rx) = tokio::sync::watch::channel(None);
    let mut pre_seeded_timer = KueueGateTimer::default();
    // The wait reads the execution row from Postgres before it parks, and
    // that read has to run on the real clock: a paused Tokio clock jumps to
    // the next timer whenever the runtime is idle, which expires the pool's
    // acquire timeout while the read is still in flight. `deadline_1` (20s)
    // and `kueue_due` (80s) are far enough out that neither passes during
    // the read; only the paused clock below reaches them.
    let now = Instant::now();
    pre_seeded_timer.record_gated(Some(pod_uid_1), now);
    let deadline_1 = now + Duration::from_secs(20);
    let wait_fut = substrate_1.reflect_until_pod_ip_assigned(
        sandbox_id_1,
        &target_1,
        deadline_1,
        &obs_tx,
        PreIpWaitOptions {
            handoff: None,
            kueue_timeout_action: KueueAdmissionTimeoutAction::DetectOwnedPod,
            refused_kueue_rvs: None,
            kueue_gate_timer: Some(&mut pre_seeded_timer),
        },
    );
    tokio::pin!(wait_fut);
    // The first poll subscribes the wait to pod events and starts the read.
    tokio::select! {
        biased;
        res = &mut wait_fut => {
            panic!("wait must park on its pending timer before either deadline, got {res:?}");
        }
        _ = tokio::task::yield_now() => {}
    }
    // Only the wait's parked event receive consumes an event, and one for
    // another pod leaves it waiting for `deadline_1`. So once this event is
    // off the queue, the read is done and the wait is parked on its timer.
    assert!(
        events_tx_1
            .send(PodEventSignal::Pod(
                "space-sbx-kueue-unrelated-g1".to_string()
            ))
            .is_ok(),
        "the wait must subscribe to pod events on its first poll"
    );
    while !events_tx_1.is_empty() {
        tokio::select! {
            biased;
            res = &mut wait_fut => {
                panic!("wait must park on its pending timer before either deadline, got {res:?}");
            }
            () = tokio::time::sleep(Duration::from_millis(1)) => {}
        }
    }
    // Advance past both `deadline_1` and `kueue_due` on a controlled clock,
    // so the wait wakes late for both instants.
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(100)).await;
    let outcome_1 = wait_fut.await?;
    tokio::time::resume();
    assert!(
        matches!(outcome_1, ReflectPodIpOutcome::TimedOut),
        "when deadline < kueue_due, even a late wake past both instants must return TimedOut, got {outcome_1:?}"
    );

    // Case 2: due < deadline -> KueueAdmissionTimedOut.
    let sandbox_id_2 = SandboxId::new();
    let (pod_name_2, pod_uid_2) = ("space-sbx-kueue-due-before-dl-g1", "kueue-due-before-dl");
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id_2, "creating").await?;
    insert_running_k8s_execution(&db.pool, sandbox_id_2, 1, pod_name_2, pod_uid_2, None, true)
        .await?;
    let (client_2, _) =
        scripted_kube_client(|_| kube_status(StatusCode::BAD_REQUEST, "BadRequest"));
    let (mut substrate_2, writer_2, events_tx_2) =
        build_reflector_substrate(db.pool.clone(), client_2, None);
    substrate_2.k8s.kueue_admission_timeout = Some(Duration::from_millis(30));
    apply_pod(
        &writer_2,
        &events_tx_2,
        pod_name_2,
        kueue_gated_pending_pod(pod_name_2, pod_uid_2, sandbox_id_2),
    );
    let target_2 = PodProxyWaitTarget {
        generation: 1,
        pod_name: pod_name_2,
        pod_uid: Some(pod_uid_2),
    };
    let outcome_2 = wait_ip_with_kueue_action(
        &substrate_2,
        sandbox_id_2,
        &target_2,
        Duration::from_millis(300),
        KueueAdmissionTimeoutAction::DetectOwnedPod,
    )
    .await?;
    assert!(
        matches!(outcome_2, PodIpWaitOutcome::KueueAdmissionTimedOut(_)),
        "when kueue_due < deadline, wait must return KueueAdmissionTimedOut, got {outcome_2:?}"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn fallback_get_bounded_by_kueue_due_rechecks_pinned_pod() -> Result<(), BoxError> {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let (pod_name, pod_uid) = ("space-sbx-kueue-slow-fb-g1", "kueue-slow-fb-uid");
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "creating").await?;
    insert_running_k8s_execution(&db.pool, sandbox_id, 1, pod_name, pod_uid, None, true).await?;

    let gated_pod = kueue_gated_pending_pod(pod_name, pod_uid, sandbox_id);
    let expected_path = pod_path(pod_name);
    let get_calls = Arc::new(AtomicUsize::new(0));
    let get_calls_handler = Arc::clone(&get_calls);
    let (client, _log) = scripted_kube_client_async(move |req| {
        let expected_path = expected_path.clone();
        let gated_pod = gated_pod.clone();
        let get_calls_handler = Arc::clone(&get_calls_handler);
        async move {
            if req.method == Method::GET && req.path == expected_path {
                let n = get_calls_handler.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    return pod_reply(&gated_pod);
                }
                // Stall subsequent fallback GETs past the readiness deadline to
                // verify the fallback budget is clamped to `kueue_due`.
                tokio::time::sleep(Duration::from_secs(5)).await;
                return pod_reply(&gated_pod);
            }
            kube_status(StatusCode::BAD_REQUEST, "BadRequest")
        }
    });

    let (mut substrate, writer, _events_tx) =
        build_reflector_substrate(db.pool.clone(), client, None);
    writer.lock().unwrap().mark_watch_error();
    substrate.budgets.readiness_quiet_reflector = Duration::from_millis(10);
    substrate.budgets.readiness_pod_get = Duration::from_secs(5);
    // Exceed the 250ms fast fallback poll interval so GET #2 actually enters
    // the stalled handler before `kueue_due` fires and bounds it.
    substrate.k8s.kueue_admission_timeout = Some(Duration::from_millis(400));

    let target = PodProxyWaitTarget {
        generation: 1,
        pod_name,
        pod_uid: Some(pod_uid),
    };
    let started = Instant::now();
    let outcome = wait_ip_with_kueue_action(
        &substrate,
        sandbox_id,
        &target,
        Duration::from_secs(3),
        KueueAdmissionTimeoutAction::DetectOwnedPod,
    )
    .await?;
    let elapsed = started.elapsed();

    match outcome {
        PodIpWaitOutcome::KueueAdmissionTimedOut(timeout) => {
            assert_eq!(timeout.pod_uid, PodUid::parse(pod_uid)?);
            assert_eq!(timeout.resource_version.as_str(), KUEUE_GATED_RV);
        }
        other => {
            panic!("slow fallback GET must wake at kueue_due and recheck pinned pod, got {other:?}")
        }
    }
    assert!(
        get_calls.load(Ordering::SeqCst) >= 2,
        "GET #2 must enter the stalled handler before kueue_due bounds it; got {} GETs",
        get_calls.load(Ordering::SeqCst)
    );
    assert!(
        elapsed < Duration::from_secs(2),
        "expected wake near kueue_due (400ms), not burning readiness budget (3s); took {elapsed:?}"
    );
    Ok(())
}

#[test]
fn prefer_newer_pod_observation_prefers_higher_rv_from_fallback_over_stale_cache() {
    let sandbox_id = SandboxId::new();
    let mut pod_101 = kueue_gated_pending_pod("sandbox-pod", "uid-1", sandbox_id);
    pod_101.metadata.resource_version = Some("101".to_owned());
    let cached_gated = Arc::new(SandboxPodView::from(pod_101));

    let mut pod_102 = kueue_gated_pending_pod("sandbox-pod", "uid-1", sandbox_id);
    pod_102.metadata.resource_version = Some("102".to_owned());
    let mut ungated = pod_102.clone();
    let fallback_newer_gated = Arc::new(SandboxPodView::from(pod_102));

    if let Some(spec) = ungated.spec.as_mut() {
        spec.scheduling_gates = None;
    }
    let fallback_newer_ungated = Arc::new(SandboxPodView::from(ungated));

    let chosen_gated =
        prefer_newer_pod_observation(Some(Arc::clone(&cached_gated)), Some(&fallback_newer_gated))
            .expect("should return newer gated fallback");
    assert_eq!(chosen_gated.resource_version(), Some("102"));

    let chosen_ungated = prefer_newer_pod_observation(
        Some(Arc::clone(&cached_gated)),
        Some(&fallback_newer_ungated),
    )
    .expect("should return newer ungated fallback");
    assert_eq!(chosen_ungated.resource_version(), Some("102"));
    assert!(!is_kueue_gpu_admission_gated_unbound(&chosen_ungated));

    let kept_cached =
        prefer_newer_pod_observation(Some(Arc::clone(&fallback_newer_gated)), Some(&cached_gated))
            .expect("should keep newer cached pod");
    assert_eq!(kept_cached.resource_version(), Some("102"));

    assert!(
        prefer_newer_pod_observation(None, Some(&fallback_newer_ungated)).is_none(),
        "non-gated fallback pod must not mask a missing reflector entry"
    );
    assert_eq!(
        prefer_newer_pod_observation(None, Some(&fallback_newer_gated))
            .and_then(|p| p.resource_version().map(str::to_owned))
            .as_deref(),
        Some("102"),
        "Kueue-gated fallback pod should still be retained across a reflector cache gap"
    );
}
