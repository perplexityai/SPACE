mod fallback_and_proxy;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::http::{Method, StatusCode};
use k8s_openapi::api::core::v1::{Node, NodeAddress, NodeStatus, Pod, PodCondition};
use kube::runtime::watcher::Event;
use pplx_space_node_api_sim::{
    ScriptedWorker, ScriptedWorkerConfig, WORKER_NODE, start_scripted_worker,
};
use pplx_space_sandbox_model::SandboxId;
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
    substrate
        .wait_for_pod_ip_assignment(
            SandboxApiMetricIdentity::native("create"),
            sandbox_id,
            target,
            Instant::now() + budget,
            None,
            None,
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

    let driver = tokio::spawn({
        let writer = Arc::clone(&writer);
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
    let (ip, source) = wait_create_ip(&substrate, sandbox_id, &target, Duration::from_secs(2))
        .await?
        .expect("pod IP resolved");
    driver.await?;

    assert_eq!(
        (ip, source),
        (PodIp::parse("192.0.2.99")?, PodIpSource::Published)
    );
    let execution = pplx_space_sandbox_store::debug_reads::executions(&db.pool, sandbox_id)
        .await?
        .into_iter()
        .find(|execution| execution.generation == 1 && execution.active)
        .ok_or("no active generation-1 execution")?;
    let (stored_uid, stored_ip, stored_state) = (
        execution.pod_uid.map(|uid| uid.as_str().to_owned()),
        execution.pod_ip,
        execution.state,
    );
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

#[tokio::test(flavor = "current_thread")]
async fn name_based_wake_adopts_replacement_and_refuses_retired() -> Result<(), BoxError> {
    macro_rules! step { [$($t:tt)*] => {{ $($t)* }}; }
    step![macro_rules! ok { [$($e:expr);+ $(;)?] => { $(assert!($e);)+ }; } if !pplx_space_node_api_sim::enter_sim_worker_process_with_owned_token_files() { return Ok(()); } use pplx_space_accounts::NodeId; let (db, sid, pn, worker) = (pplx_space_db_test_fixtures::pg_test_db().await?, SandboxId::new(), "space-sbx-wake-replace-g1", start_scripted_worker(ScriptedWorkerConfig::new([])).await?); insert_unplaced_k8s_sandbox(&db.pool, sid, "started").await?; insert_running_k8s_execution(&db.pool, sid, 1, pn, "uid-a", None, true).await?; let mut rec = pplx_space_node_api_sim::SandboxRecord::new_creating(sid.to_string(), "seed".into(), "fc".into(), "test".into(), None, false).with_allocation(1, "uid-b", "127.0.0.1"); rec.status = "running".into(); worker.sim.insert_new(rec).await?; let (gets, q, pod_b, pod_a) = (Arc::new(AtomicUsize::new(0)), Arc::new(Mutex::new(std::collections::VecDeque::from([KubeReply::Hang, kube_status(StatusCode::SERVICE_UNAVAILABLE, "ServiceUnavailable"), pod_reply(&sandbox_pod(pn, "uid-b", sid, 1, "Running", Some("127.0.0.1")))]))), sandbox_pod(pn, "uid-b", sid, 1, "Running", Some("127.0.0.1")), sandbox_pod(pn, "uid-a", sid, 1, "Running", Some("10.0.0.88"))); let (rg, rq) = (Arc::clone(&gets), Arc::clone(&q)); let (client, _) = scripted_kube_client(move |r| match (&r.method, r.path.starts_with(PODS_PATH)) { (&Method::GET, true) => { rg.fetch_add(1, Ordering::SeqCst); rq.lock().unwrap().pop_front().unwrap_or_else(|| kube_status(StatusCode::NOT_FOUND, "NotFound")) } _ => kube_status(StatusCode::BAD_REQUEST, "BadRequest") }); let ((mut sub, writer, tx), mut tgt, pin_a) = (build_reflector_substrate(db.pool.clone(), client, Some(&worker)), PodProxyWaitTarget { generation: 1, pod_name: pn, pod_uid: None }, PodProxyWaitTarget { generation: 1, pod_name: pn, pod_uid: Some("uid-a") }); sub.budgets.readiness_pod_get = Duration::from_millis(20); sub.readiness_fallback_gate = fallback_gate::ReadinessFallbackGate::new(4, Duration::ZERO); apply_pod(&writer, &tx, pn, pod_b.clone()); let ((ip, _), want_ip, row, reach_ip, gets_b) = (sub.wait_for_pod_proxy_reachable(SandboxApiMetricIdentity::native("start"), sid, tgt, "start", Instant::now() + Duration::from_secs(5)).await?, PodIp::parse("127.0.0.1")?, sub.store.active_execution_status(sid).await?.unwrap(), sub.resolve_reachable_pod_ip(sid).await?, gets.load(Ordering::SeqCst)); apply_pod(&writer, &tx, pn, pod_a.clone()); let (pin_res, after_pin, claimed) = (wait_create_ip(&sub, sid, &pin_a, Duration::from_millis(40)).await?, sub.store.active_execution_status(sid).await?.unwrap(), sub.store.claim_active_execution_pod_materialization_at(sid, 1, pplx_space_sandbox_model::SandboxLifecycle::Started).await?.is_some()); let (pin_clear_res, after_pin_clear, cleared_res, after_clear) = (wait_create_ip(&sub, sid, &pin_a, Duration::from_millis(40)).await?, sub.store.active_execution_status(sid).await?.unwrap(), wait_create_ip(&sub, sid, &tgt, Duration::from_millis(40)).await?, sub.store.active_execution_status(sid).await?.unwrap()); q.lock().unwrap().push_back(pod_reply(&pod_a)); let (pin_live_res, after_pin_live) = (wait_create_ip(&sub, sid, &pin_a, Duration::from_millis(200)).await?, sub.store.active_execution_status(sid).await?.unwrap()); sub.store.persist_pod_metadata(sid, 1, Some("uid-a"), None, None).await?; let mk_unsch = |u: &str| { let mut p = sandbox_pod(pn, u, sid, 1, "Pending", None); p.spec.as_mut().unwrap().node_name = None; p.status.as_mut().unwrap().conditions = Some(vec![PodCondition { type_: "PodScheduled".into(), status: "False".into(), reason: Some("Unschedulable".into()), message: Some("0/1 nodes".into()), ..Default::default() }]); p }; let mut pod_del = mk_unsch("uid-del"); pod_del.metadata.deletion_timestamp = Some(k8s_openapi::apimachinery::pkg::apis::meta::v1::Time(jiff::Timestamp::now())); q.lock().unwrap().extend((0..8).map(|_| pod_reply(&pod_del))); apply_pod(&writer, &tx, pn, sandbox_pod(pn, "uid-del", sid, 1, "Running", Some("10.0.0.99"))); let (del_res, after_del) = (wait_create_ip(&sub, sid, &tgt, Duration::from_millis(40)).await?, sub.store.active_execution_status(sid).await?.unwrap()); q.lock().unwrap().clear(); apply_pod(&writer, &tx, pn, mk_unsch("uid-stale-u")); q.lock().unwrap().push_back(pod_reply(&pod_b)); let stale_u_res = wait_create_ip(&sub, sid, &tgt, Duration::from_millis(200)).await; let mut pod_b_old = pod_b.clone(); pod_b_old.status.as_mut().unwrap().pod_ip = Some("10.0.0.77".into()); apply_pod(&writer, &tx, pn, pod_b_old); q.lock().unwrap().push_back(pod_reply(&pod_b)); let (stale_ip_w, stale_meta_noop) = (wait_create_ip(&sub, sid, &tgt, Duration::from_millis(200)).await?, sub.store.persist_pod_meta((sid, (1, (Some("uid-b"), Some(row.updated_at - time::Duration::seconds(1)))), (Some("uid-b"), Some("10.0.0.77"), Some(WORKER_NODE), None), (None, super::super::store::PlacementRetryDisposition::RetryConverges))).await?); sub.store.persist_pod_metadata(sid, 1, Some("uid-b"), None, None).await?; apply_pod(&writer, &tx, pn, pod_a.clone()); q.lock().unwrap().push_back(pod_reply(&mk_unsch("uid-live-u"))); let (live_u_res, sid2, pn2, n2_id, w1_id) = (wait_create_ip(&sub, sid, &tgt, Duration::from_millis(60)).await, SandboxId::new(), "space-sbx-move-g1", NodeId::new(), pplx_space_k8s_node_id::space_k8s_node_id(WORKER_NODE, pplx_space_node_model::NodeRole::Worker.as_str())); insert_unplaced_k8s_sandbox(&db.pool, sid2, "started").await?; insert_running_k8s_execution(&db.pool, sid2, 1, pn2, "uid-m1", None, true).await?; let (st2, wr2, tx2, q2) = (sub.store.clone(), Arc::clone(&writer), tx.clone(), Arc::clone(&q)); let mover = tokio::spawn(async move { let dl = Instant::now() + Duration::from_secs(5); apply_pod(&wr2, &tx2, pn2, sandbox_pod(pn2, "uid-m1", sid2, 1, "Pending", None)); while st2.active_execution_status(sid2).await.unwrap().unwrap().k8s_node_name.as_deref() != Some(WORKER_NODE) { assert!(Instant::now() < dl); tokio::task::yield_now().await; } let p2 = || super::super::store::PodNodePlacement { sandbox_id: sid2, node_name: "worker-2", node_uid: "w2-uid", node_id: n2_id, role: pplx_space_node_model::NodeRole::Worker, address: Some("127.0.0.2"), instance_id: None }; assert!(!st2.persist_exec_place((p2(), Some((1, (Some("uid-m1"), None), Some("uid-m2"))), super::super::store::PlacementRetryDisposition::RetryConverges)).await.unwrap()); st2.persist_pod_meta((sid2, (1, (Some("uid-m1"), None)), (Some("uid-m2"), Some("10.0.0.2"), Some("worker-2"), None), (Some(p2()), super::super::store::PlacementRetryDisposition::RetryConverges))).await.unwrap(); let pm = sandbox_pod(pn2, "uid-m2b", sid2, 1, "Pending", None); q2.lock().unwrap().push_back(pod_reply(&pm)); apply_pod(&wr2, &tx2, pn2, pm); while st2.active_execution_status(sid2).await.unwrap().unwrap().k8s_node_name.as_deref() != Some(WORKER_NODE) { assert!(Instant::now() < dl); tokio::task::yield_now().await; } assert_eq!(st2.active_execution_status(sid2).await.unwrap().unwrap().pod_uid.as_ref().map(PodUid::as_str), Some("uid-m2b")); let pc = sandbox_pod(pn2, "uid-m3", sid2, 1, "Running", Some("127.0.0.1")); q2.lock().unwrap().push_back(pod_reply(&pc)); apply_pod(&wr2, &tx2, pn2, pc); }); let wait_res = wait_create_ip(&sub, sid2, &PodProxyWaitTarget { generation: 1, pod_name: pn2, pod_uid: None }, Duration::from_secs(2)).await; if wait_res.is_err() { mover.abort(); } else { tokio::time::timeout(Duration::from_secs(5), mover).await??; } let (move_res, sbx_nodes) = (wait_res?, |id: SandboxId| { let p = db.pool.clone(); async move { sqlx::query_as::<_, (Option<NodeId>, Option<NodeId>, String)>(pplx_space_sql_locator::sql!("SELECT active_node_id, target_node_id, placement FROM sandboxes WHERE id = $1")).bind(id).fetch_one(&p).await } }); let (after_move, mut tx_m) = (sbx_nodes(sid2).await?, db.pool.begin().await?); pplx_space_sandbox_store::wake::record_pod_node_placement(&mut *tx_m, sid2, n2_id).await?; tx_m.commit().await?; q.lock().unwrap().push_back(pod_reply(&sandbox_pod(pn2, "uid-m3", sid2, 1, "Running", Some("127.0.0.1")))); let (_, after_repair, ret, rpod) = (sub.resolve_pod_ip(sid2).await?, sbx_nodes(sid2).await?, SandboxId::new(), "space-sbx-wake-r-g1"); insert_unplaced_k8s_sandbox(&db.pool, ret, "deleting").await?; insert_running_k8s_execution(&db.pool, ret, 1, rpod, "uid-r", None, false).await?; apply_pod(&writer, &tx, rpod, sandbox_pod(rpod, "uid-r", ret, 1, "Running", Some("127.0.0.1"))); tgt.pod_name = rpod; assert_eq!((pin_clear_res.is_none(), after_pin_clear.pod_uid.is_none(), pin_live_res.map(|(i, _)| i.to_string()), after_pin_live.pod_uid.as_ref().map(PodUid::as_str), del_res.is_none(), after_del.pod_uid.as_ref().map(PodUid::as_str), stale_u_res.as_ref().map(|o| o.map(|(i, _)| i.to_string())).ok(), matches!(live_u_res, Err(SubstrateError::Unschedulable { .. })), after_move, after_repair), (true, true, Some("10.0.0.88".to_string()), Some("uid-a"), true, Some("uid-a"), Some(Some("127.0.0.1".to_string())), true, (Some(w1_id), Some(w1_id), "on_node".to_string()), (Some(w1_id), Some(w1_id), "on_node".to_string()))); let (sid_l, pn_l) = (SandboxId::new(), "space-sbx-lock-fail-g1"); insert_unplaced_k8s_sandbox(&db.pool, sid_l, "started").await?; insert_running_k8s_execution(&db.pool, sid_l, 1, pn_l, "uid-l", None, true).await?; pplx_space_sandbox_store::k8s_executions::materialize::record_node_name(&db.pool, sid_l, WORKER_NODE).await?; let (lp, mut ltx) = (sqlx::postgres::PgPoolOptions::new().max_connections(2).after_connect(|c, _| Box::pin(async move { sqlx::query(pplx_space_sql_locator::sql!("SET lock_timeout = '40ms'")).execute(c).await?; Ok(()) })).connect(&db.database_url).await?, db.pool.begin().await?); pplx_space_sandbox_store::k8s_executions::runtime_attribution::lock_tracked_pod(&mut *ltx, sid_l, 1).await?; let (lc, _) = scripted_kube_client(|_| kube_status(StatusCode::NOT_FOUND, "NotFound")); let (lsub, lwr, ltx_ev) = build_reflector_substrate(lp, lc, Some(&worker)); apply_pod(&lwr, &ltx_ev, pn_l, sandbox_pod(pn_l, "uid-l", sid_l, 1, "Running", Some("127.0.0.1"))); let lock_err = wait_create_ip(&lsub, sid_l, &PodProxyWaitTarget { generation: 1, pod_name: pn_l, pod_uid: Some("uid-l") }, Duration::from_secs(2)).await.expect_err("unpersisted IP must propagate error"); drop(ltx); ok![matches!(lock_err, SubstrateError::LockContention { .. } | SubstrateError::Failed { .. }); sub.store.active_execution_status(sid_l).await?.unwrap().pod_ip.is_none(); { q.lock().unwrap().clear(); q.lock().unwrap().push_back(kube_status(StatusCode::FORBIDDEN, "Forbidden")); sqlx::query(pplx_space_sql_locator::sql!("UPDATE sandbox_k8s_executions SET pod_uid = 'uid-prev', pod_ip = NULL, state = 'created' WHERE sandbox_id = $1 AND generation = 1")).bind(sid).execute(&db.pool).await?; apply_pod(&writer, &tx, pn, sandbox_pod(pn, "uid-perm", sid, 1, "Running", Some("10.0.0.55"))); matches!(wait_create_ip(&sub, sid, &PodProxyWaitTarget { generation: 1, pod_name: pn, pod_uid: None }, Duration::from_secs(2)).await, Err(SubstrateError::Failed { .. })) }; gets_b == 3; ip == want_ip; reach_ip == Some(want_ip); row.pod_uid.as_ref().map(PodUid::as_str) == Some("uid-b"); row.pod_ip.as_deref() == Some("127.0.0.1"); stale_ip_w.map(|(i, _)| i) == Some(want_ip); stale_meta_noop.is_none(); pin_res.is_none(); after_pin.pod_uid.as_ref().map(PodUid::as_str) == Some("uid-b"); after_pin.pod_ip.as_deref() == Some("127.0.0.1"); claimed; cleared_res.is_none(); after_clear.pod_uid.is_none(); after_clear.pod_ip.is_none(); move_res.is_some(); wait_create_ip(&sub, ret, &tgt, Duration::from_millis(60)).await?.is_none()]; Ok(())]
}

#[tokio::test(flavor = "current_thread")]
async fn reval_wait_pod_adopts_replacement_when_inflight_get_returns_stale_unschedulable()
-> Result<(), BoxError> {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let (sid, pn) = (SandboxId::new(), "space-sbx-reval-unsch-g1");
    insert_unplaced_k8s_sandbox(&db.pool, sid, "started").await?;
    insert_running_k8s_execution(&db.pool, sid, 1, pn, "uid-a", None, true).await?;
    let mut unsch_a = sandbox_pod(pn, "uid-a", sid, 1, "Pending", None);
    unsch_a.spec.as_mut().unwrap().node_name = None;
    let cj = serde_json::json!({
        "type": "PodScheduled", "status": "False",
        "reason": "Unschedulable", "message": "0/1 nodes available",
    });
    let cond: PodCondition = serde_json::from_value(cj)?;
    unsch_a.status.as_mut().unwrap().conditions = Some(vec![cond]);
    let sched_a = sandbox_pod(pn, "uid-a", sid, 1, "Running", Some("10.0.0.11"));
    let pod_c = sandbox_pod(pn, "uid-c", sid, 1, "Running", Some("10.0.0.99"));
    type EvTx = tokio::sync::broadcast::Sender<PodEventSignal>;
    type Slot = (
        Arc<Mutex<SandboxPodWriter>>,
        EvTx,
        super::super::store::K8sStore,
    );
    let gets = Arc::new(AtomicUsize::new(0));
    let slot = Arc::new(Mutex::new(None::<Slot>));
    let state = Arc::new((
        Arc::clone(&gets),
        (unsch_a.clone(), sched_a, pod_c),
        Arc::clone(&slot),
    ));
    let (client, _) = scripted_kube_client_async(move |req| {
        let state = Arc::clone(&state);
        async move {
            let (gets, (ua, sa, pc), slot) = state.as_ref();
            if req.method == Method::GET && req.path.starts_with(PODS_PATH) {
                let (wr, tx, st) = slot.lock().unwrap().clone().expect("reflector slot");
                return match gets.fetch_add(1, Ordering::SeqCst) {
                    0 => {
                        st.persist_pod_metadata(sid, 1, Some("uid-b"), None, None)
                            .await
                            .unwrap();
                        apply_pod(&wr, &tx, pn, sa.clone());
                        pod_reply(ua)
                    }
                    1 => {
                        st.persist_pod_metadata(sid, 1, Some("uid-c"), None, None)
                            .await
                            .unwrap();
                        apply_pod(&wr, &tx, pn, pc.clone());
                        pod_reply(sa)
                    }
                    _ => pod_reply(pc),
                };
            }
            kube_status(StatusCode::NOT_FOUND, "NotFound")
        }
    });
    let (sub, writer, events_tx) = build_reflector_substrate(db.pool, client, None);
    *slot.lock().unwrap() = Some((Arc::clone(&writer), events_tx.clone(), sub.store.clone()));
    apply_pod(&writer, &events_tx, pn, unsch_a);
    let target = PodProxyWaitTarget {
        generation: 1,
        pod_name: pn,
        pod_uid: None,
    };
    let (ip, _) = wait_create_ip(&sub, sid, &target, Duration::from_secs(2))
        .await?
        .unwrap();
    let cur = sub
        .store
        .active_execution_status(sid)
        .await?
        .expect("active");
    assert_eq!(
        (
            ip.to_string().as_str(),
            cur.pod_uid.as_ref().map(|u| u.as_str())
        ),
        ("10.0.0.99", Some("uid-c"))
    );
    assert!(gets.load(Ordering::SeqCst) >= 2);
    Ok(())
}
