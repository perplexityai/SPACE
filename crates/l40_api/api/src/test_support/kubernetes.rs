//! Kubernetes substrate fixtures for tests of shared lifecycle logic: a
//! scripted apiserver, a live sandbox's execution row and pod, and a
//! node-api simulator registered as a Kubernetes worker node.
//!
//! A live sandbox is an active `sandbox_k8s_executions` row plus the Running
//! pod that both the substrate's reflector and the scripted apiserver hold
//! for it, at the loopback address the simulator listens on; the worker
//! node's node-api pod points at the same simulator.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use axum::http::{Method, StatusCode};
use k8s_openapi::api::core::v1::Pod;
use pplx_space_accounts::NodeId;
use pplx_space_node_api_sim::{SandboxRecord, SimState, SimWorkerHarness};
use pplx_space_node_model::NodeManagedBy;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

use crate::controllers::substrate::Substrate;
use crate::controllers::substrate::kubernetes::KubernetesSubstrate;
use crate::controllers::substrate::kubernetes::test_fixtures::sandbox_pod;
use crate::controllers::substrate::kubernetes::test_fixtures::{
    KubeLog, KubeReply, KubeRequest, kube_status, scripted_kube_client,
};
use crate::controllers::substrate::kubernetes::test_fixtures::{
    node_api_pod_on_node, substrate_with_store_client_proxy_port_and_pods,
};

pub(crate) use crate::controllers::substrate::kubernetes::test_fixtures::{POD_IP, WORKER_NODE};
const PODS_PATH: &str = "/api/v1/namespaces/space/pods";

/// The one place tests built on these fixtures construct a `Substrate`.
/// Cluster admission with the slot check on, over one worker whose only
/// network slot is held, so every cold create it admits is refused with
/// `NoFreeSlot`. Its reads are cache reads; `pool` is never dialed by
/// them.
pub(crate) fn full_cluster_slot_check_admission(
    pool: &PgPool,
) -> crate::cluster_admission::ClusterSandboxAdmission {
    use crate::controllers::substrate::kubernetes::test_fixtures::{
        node_with_network_slots, sandbox_pod_on_node, substrate_with_inventory_caches_and_pool,
    };
    use pplx_space_sandbox_pod::SandboxPodConfigValues;
    let labels = SandboxPodConfigValues::default()
        .base_node_selector()
        .into_labels();
    let node = node_with_network_slots("full-node", labels, Some(1), None, true, false);
    let pod = sandbox_pod_on_node("full-node-sbx", "full-node", 1, "Running");
    crate::cluster_admission::ClusterSandboxAdmission::with_config(
        kubernetes(substrate_with_inventory_caches_and_pool(
            vec![(*pod).clone()],
            vec![(*node).clone()],
            pool.clone(),
        )),
        crate::cluster_admission::ClusterSandboxAdmissionConfig {
            slot_check_enabled: true,
            ..crate::test_support::enabled_config()
        },
        pplx_space_feature_flags::FeatureFlagClient::disabled(),
    )
}

/// Cluster admission with `max_unscheduled_pods = 1`, over one worker with
/// free network slots and one unscheduled `Pending` pod (`spec.nodeName`
/// unset), so slot headroom stays `Available` while every cold create is
/// refused with `UnscheduledPodBacklog`.
pub(crate) fn unscheduled_backlog_admission(
    pool: &PgPool,
) -> crate::cluster_admission::ClusterSandboxAdmission {
    use crate::controllers::substrate::kubernetes::test_fixtures::{
        node_with_network_slots, substrate_with_inventory_caches_and_pool,
    };
    use pplx_space_sandbox_pod::SandboxPodConfigValues;
    let labels = SandboxPodConfigValues::default()
        .base_node_selector()
        .into_labels();
    let node = node_with_network_slots("ready-node", labels, Some(8), None, true, false);
    let pending: Pod = serde_json::from_value(serde_json::json!({
        "metadata": {
            "name": "pending-backlog-sbx",
            "namespace": "space",
        },
        "spec": { "containers": [] },
        "status": { "phase": "Pending" },
    }))
    .expect("valid pending pod");
    crate::cluster_admission::ClusterSandboxAdmission::with_config(
        kubernetes(substrate_with_inventory_caches_and_pool(
            vec![pending],
            vec![(*node).clone()],
            pool.clone(),
        )),
        crate::cluster_admission::ClusterSandboxAdmissionConfig {
            slot_check_enabled: true,
            max_unscheduled_pods: std::num::NonZeroU64::new(1),
            ..crate::test_support::enabled_config()
        },
        pplx_space_feature_flags::FeatureFlagClient::disabled(),
    )
}

pub(crate) fn kubernetes(substrate: KubernetesSubstrate) -> Substrate {
    Substrate::from_kubernetes(substrate)
}

/// How many pod creates reached the apiserver.
pub(crate) fn pod_creates(log: &KubeLog) -> usize {
    log.lock()
        .expect("kube log mutex poisoned")
        .iter()
        .filter(|request| request.method == Method::POST && request.path == PODS_PATH)
        .count()
}

/// An apiserver that has no sandbox pod and refuses every pod create with a
/// 503, so no runtime can be found or made.
pub(crate) fn unavailable_apiserver() -> (kube::Client, KubeLog) {
    scripted_kube_client(|request: &KubeRequest| {
        if request.method == Method::POST {
            kube_status(StatusCode::SERVICE_UNAVAILABLE, "ServiceUnavailable")
        } else {
            kube_status(StatusCode::NOT_FOUND, "NotFound")
        }
    })
}

/// An apiserver holding an in-memory set of sandbox pods, seeded with `pods`.
/// A create stores the requested pod as Running at [`POD_IP`]; reads and
/// deletes act on the stored pods. It also serves the worker's Node, whose
/// identity pod placement records.
///
/// It takes shortcuts a real apiserver does not. A created pod is Running at
/// once, with no Pending phase for the substrate to wait out, and with no
/// scheduler, a pod created without `spec.nodeName` is never bound to a node.
/// A delete removes the pod at once instead of leaving it Terminating. Like a
/// real apiserver, it refuses with a 409 a delete whose `preconditions.uid`
/// names another pod; it does not check `preconditions.resourceVersion`.
pub(crate) fn pod_store_apiserver(pods: &[Pod]) -> TestResult<(kube::Client, KubeLog)> {
    let mut stored = HashMap::new();
    for pod in pods {
        let name = pod.metadata.name.clone().ok_or("a seeded pod has a name")?;
        stored.insert(name, serde_json::to_value(pod)?);
    }
    let stored = Arc::new(Mutex::new(stored));
    let node_path = format!("/api/v1/nodes/{WORKER_NODE}");
    Ok(scripted_kube_client(move |request: &KubeRequest| {
        let mut stored = stored.lock().expect("pod store mutex poisoned");
        let name = request
            .path
            .strip_prefix(PODS_PATH)
            .and_then(|rest| rest.strip_prefix('/'));
        match (&request.method, name) {
            (&Method::POST, None) if request.path == PODS_PATH => {
                let mut created = request.body.clone().unwrap_or_default();
                let name = created["metadata"]["name"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned();
                created["metadata"]["uid"] = serde_json::json!(format!("{name}-uid"));
                created["status"] = serde_json::json!({
                    "phase": "Running",
                    "podIP": POD_IP,
                    "podIPs": [{ "ip": POD_IP }],
                });
                stored.insert(name, created.clone());
                KubeReply::Json(StatusCode::CREATED, created)
            }
            (&Method::GET, Some(name)) => match stored.get(name) {
                Some(pod) => KubeReply::Json(StatusCode::OK, pod.clone()),
                None => kube_status(StatusCode::NOT_FOUND, "NotFound"),
            },
            (&Method::DELETE, Some(name)) => {
                let Some(pod) = stored.get(name) else {
                    return kube_status(StatusCode::NOT_FOUND, "NotFound");
                };
                let precondition_uid = request
                    .body
                    .as_ref()
                    .and_then(|body| body["preconditions"]["uid"].as_str());
                if precondition_uid.is_some_and(|uid| Some(uid) != pod["metadata"]["uid"].as_str())
                {
                    return kube_status(StatusCode::CONFLICT, "Conflict");
                }
                stored.remove(name);
                kube_status(StatusCode::OK, "Success")
            }
            (&Method::GET, None) if request.path == node_path => KubeReply::Json(
                StatusCode::OK,
                serde_json::json!({
                    "apiVersion": "v1",
                    "kind": "Node",
                    "metadata": { "name": WORKER_NODE, "uid": format!("{WORKER_NODE}-uid") },
                    "status": { "addresses": [{ "type": "InternalIP", "address": POD_IP }] },
                }),
            ),
            _ => kube_status(StatusCode::BAD_REQUEST, "BadRequest"),
        }
    }))
}

/// The name the substrate gives generation 1's pod.
fn pod_name(sandbox_id: SandboxId) -> String {
    format!("space-sbx-{}-g1", sandbox_id.as_uuid().simple())
}

fn pod_uid(sandbox_id: SandboxId) -> String {
    format!("{sandbox_id}-uid")
}

/// Whether a seeded execution has published its route identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RouteIdentity {
    /// `route_activation_id` names the attempt the resident reports, as for
    /// an execution the current api activated; its next activation keeps that
    /// route (`ActivationRoutePublication::PreserveExisting`).
    Published,
    /// No `route_activation_id`, as for an execution recorded before route
    /// identities existed: its next activation adopts the resident and
    /// publishes the route only after the node acknowledged that
    /// activation's Wake (`publish_legacy_route_identity_after_ack`). Tests
    /// that hook that publication need this shape.
    Legacy,
}

/// A seeded live execution: the pod the substrate should hold for it, and
/// the route attempt the resident should report.
pub(crate) struct LiveExecution {
    pub(crate) pod: Pod,
    pub(crate) route_activation_id: Option<Uuid>,
}

/// Seeds the active execution of a live sandbox at generation 1.
pub(crate) async fn insert_live_execution(
    pool: &PgPool,
    sandbox_id: SandboxId,
    route: RouteIdentity,
) -> TestResult<LiveExecution> {
    let route_activation_id = (route == RouteIdentity::Published).then(Uuid::now_v7);
    seed_running_execution(
        pool,
        ExecutionSeed {
            sandbox_id,
            generation: 1,
            pod_name: &pod_name(sandbox_id),
            pod_uid: Some(&pod_uid(sandbox_id)),
            k8s_node_name: Some(WORKER_NODE),
            route_activation_id,
        },
    )
    .await?;
    let pod = sandbox_pod(
        &pod_name(sandbox_id),
        &pod_uid(sandbox_id),
        sandbox_id,
        1,
        "Running",
        Some(POD_IP),
    );
    Ok(LiveExecution {
        pod,
        route_activation_id,
    })
}

/// An active execution for [`seed_running_execution`] to record, in the
/// `space` namespace.
pub(crate) struct ExecutionSeed<'a> {
    pub(crate) sandbox_id: SandboxId,
    pub(crate) generation: i64,
    pub(crate) pod_name: &'a str,
    pub(crate) pod_uid: Option<&'a str>,
    pub(crate) k8s_node_name: Option<&'a str>,
    /// The attempt whose activation published the execution's route; `None`
    /// leaves it unpublished.
    pub(crate) route_activation_id: Option<Uuid>,
}

/// Record `seed`'s execution as the substrate leaves a running one: claimed
/// `creating`, its route published by an activation attempt that has since
/// finished, then running at [`POD_IP`] on its node.
pub(crate) async fn seed_running_execution(pool: &PgPool, seed: ExecutionSeed<'_>) -> TestResult {
    use pplx_space_sandbox_store::k8s_executions::{activation_fence, claim, materialize};

    let mut tx = pool.begin().await?;
    claim::insert_creating_claim(
        &mut *tx,
        seed.sandbox_id,
        seed.generation,
        seed.pod_name,
        "space",
    )
    .await?
    .ok_or("the sandbox already has an active execution")?;
    if let Some(route_activation_id) = seed.route_activation_id {
        let attempt =
            pplx_space_sandbox_model::SandboxActivationAttemptId::from_uuid(route_activation_id);
        activation_fence::claim_attempt_initializing_route(
            &mut *tx,
            seed.sandbox_id,
            seed.generation,
            attempt,
            "started",
            60,
        )
        .await?
        .ok_or("the activation did not claim the execution")?;
        if activation_fence::release_finished_attempt(
            &mut *tx,
            seed.sandbox_id,
            seed.generation,
            attempt,
        )
        .await?
            != 1
        {
            return Err("the activation's fence was not released".into());
        }
    }
    if !materialize::record_pod_metadata(
        &mut *tx,
        seed.sandbox_id,
        seed.generation,
        seed.pod_uid,
        Some(POD_IP),
    )
    .await?
    {
        return Err("the pod's metadata was not recorded".into());
    }
    if let Some(node_name) = seed.k8s_node_name
        && !materialize::record_node_name(&mut *tx, seed.sandbox_id, node_name).await?
    {
        return Err("the execution's node was not recorded".into());
    }
    tx.commit().await?;
    Ok(())
}

/// The worker node's ready node-api pod, on the simulator's address.
fn node_api_pod() -> Pod {
    let mut pod = node_api_pod_on_node("space-worker-node-a", WORKER_NODE);
    if let Some(status) = pod.status.as_mut() {
        status.pod_ip = Some(POD_IP.to_owned());
    }
    pod
}

/// A substrate that holds `pods` and the worker's node-api pod, in its
/// reflectors and in a [`pod_store_apiserver`], and reaches the simulator
/// listening on `worker_port` through them.
///
/// The reflectors are seeded once: pods the apiserver double later creates or
/// deletes never reach them, so the substrate sees those changes only through
/// its uncached apiserver reads. Every pod is at [`POD_IP`], so the simulator
/// cannot tell which pod a call was routed through. The apiserver double
/// creates pods already Running and deletes them without a Terminating phase
/// (see [`pod_store_apiserver`]).
pub(crate) fn substrate_over_pods(
    pool: &PgPool,
    worker_port: u16,
    pods: Vec<Pod>,
) -> TestResult<(KubernetesSubstrate, KubeLog)> {
    let pods: Vec<Pod> = pods.into_iter().chain([node_api_pod()]).collect();
    let (client, log) = pod_store_apiserver(&pods)?;
    let substrate =
        substrate_with_store_client_proxy_port_and_pods(pool.clone(), client, worker_port, pods);
    Ok((substrate, log))
}

/// Register a `ready` full suspend snapshot of the sandbox, with no source
/// node, taken `timestamp_offset_secs` from its last lifecycle change: the
/// snapshot verb, then
/// `pplx_space_snapshot_test_fixtures::aged::date_snapshot_after_lifecycle_change`,
/// which must date exactly that row.
pub(crate) async fn insert_ready_full_snapshot_relative_to_lifecycle(
    pool: &PgPool,
    sandbox_id: SandboxId,
    storage_uri: &str,
    timestamp_offset_secs: i64,
    artifact_id: Uuid,
) -> TestResult {
    let snapshot_id = pplx_space_snapshot_model::SnapshotId::new();
    crate::controllers::substrate::kubernetes::test_fixtures::insert_suspend_snapshot(
        pool,
        sandbox_id,
        snapshot_id,
        storage_uri,
        artifact_id,
        pplx_space_snapshot_model::SnapshotState::Ready,
        None,
    )
    .await?;
    let dated = pplx_space_snapshot_test_fixtures::aged::date_snapshot_after_lifecycle_change(
        pool,
        snapshot_id,
        sandbox_id,
        timestamp_offset_secs,
    )
    .await?;
    if dated != 1 {
        return Err(format!("dating snapshot {snapshot_id} updated {dated} rows, not 1").into());
    }
    Ok(())
}

/// Registers [`WORKER_NODE`] as a ready Kubernetes worker node at [`POD_IP`]
/// and returns its id.
pub(crate) async fn insert_kubernetes_worker_node(pool: &PgPool) -> TestResult<NodeId> {
    pplx_space_node_test_fixtures::register_k8s_node_fixture(
        pool,
        WORKER_NODE,
        pplx_space_node_model::NodeRole::Worker,
        POD_IP,
    )
    .await
}

/// A Kubernetes worker node backed by the in-process simulator. Callers must
/// have entered `enter_sim_worker_process` first.
pub(crate) async fn start_kubernetes_sim_worker(
    pool: &PgPool,
) -> TestResult<(SimWorkerHarness, NodeId)> {
    let harness = SimWorkerHarness::builder(WORKER_NODE)
        .with_internal_api()
        .start()
        .await?;
    let node_id = insert_kubernetes_worker_node(pool).await?;
    Ok((harness, node_id))
}

/// A resident the simulator reports with a Kubernetes route identity at the
/// seeded execution's generation and, when the execution published one, its
/// route attempt.
pub(crate) async fn insert_kubernetes_resident(
    state: &SimState,
    sandbox_id: SandboxId,
    status: &str,
    route_activation_id: Option<Uuid>,
) -> TestResult {
    let mut record = SandboxRecord::new_creating(
        sandbox_id.to_string(),
        "seed".to_owned(),
        "fc".to_owned(),
        "root".to_owned(),
        Some("hash-seed".to_owned()),
        false,
    )
    .with_route_identity_provenance(1, 1, Some(NodeManagedBy::Kubernetes));
    record.status = status.to_owned();
    record.activation_attempt_id = route_activation_id.map(|id| id.to_string());
    state.insert_new(record).await?;
    Ok(())
}
