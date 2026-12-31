//! Fixtures the Kubernetes adapter's tests share with other crates' tests
//! through `test-support`: substrate constructors, Kubernetes client fakes,
//! pod and node builders, the row helpers they seed with, and the scripted
//! Kubernetes apiserver double, which answers each request from a
//! test-supplied closure and records it. The scripted node-api double is
//! `pplx_space_node_api_sim::scripted_worker`, and the simulated worker is
//! `pplx_space_node_api_sim::start_sim_worker`.
//!
//! Each submodule holds the fixtures of the adapter test module it is named
//! after that `pplx-space-api`'s `controllers::substrate::kubernetes_tests`
//! also uses. The exception is `unscheduled_backlog`, named after the test
//! module under `kubernetes_tests::cluster_admission`: its helpers serve only
//! those tests and sit here because they write private `KubernetesSubstrate`
//! fields.
//!
//! The module builds behind `test-support` too, so it names no database driver
//! and no test-support crate, which a normal build can't depend on: the row
//! helpers take any pool that converts into a [`Db`], and the reply builders
//! return any reply type that wraps an encoded message, as the scripted
//! node-api double's `ScriptedReply` does. Row seeds that need the driver or
//! a test-fixtures crate live in `pplx-space-sandbox-test-fixtures` and
//! `pplx-space-node-test-fixtures`, and a caller that needs one before a
//! helper here runs it first.

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::http::{self, Method, Request, Response, StatusCode};
use http_body_util::BodyExt;
use hyper::body::{Bytes, Frame};
use k8s_openapi::api::core::v1::{
    Container, NodeCondition, NodeSpec as K8sNodeSpec, NodeStatus as K8sNodeStatus, PodCondition,
    PodSpec as K8sPodSpec, PodStatus, PodStatus as K8sPodStatus, ResourceRequirements,
};
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use kube::client::{Body, Body as KubeBody, ClientBuilder};
use kube::runtime::{reflector, watcher::Event};
use pplx_space_accounts::{NodeId, OrgId, SandboxOwnerSource, UserId};
use pplx_space_node_model::NodeRole as SpaceNodeRole;
use pplx_space_postgres_pool::{Db, Tx};
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_sandbox_pod::{
    SANDBOX_EXECUTION_GENERATION_ANNOTATION, SANDBOX_ID_ANNOTATION, SANDBOX_NETWORK_SLOTS_RESOURCE,
};
use pplx_space_snapshot_model::{ArtifactKind, ArtifactOrigin, LocalArtifactId, SnapshotId};
use pplx_space_template_model::TemplateName;
use tokio::sync::Semaphore;

use super::*;
use crate::metrics::sandbox::api::SandboxApiMetricIdentity;
use crate::test_substrate::assemble_substrate;
use pplx_space_substrate::SubstrateAdapter;

pub use super::pool::resolve_pool_template_release_for_tests;
pub use super::test_substrate::seeded_substrate;

pub type BoxError = Box<dyn std::error::Error + Send + Sync + 'static>;

/// The Kubernetes node the simulated worker and every sandbox pod run on: the
/// Node name `pplx_space_node_api_sim::WORKER_NODE` reports.
pub const WORKER_NODE: &str = "node-a";
/// The pod IP the node-api simulator answers on.
pub const POD_IP: &str = "127.0.0.1";
/// The tries the route publication after a legacy resident's acknowledged
/// Wake makes before it answers a lost lock race as retryable.
pub const ACKNOWLEDGED_ROUTE_PUBLISH_TRIES: u32 = super::ACKNOWLEDGED_ROUTE_PUBLISH_TRIES;

pub fn node_api_pod_on_node(name: &str, node_name: &str) -> Pod {
    Pod {
        metadata: kube::api::ObjectMeta {
            name: Some(name.to_string()),
            labels: Some(BTreeMap::from([(
                "app.kubernetes.io/name".to_string(),
                "space-worker".to_string(),
            )])),
            ..Default::default()
        },
        spec: Some(K8sPodSpec {
            node_name: Some(node_name.to_string()),
            ..Default::default()
        }),
        status: Some(K8sPodStatus {
            conditions: Some(vec![PodCondition {
                type_: "Ready".to_string(),
                status: "True".to_string(),
                ..Default::default()
            }]),
            ..Default::default()
        }),
    }
}

pub fn substrate_with_inventory_caches_and_pool(
    pods: Vec<Pod>,
    nodes: Vec<Node>,
    pool: impl Into<Db>,
) -> KubernetesSubstrate {
    seeded_substrate(
        pool,
        inert_kubernetes_client(),
        DEFAULT_SANDBOX_PROXY_PORT,
        pods,
        nodes,
    )
}

pub fn node_with_network_slots(
    name: &str,
    labels: BTreeMap<String, String>,
    capacity: Option<u64>,
    allocatable: Option<u64>,
    ready: bool,
    unschedulable: bool,
) -> Arc<Node> {
    let resource_map = |slots: u64| {
        BTreeMap::from([(
            SANDBOX_NETWORK_SLOTS_RESOURCE.to_string(),
            Quantity(slots.to_string()),
        )])
    };
    Arc::new(Node {
        metadata: kube::api::ObjectMeta {
            name: Some(name.to_string()),
            labels: Some(labels),
            ..Default::default()
        },
        spec: Some(K8sNodeSpec {
            unschedulable: Some(unschedulable),
            ..Default::default()
        }),
        status: Some(K8sNodeStatus {
            capacity: capacity.map(resource_map),
            allocatable: allocatable.map(resource_map),
            conditions: Some(vec![NodeCondition {
                type_: "Ready".to_string(),
                status: if ready { "True" } else { "False" }.to_string(),
                ..Default::default()
            }]),
            ..Default::default()
        }),
    })
}

pub fn sandbox_pod_on_node(name: &str, node_name: &str, slots: u64, phase: &str) -> Arc<Pod> {
    Arc::new(Pod {
        metadata: kube::api::ObjectMeta {
            name: Some(name.to_string()),
            ..Default::default()
        },
        spec: Some(K8sPodSpec {
            node_name: Some(node_name.to_string()),
            containers: vec![Container {
                name: "sandbox".to_string(),
                resources: Some(ResourceRequirements {
                    requests: Some(BTreeMap::from([(
                        SANDBOX_NETWORK_SLOTS_RESOURCE.to_string(),
                        Quantity(slots.to_string()),
                    )])),
                    ..Default::default()
                }),
                ..Default::default()
            }],
            ..Default::default()
        }),
        status: Some(PodStatus {
            phase: Some(phase.to_string()),
            ..Default::default()
        }),
    })
}

pub fn inert_kubernetes_client() -> Client {
    let service = tower::service_fn(|_req: Request<Body>| async {
        Ok::<_, BoxError>(Response::new(Body::from(Vec::new())))
    });
    ClientBuilder::new(service, "space").build()
}

pub fn blocking_failed_pod_create_kubernetes_client(
    request_count: Arc<AtomicUsize>,
    request_started: Arc<Semaphore>,
    release_request: Arc<Semaphore>,
) -> Client {
    let service = tower::service_fn(move |req: Request<Body>| {
        let request_count = Arc::clone(&request_count);
        let request_started = Arc::clone(&request_started);
        let release_request = Arc::clone(&release_request);
        async move {
            let method = req.method().clone();
            let path = req.uri().path().to_string();
            match (method, path.as_str()) {
                (Method::POST, "/api/v1/namespaces/space/pods") => {
                    request_count.fetch_add(1, Ordering::SeqCst);
                    request_started.add_permits(1);
                    release_request.acquire().await?.forget();
                    let body = serde_json::json!({
                        "kind": "Status",
                        "apiVersion": "v1",
                        "status": "Failure",
                        "message": "injected pod create failure",
                        "reason": "InternalError",
                        "code": 500
                    });
                    Ok::<_, BoxError>(
                        Response::builder()
                            .status(StatusCode::INTERNAL_SERVER_ERROR)
                            .header("content-type", "application/json")
                            .body(Body::from(serde_json::to_vec(&body)?))?,
                    )
                }
                (Method::GET, path) if path.starts_with("/api/v1/namespaces/space/pods/") => {
                    let body = serde_json::json!({
                        "kind": "Status",
                        "apiVersion": "v1",
                        "status": "Failure",
                        "message": "injected missing pod after create failure",
                        "reason": "NotFound",
                        "code": 404
                    });
                    Ok::<_, BoxError>(
                        Response::builder()
                            .status(StatusCode::NOT_FOUND)
                            .header("content-type", "application/json")
                            .body(Body::from(serde_json::to_vec(&body)?))?,
                    )
                }
                (method, path) => {
                    let body = serde_json::json!({
                        "kind": "Status",
                        "apiVersion": "v1",
                        "status": "Failure",
                        "message": format!("unexpected mock Kubernetes request: {method} {path}"),
                        "reason": "BadRequest",
                        "code": 400
                    });
                    Ok::<_, BoxError>(
                        Response::builder()
                            .status(StatusCode::BAD_REQUEST)
                            .header("content-type", "application/json")
                            .body(Body::from(serde_json::to_vec(&body)?))?,
                    )
                }
            }
        }
    });
    ClientBuilder::new(service, "space").build()
}

pub fn mock_kubernetes_client(captured_pod_creates: Arc<Mutex<Vec<serde_json::Value>>>) -> Client {
    mock_kubernetes_client_with_pod_create_assertion(captured_pod_creates, |_| {})
}

pub fn mock_kubernetes_client_with_pod_create_assertion(
    captured_pod_creates: Arc<Mutex<Vec<serde_json::Value>>>,
    assert_pod: impl Fn(&serde_json::Value) + Send + Sync + 'static,
) -> Client {
    let assert_pod = Arc::new(assert_pod);
    let service = tower::service_fn(move |req: Request<Body>| {
        let captured_pod_creates = Arc::clone(&captured_pod_creates);
        let assert_pod = Arc::clone(&assert_pod);
        async move {
            let method = req.method().clone();
            let path = req.uri().path().to_string();
            match (method, path.as_str()) {
                (Method::GET, path) if path.starts_with("/api/v1/namespaces/space/pods/") => {
                    let body = serde_json::json!({
                        "kind": "Status",
                        "apiVersion": "v1",
                        "status": "Failure",
                        "reason": "NotFound",
                        "code": 404
                    });
                    Ok::<_, BoxError>(
                        Response::builder()
                            .status(StatusCode::NOT_FOUND)
                            .header("content-type", "application/json")
                            .body(Body::from(serde_json::to_vec(&body)?))?,
                    )
                }
                (Method::POST, "/api/v1/namespaces/space/pods") => {
                    let body = req.into_body().collect().await?.to_bytes();
                    let request_pod: serde_json::Value = serde_json::from_slice(&body)?;
                    assert_pod(&request_pod);
                    let pod_name = request_pod
                        .pointer("/metadata/name")
                        .and_then(serde_json::Value::as_str)
                        .ok_or_else(|| {
                            std::io::Error::other("created pod request is missing metadata.name")
                        })?
                        .to_string();
                    // The apiserver echoes the created labels, which pod tracking
                    // reads the activating client from.
                    let labels = request_pod
                        .pointer("/metadata/labels")
                        .cloned()
                        .unwrap_or_default();
                    captured_pod_creates
                        .lock()
                        .expect("capture mutex poisoned")
                        .push(request_pod);
                    let response_pod = serde_json::json!({
                        "apiVersion": "v1",
                        "kind": "Pod",
                        "metadata": {
                            "name": pod_name,
                            "namespace": "space",
                            "uid": format!("{pod_name}-uid"),
                            "labels": labels
                        },
                        "status": {
                            "phase": "Pending"
                        }
                    });
                    Ok::<_, BoxError>(
                        Response::builder()
                            .status(StatusCode::CREATED)
                            .header("content-type", "application/json")
                            .body(Body::from(serde_json::to_vec(&response_pod)?))?,
                    )
                }
                (method, path) => {
                    let body = serde_json::json!({
                        "kind": "Status",
                        "apiVersion": "v1",
                        "status": "Failure",
                        "message": format!("unexpected mock Kubernetes request: {method} {path}"),
                        "reason": "BadRequest",
                        "code": 400
                    });
                    Ok::<_, BoxError>(
                        Response::builder()
                            .status(StatusCode::BAD_REQUEST)
                            .header("content-type", "application/json")
                            .body(Body::from(serde_json::to_vec(&body)?))?,
                    )
                }
            }
        }
    });
    ClientBuilder::new(service, "space").build()
}

pub fn running_pod_kubernetes_client(
    captured_pod_creates: Arc<Mutex<Vec<serde_json::Value>>>,
    pod_ip: &'static str,
) -> Client {
    running_pod_kubernetes_client_with_create_barrier(
        captured_pod_creates,
        pod_ip,
        None,
        false,
        None,
    )
}

pub fn blocking_running_pod_kubernetes_client(
    captured_pod_creates: Arc<Mutex<Vec<serde_json::Value>>>,
    pod_ip: &'static str,
    request_started: Arc<Semaphore>,
    release_request: Arc<Semaphore>,
) -> Client {
    running_pod_kubernetes_client_with_create_barrier(
        captured_pod_creates,
        pod_ip,
        Some((request_started, release_request)),
        false,
        None,
    )
}

pub fn existing_then_created_running_pod_kubernetes_client(
    captured_pod_creates: Arc<Mutex<Vec<serde_json::Value>>>,
    existing_pod_name: &str,
) -> Client {
    let existing_pod = serde_json::json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {
            "name": existing_pod_name,
            "namespace": "space",
            "uid": format!("{existing_pod_name}-uid")
        },
        "status": {
            "phase": "Running",
            "podIP": "127.0.0.2",
            "podIPs": [{ "ip": "127.0.0.2" }]
        }
    });
    running_pod_kubernetes_client_with_create_barrier(
        captured_pod_creates,
        "127.0.0.1",
        None,
        false,
        Some(existing_pod),
    )
}

pub fn running_pod_kubernetes_client_with_create_barrier(
    captured_pod_creates: Arc<Mutex<Vec<serde_json::Value>>>,
    pod_ip: &'static str,
    create_barrier: Option<(Arc<Semaphore>, Arc<Semaphore>)>,
    retain_pod_after_delete: bool,
    initial_pod: Option<serde_json::Value>,
) -> Client {
    let created_pod = Arc::new(Mutex::new(initial_pod));
    let service = tower::service_fn(move |req: Request<Body>| {
        let captured_pod_creates = Arc::clone(&captured_pod_creates);
        let created_pod = Arc::clone(&created_pod);
        let create_barrier = create_barrier.clone();
        async move {
            let method = req.method().clone();
            let path = req.uri().path().to_string();
            match (method, path.as_str()) {
                (Method::GET, path) if path.starts_with("/api/v1/namespaces/space/pods/") => {
                    let pod = created_pod
                        .lock()
                        .expect("created pod mutex poisoned")
                        .clone();
                    if let Some(pod) = pod {
                        Ok::<_, BoxError>(
                            Response::builder()
                                .status(StatusCode::OK)
                                .header("content-type", "application/json")
                                .body(Body::from(serde_json::to_vec(&pod)?))?,
                        )
                    } else {
                        let body = serde_json::json!({
                            "kind": "Status",
                            "apiVersion": "v1",
                            "status": "Failure",
                            "reason": "NotFound",
                            "code": 404
                        });
                        Ok::<_, BoxError>(
                            Response::builder()
                                .status(StatusCode::NOT_FOUND)
                                .header("content-type", "application/json")
                                .body(Body::from(serde_json::to_vec(&body)?))?,
                        )
                    }
                }
                (Method::POST, "/api/v1/namespaces/space/pods") => {
                    if let Some((request_started, release_request)) = create_barrier {
                        request_started.add_permits(1);
                        release_request.acquire().await?.forget();
                    }
                    let body = req.into_body().collect().await?.to_bytes();
                    let request_pod: serde_json::Value = serde_json::from_slice(&body)?;
                    let pod_name = request_pod
                        .pointer("/metadata/name")
                        .and_then(serde_json::Value::as_str)
                        .ok_or_else(|| {
                            std::io::Error::other("created pod request is missing metadata.name")
                        })?
                        .to_string();
                    // The apiserver echoes the created labels, which pod tracking
                    // reads the activating client from.
                    let labels = request_pod
                        .pointer("/metadata/labels")
                        .cloned()
                        .unwrap_or_default();
                    captured_pod_creates
                        .lock()
                        .expect("capture mutex poisoned")
                        .push(request_pod);
                    let response_pod = serde_json::json!({
                        "apiVersion": "v1",
                        "kind": "Pod",
                        "metadata": {
                            "name": pod_name,
                            "namespace": "space",
                            "uid": format!("{pod_name}-uid"),
                            "labels": labels
                        },
                        "status": {
                            "phase": "Running",
                            "podIP": pod_ip,
                            "podIPs": [{ "ip": pod_ip }]
                        }
                    });
                    *created_pod.lock().expect("created pod mutex poisoned") =
                        Some(response_pod.clone());
                    Ok::<_, BoxError>(
                        Response::builder()
                            .status(StatusCode::CREATED)
                            .header("content-type", "application/json")
                            .body(Body::from(serde_json::to_vec(&response_pod)?))?,
                    )
                }
                (Method::DELETE, path) if path.starts_with("/api/v1/namespaces/space/pods/") => {
                    if !retain_pod_after_delete {
                        *created_pod.lock().expect("created pod mutex poisoned") = None;
                    }
                    let body = serde_json::json!({
                        "kind": "Status",
                        "apiVersion": "v1",
                        "status": "Success",
                        "code": 200
                    });
                    Ok::<_, BoxError>(
                        Response::builder()
                            .status(StatusCode::OK)
                            .header("content-type", "application/json")
                            .body(Body::from(serde_json::to_vec(&body)?))?,
                    )
                }
                (method, path) => {
                    let body = serde_json::json!({
                        "kind": "Status",
                        "apiVersion": "v1",
                        "status": "Failure",
                        "message": format!("unexpected mock Kubernetes request: {method} {path}"),
                        "reason": "BadRequest",
                        "code": 400
                    });
                    Ok::<_, BoxError>(
                        Response::builder()
                            .status(StatusCode::BAD_REQUEST)
                            .header("content-type", "application/json")
                            .body(Body::from(serde_json::to_vec(&body)?))?,
                    )
                }
            }
        }
    });
    ClientBuilder::new(service, "space").build()
}

pub fn deleted_pod_kubernetes_client(
    pod_name: &'static str,
    pod_uid: &'static str,
    delete_attempts: Arc<AtomicUsize>,
) -> Client {
    let service = tower::service_fn(move |req: Request<Body>| {
        let delete_attempts = Arc::clone(&delete_attempts);
        async move {
            let method = req.method().clone();
            let path = req.uri().path().to_string();
            let expected_path = format!("/api/v1/namespaces/space/pods/{pod_name}");
            match (method, path.as_str()) {
                (Method::DELETE, path) if path == expected_path => {
                    let body = req.into_body().collect().await?.to_bytes();
                    let delete: serde_json::Value = serde_json::from_slice(&body)?;
                    assert_eq!(
                        delete
                            .pointer("/preconditions/uid")
                            .and_then(|uid| uid.as_str()),
                        Some(pod_uid),
                        "suspend handoff must delete only the exact pod UID"
                    );
                    delete_attempts.fetch_add(1, Ordering::SeqCst);
                    let body = serde_json::json!({
                        "kind": "Status",
                        "apiVersion": "v1",
                        "status": "Success",
                        "code": 200
                    });
                    Ok::<_, BoxError>(
                        Response::builder()
                            .status(StatusCode::OK)
                            .header("content-type", "application/json")
                            .body(Body::from(serde_json::to_vec(&body)?))?,
                    )
                }
                (Method::GET, path) if path == expected_path => {
                    let body = serde_json::json!({
                        "kind": "Status",
                        "apiVersion": "v1",
                        "status": "Failure",
                        "message": format!("pods \"{pod_name}\" not found"),
                        "reason": "NotFound",
                        "code": 404
                    });
                    Ok::<_, BoxError>(
                        Response::builder()
                            .status(StatusCode::NOT_FOUND)
                            .header("content-type", "application/json")
                            .body(Body::from(serde_json::to_vec(&body)?))?,
                    )
                }
                (method, path) => {
                    let body = serde_json::json!({
                        "kind": "Status",
                        "apiVersion": "v1",
                        "status": "Failure",
                        "message": format!("unexpected mock Kubernetes request: {method} {path}"),
                        "reason": "BadRequest",
                        "code": 400
                    });
                    Ok::<_, BoxError>(
                        Response::builder()
                            .status(StatusCode::BAD_REQUEST)
                            .header("content-type", "application/json")
                            .body(Body::from(serde_json::to_vec(&body)?))?,
                    )
                }
            }
        }
    });
    ClientBuilder::new(service, "space").build()
}

pub fn substrate_with_unreachable_store() -> KubernetesSubstrate {
    substrate_with_store(Db::unreachable_for_tests())
}

pub fn substrate_with_store(pool: impl Into<Db>) -> KubernetesSubstrate {
    substrate_with_store_and_client(pool, inert_kubernetes_client())
}

pub fn substrate_with_store_and_client(pool: impl Into<Db>, client: Client) -> KubernetesSubstrate {
    substrate_with_store_client_and_proxy_port(pool, client, DEFAULT_SANDBOX_PROXY_PORT)
}

/// Cap the substrate's outer readiness wait and phase margin so controller
/// action tests that pass `DEFAULT_BLOCKING_WAIT_TIMEOUT` stay fast when
/// wake or restore joins a sealed or in-flight row.
pub fn set_ready_wait_budget(
    substrate: &mut KubernetesSubstrate,
    create_ready: Duration,
    phase_margin: Duration,
) {
    substrate.budgets.create_ready = create_ready;
    substrate.budgets.create_ready_phase_margin = phase_margin;
}

pub fn substrate_with_store_client_and_proxy_port(
    pool: impl Into<Db>,
    client: Client,
    sandbox_proxy_port: u16,
) -> KubernetesSubstrate {
    substrate_with_store_client_proxy_port_and_pod(pool, client, sandbox_proxy_port, None)
}

pub fn substrate_with_store_client_proxy_port_and_pod(
    pool: impl Into<Db>,
    client: Client,
    sandbox_proxy_port: u16,
    initial_pod: Option<Pod>,
) -> KubernetesSubstrate {
    substrate_with_store_client_proxy_port_pod_and_nodes(
        pool,
        client,
        sandbox_proxy_port,
        initial_pod,
        Vec::new(),
    )
}

pub fn substrate_with_store_client_proxy_port_pod_and_nodes(
    pool: impl Into<Db>,
    client: Client,
    sandbox_proxy_port: u16,
    initial_pod: Option<Pod>,
    nodes: Vec<Node>,
) -> KubernetesSubstrate {
    substrate_with_store_client_proxy_port_pods_and_nodes(
        pool,
        client,
        sandbox_proxy_port,
        initial_pod.into_iter().collect(),
        nodes,
    )
}

/// [`substrate_with_store_client_proxy_port_and_pod`] whose pod
/// reflectors start with every pod in `pods`, for a test that needs a
/// node's node-api pod and a sandbox pod on it at once. As there, the
/// reflectors are not fed afterwards: pods `client` later creates or
/// deletes reach the substrate only through its uncached reads.
pub fn substrate_with_store_client_proxy_port_and_pods(
    pool: impl Into<Db>,
    client: Client,
    sandbox_proxy_port: u16,
    pods: Vec<Pod>,
) -> KubernetesSubstrate {
    substrate_with_store_client_proxy_port_pods_and_nodes(
        pool,
        client,
        sandbox_proxy_port,
        pods,
        Vec::new(),
    )
}

/// [`substrate_with_store_and_client`] whose pod and Node reflectors start
/// warm with `pods` and `nodes`.
pub fn substrate_with_store_client_pods_and_nodes(
    pool: impl Into<Db>,
    client: Client,
    pods: Vec<Pod>,
    nodes: Vec<Node>,
) -> KubernetesSubstrate {
    substrate_with_store_client_proxy_port_pods_and_nodes(
        pool,
        client,
        DEFAULT_SANDBOX_PROXY_PORT,
        pods,
        nodes,
    )
}

pub fn substrate_with_store_client_proxy_port_pods_and_nodes(
    pool: impl Into<Db>,
    client: Client,
    sandbox_proxy_port: u16,
    pods: Vec<Pod>,
    nodes: Vec<Node>,
) -> KubernetesSubstrate {
    let (node_api_pod_store, mut node_api_pod_writer) = reflector::store::<Pod>();
    let (pod_store, pod_indexes, mut pod_writer) = sandbox_pod_view::sandbox_pod_cache();
    if !pods.is_empty() {
        use kube::runtime::watcher::Event;
        node_api_pod_writer.apply_watcher_event(&Event::Init);
        pod_writer.apply_watcher_event(&Event::Init);
        for pod in pods {
            node_api_pod_writer.apply_watcher_event(&Event::InitApply(pod.clone()));
            pod_writer.apply_watcher_event(&Event::InitApply(pod.into()));
        }
        node_api_pod_writer.apply_watcher_event(&Event::InitDone);
        pod_writer.apply_watcher_event(&Event::InitDone);
    }
    let (node_store, mut node_writer) = reflector::store::<Node>();
    node_writer.apply_watcher_event(&Event::Init);
    for node in nodes {
        node_writer.apply_watcher_event(&Event::InitApply(node));
    }
    node_writer.apply_watcher_event(&Event::InitDone);
    let caches = Arc::new(K8sCaches::for_test(node_api_pod_store, node_store, true));

    assemble_substrate(
        pool,
        client,
        sandbox_proxy_port,
        SandboxPodConfigValues::default(),
        caches,
        (pod_store, pod_indexes),
    )
}

pub async fn sandbox_record(
    pool: &(impl Clone + Into<Db>),
    sandbox_id: SandboxId,
) -> Result<pplx_space_sandbox_store::debug_reads::SandboxDebugRecord, BoxError> {
    let db: Db = pool.clone().into();
    pplx_space_sandbox_store::debug_reads::record(&db, sandbox_id)
        .await?
        .ok_or_else(|| format!("sandbox {sandbox_id} has no row").into())
}

pub async fn sandbox_lifecycle(
    pool: &(impl Clone + Into<Db>),
    sandbox_id: SandboxId,
) -> Result<String, BoxError> {
    let db: Db = pool.clone().into();
    Ok(pplx_space_sandbox_store::get(&db, sandbox_id)
        .await?
        .ok_or_else(|| format!("sandbox {sandbox_id} has no row"))?
        .lifecycle)
}

pub async fn execution_rows(
    pool: &(impl Clone + Into<Db>),
    sandbox_id: SandboxId,
) -> Result<Vec<pplx_space_sandbox_store::debug_reads::ExecutionRow>, BoxError> {
    let db: Db = pool.clone().into();
    Ok(pplx_space_sandbox_store::debug_reads::executions(&db, sandbox_id).await?)
}

pub async fn active_execution_row(
    pool: &(impl Clone + Into<Db>),
    sandbox_id: SandboxId,
) -> Result<pplx_space_sandbox_store::debug_reads::ExecutionRow, BoxError> {
    execution_rows(pool, sandbox_id)
        .await?
        .into_iter()
        .find(|execution| execution.active)
        .ok_or_else(|| format!("sandbox {sandbox_id} has no active execution").into())
}

/// The sandbox's `restore_lease_token`, read under its row lock in a
/// transaction of its own.
pub async fn restore_lease_token(
    pool: &(impl Clone + Into<Db>),
    sandbox_id: SandboxId,
) -> Result<Option<Uuid>, BoxError> {
    let db: Db = pool.clone().into();
    let mut tx = db.begin().await?;
    let token =
        pplx_space_sandbox_store::restore_lease::lock_restore_lease_token(&mut tx, sandbox_id)
            .await?
            .ok_or_else(|| format!("sandbox {sandbox_id} has no row"))?;
    tx.commit().await?;
    Ok(token)
}

pub async fn active_execution_count(
    pool: &(impl Clone + Into<Db>),
    sandbox_id: SandboxId,
) -> Result<usize, BoxError> {
    Ok(execution_rows(pool, sandbox_id)
        .await?
        .iter()
        .filter(|execution| execution.active)
        .count())
}

pub async fn executions_by_generation(
    pool: &(impl Clone + Into<Db>),
    sandbox_id: SandboxId,
) -> Result<Vec<pplx_space_sandbox_store::debug_reads::ExecutionRow>, BoxError> {
    let mut executions = execution_rows(pool, sandbox_id).await?;
    executions.sort_by_key(|execution| execution.generation);
    Ok(executions)
}

/// Record `node_id` as the node the sandbox landed on (its active node),
/// stamping its placement clock; fails when the row didn't take it.
pub async fn place_test_sandbox(
    pool: &(impl Clone + Into<Db>),
    sandbox_id: SandboxId,
    node_id: NodeId,
) -> Result<(), BoxError> {
    let db: Db = pool.clone().into();
    pplx_space_sandbox_store::create::record_created_placement(&db, sandbox_id, node_id).await?;
    let placed = pplx_space_sandbox_store::get(&db, sandbox_id)
        .await?
        .and_then(|record| record.active_node_id);
    if placed != Some(node_id) {
        return Err(format!("sandbox {sandbox_id} did not take node {node_id}").into());
    }
    Ok(())
}

/// Register a Kubernetes worker node named `name` at `address` in
/// `state`, its `nodes` and `node_k8s` rows, as the node inventory sync
/// (the node's lifecycle owner) does. Fails when it changed no row.
pub async fn register_test_k8s_node(
    pool: &(impl Clone + Into<Db>),
    node_id: NodeId,
    name: &str,
    address: &str,
    state: &str,
) -> Result<(), BoxError> {
    let db: Db = pool.clone().into();
    let uid = format!("{name}-uid");
    let mut tx = db.begin().await?;
    let changed = pplx_space_node_registration_store::register_k8s_node(
        &mut tx,
        pplx_space_node_registration_store::K8sNodeRegistration {
            node_id,
            name,
            uid: &uid,
            role: SpaceNodeRole::Worker,
            address: Some(address),
            state,
            manage_state: true,
            instance_id: None,
        },
        |_| {},
    )
    .await?;
    tx.commit().await?;
    if !changed {
        return Err(format!("node {node_id} registration wrote nothing").into());
    }
    Ok(())
}

/// Register a Kubernetes worker node at `address` in `state`, named
/// `worker-<node id>` ([`register_test_k8s_node`]), for a test that
/// names no Kubernetes node.
pub async fn register_test_worker_node(
    pool: &(impl Clone + Into<Db>),
    node_id: NodeId,
    address: &str,
    state: &str,
) -> Result<(), BoxError> {
    register_test_k8s_node(pool, node_id, &format!("worker-{node_id}"), address, state).await
}

/// Stamp `stamp`'s lifecycle onto the sandbox, failing when the row's
/// lifecycle refused it.
pub async fn stamp_test_lifecycle(
    pool: &(impl Clone + Into<Db>),
    sandbox_id: SandboxId,
    stamp: pplx_space_sandbox_store::action_stamp::ActionStamp,
) -> Result<(), BoxError> {
    let db: Db = pool.clone().into();
    if !pplx_space_sandbox_store::action_stamp::stamp_action_lifecycle(&db, sandbox_id, stamp)
        .await?
    {
        return Err(format!("sandbox {sandbox_id} refused the {stamp:?} stamp").into());
    }
    Ok(())
}

/// A delete's teardown in the caller's open transaction `tx`: the row
/// goes `deleting` and unplaced, and with `retire_execution` its active
/// execution is retired as `terminated`.
pub async fn tear_down_for_delete(
    tx: &mut Tx<'_>,
    sandbox_id: SandboxId,
    retire_execution: bool,
) -> Result<(), BoxError> {
    pplx_space_sandbox_store::delete::mark_deleting(&mut *tx, sandbox_id).await?;
    if !pplx_space_sandbox_store::pod_tracking::unplace_after_pod_teardown_preserving_placement_clock(
        &mut *tx, sandbox_id,
    )
    .await?
    {
        return Err(format!("sandbox {sandbox_id} refused to unplace").into());
    }
    if retire_execution
        && !pplx_space_sandbox_store::k8s_executions::retire::finish_active(
            &mut *tx,
            sandbox_id,
            "terminated",
        )
        .await?
    {
        return Err(format!("sandbox {sandbox_id} has no execution to retire").into());
    }
    Ok(())
}

/// Insert the sandbox's active `creating` execution claim at `generation`.
pub async fn insert_creating_execution(
    pool: &(impl Clone + Into<Db>),
    sandbox_id: SandboxId,
    generation: i64,
    pod_name: &str,
) -> Result<(), BoxError> {
    let db: Db = pool.clone().into();
    pplx_space_sandbox_store::k8s_executions::claim::insert_creating_claim(
        &db, sandbox_id, generation, pod_name, "space",
    )
    .await?
    .ok_or_else(|| {
        format!(
            "sandbox {sandbox_id} refused the creating claim at {generation} (an active execution, the generation or the pod name is taken)"
        )
    })?;
    Ok(())
}

/// Record `pod_uid` and `pod_ip` on the sandbox's active execution at
/// `generation`, as a create does once its pod exists: `created` with a
/// UID alone, `running` once it has an IP. Fails when no row took it.
pub async fn record_test_pod(
    pool: &(impl Clone + Into<Db>),
    sandbox_id: SandboxId,
    generation: i64,
    pod_uid: Option<&str>,
    pod_ip: Option<&str>,
) -> Result<(), BoxError> {
    let db: Db = pool.clone().into();
    if !pplx_space_sandbox_store::k8s_executions::materialize::record_pod_metadata(
        &db, sandbox_id, generation, pod_uid, pod_ip,
    )
    .await?
    {
        return Err(format!("sandbox {sandbox_id} refused the pod at {generation}").into());
    }
    Ok(())
}

/// Insert the sandbox's active execution at `generation` as a creating
/// claim and record its pod ([`record_test_pod`]).
pub async fn insert_materialized_execution(
    pool: &(impl Clone + Into<Db>),
    sandbox_id: SandboxId,
    generation: i64,
    pod_name: &str,
    pod_uid: Option<&str>,
    pod_ip: Option<&str>,
) -> Result<(), BoxError> {
    insert_creating_execution(pool, sandbox_id, generation, pod_name).await?;
    record_test_pod(pool, sandbox_id, generation, pod_uid, pod_ip).await
}

/// Register the full snapshot `snapshot_id`, in `state` and timestamped
/// now, that a suspend of the sandbox on `source_node_id` uploads to
/// `storage_uri` for its `artifact_id`.
pub async fn insert_suspend_snapshot(
    pool: &(impl Clone + Into<Db>),
    sandbox_id: SandboxId,
    snapshot_id: SnapshotId,
    storage_uri: &str,
    artifact_id: Uuid,
    state: pplx_space_snapshot_model::SnapshotState,
    source_node_id: Option<NodeId>,
) -> Result<(), BoxError> {
    let db: Db = pool.clone().into();
    let snapshot = pplx_space_snapshot_store::NewSnapshot::new(
        snapshot_id,
        sandbox_id,
        pplx_space_snapshot_model::SnapshotKind::Full,
        state,
        OrgId::from_uuid(Uuid::from_u128(1)),
        pplx_space_artifact_model::ExactStorageUri::parse(storage_uri)?,
    )
    .with_source_node_id(source_node_id)
    .with_artifact(pplx_space_snapshot_store::SnapshotArtifact::new(
        Some(LocalArtifactId::from_uuid(artifact_id)),
        ArtifactKind::Full,
        ArtifactOrigin::Suspend,
        None,
    )?);
    let mut tx = db.begin().await?;
    let (_, outcome) = pplx_space_snapshot_store::insert(&mut tx, &snapshot).await?;
    tx.commit().await?;
    if outcome != pplx_space_snapshot_store::InsertOutcome::Created {
        return Err(format!("snapshot {snapshot_id} was already registered").into());
    }
    Ok(())
}

/// Lease the restore of the caller's seeded `suspended` sandbox row to
/// another request, and spawn the "owner": a task that completes the
/// restore out-of-band (routable execution + `started` flip) while the
/// caller under test waits. Seed the row with
/// `pplx_space_sandbox_test_fixtures::insert_unplaced_k8s_sandbox`, which
/// this module can't call.
pub async fn seed_leased_restore_with_completer(
    pool: &(impl Clone + Into<Db>),
    sandbox_id: SandboxId,
    lifecycle: SandboxLifecycle,
) -> Result<tokio::task::JoinHandle<Result<(), BoxError>>, BoxError> {
    seed_leased_restore_with_delayed_completer(
        pool,
        sandbox_id,
        lifecycle,
        Duration::from_secs(120),
        Duration::from_millis(250),
    )
    .await
}

pub async fn seed_leased_restore_with_delayed_completer(
    pool: &(impl Clone + Into<Db>),
    sandbox_id: SandboxId,
    lifecycle: SandboxLifecycle,
    lease_duration: Duration,
    completion_delay: Duration,
) -> Result<tokio::task::JoinHandle<Result<(), BoxError>>, BoxError> {
    let db: Db = pool.clone().into();
    if lifecycle != SandboxLifecycle::Restoring {
        return Err(format!("a leased restore is restoring, not {lifecycle:?}").into());
    }
    if lease_duration.subsec_nanos() != 0 {
        return Err(format!("a restore claim leases whole seconds, not {lease_duration:?}").into());
    }
    let restore_lease_token =
        claim_test_user_restore(&db, sandbox_id, i64::try_from(lease_duration.as_secs())?).await?;
    let completer_pool = db.clone();
    Ok(tokio::spawn(async move {
        tokio::time::sleep(completion_delay).await;
        complete_test_restore(&completer_pool, sandbox_id, restore_lease_token).await
    }))
}

/// Claim the user restore of the `suspended` sandbox (`restoring`, with a
/// restore lease of `lease_ttl_secs`), and return the lease's token.
pub async fn claim_test_user_restore(
    pool: &(impl Clone + Into<Db>),
    sandbox_id: SandboxId,
    lease_ttl_secs: i64,
) -> Result<Uuid, BoxError> {
    let db: Db = pool.clone().into();
    let restore_lease_token = Uuid::now_v7();
    pplx_space_sandbox_store::restore_lease::claim_user_restore(
        &db,
        sandbox_id,
        lease_ttl_secs,
        restore_lease_token,
        0,
        None,
    )
    .await?
    .ok_or_else(|| format!("sandbox {sandbox_id} refused the restore claim"))?;
    Ok(restore_lease_token)
}

/// The restore owner holding `restore_lease_token` finishes: its
/// generation-2 pod `space-sbx-owner-g2` runs and the sandbox commits
/// `started`.
pub async fn complete_test_restore(
    pool: &(impl Clone + Into<Db>),
    sandbox_id: SandboxId,
    restore_lease_token: Uuid,
) -> Result<(), BoxError> {
    let db: Db = pool.clone().into();
    insert_materialized_execution(
        &db,
        sandbox_id,
        2,
        "space-sbx-owner-g2",
        None,
        Some("127.0.0.1"),
    )
    .await?;
    if !pplx_space_sandbox_store::restore_lease::complete_owned_user_restore(
        &db,
        sandbox_id,
        restore_lease_token,
    )
    .await?
    {
        return Err(format!("sandbox {sandbox_id} refused the restore completion").into());
    }
    Ok(())
}

/// Another request restores the `suspended` or markerless `restoring`
/// sandbox to completion: it takes the restore lease
/// ([`claim_test_user_restore`], or the markerless re-drive's lease) and
/// finishes ([`complete_test_restore`]).
pub async fn publish_completed_restore(
    pool: &(impl Clone + Into<Db>),
    sandbox_id: SandboxId,
) -> Result<(), BoxError> {
    let db: Db = pool.clone().into();
    let restore_lease_token =
        if sandbox_lifecycle(&db, sandbox_id).await? == SandboxLifecycle::Restoring.as_str() {
            let restore_lease_token = Uuid::now_v7();
            pplx_space_sandbox_store::restore_lease::claim_markerless_restoring_lease(
                &db,
                sandbox_id,
                120,
                restore_lease_token,
                0,
            )
            .await?
            .ok_or_else(|| format!("sandbox {sandbox_id} refused the restore lease"))?;
            restore_lease_token
        } else {
            claim_test_user_restore(&db, sandbox_id, 120).await?
        };
    complete_test_restore(&db, sandbox_id, restore_lease_token).await
}

/// The substrate's task tracker, which its detached work (a restore leader,
/// a coalesced wake run) joins, so a test can wait for that work to end.
pub fn task_tracker(substrate: &KubernetesSubstrate) -> TaskTracker {
    substrate.task_tracker.clone()
}

/// A user restore of `sandbox_id` to `target`, charged with `charge`: the
/// restore path's `RestoreIntent::user` with an explicit wake target.
pub async fn restore_for_user(
    substrate: &KubernetesSubstrate,
    metric_identity: SandboxApiMetricIdentity,
    sandbox_id: SandboxId,
    options: ActivationOptions,
    charge: pplx_space_substrate::RecoveryCharge,
    target: SandboxLifecycle,
) -> Result<ActivationCompletion, SubstrateError> {
    substrate
        .restore_execution_inner(
            metric_identity,
            sandbox_id,
            options,
            RestoreIntent::user(charge, WakeTarget::Explicit(target)),
        )
        .await
        .map(|outcome| outcome.completion)
}

/// A wake of `sandbox` that records `activity`, as the access paths run it.
pub async fn wake_with_activity(
    substrate: &KubernetesSubstrate,
    sandbox: &Sandbox,
    timeout: Duration,
    metric_identity: SandboxApiMetricIdentity,
    charge: pplx_space_substrate::RecoveryCharge,
    activity: Option<ExecutionActivityKind>,
) -> Result<ExecutionActivation, SubstrateError> {
    substrate
        .wake_execution_with_metric_identity_and_activity(
            sandbox,
            timeout,
            metric_identity,
            charge,
            activity,
        )
        .await
}

pub fn substrate_with_failed_pod_creates(
    pool: impl Into<Db>,
) -> (KubernetesSubstrate, Arc<AtomicUsize>) {
    let request_count = Arc::new(AtomicUsize::new(0));
    let client = blocking_failed_pod_create_kubernetes_client(
        Arc::clone(&request_count),
        Arc::new(Semaphore::new(0)),
        Arc::new(Semaphore::new(1)),
    );
    (substrate_with_store_and_client(pool, client), request_count)
}

pub fn test_sandbox_with_lifecycle(lifecycle: &str) -> Sandbox {
    Sandbox {
        id: SandboxId::from_uuid(Uuid::nil()),
        name: None,
        user_id: UserId::from_uuid(Uuid::nil()),
        user_email: None,
        org_id: OrgId::from_uuid(Uuid::nil()),
        owner_source: SandboxOwnerSource::Local,
        upstream_issuer: None,
        upstream_org_id: None,
        upstream_subject_id: None,
        managed_by: "k8s".to_string(),
        lifecycle: lifecycle.to_string(),
        placement: "on_node".to_string(),
        active_node_id: None,
        active_node_name: None,
        active_node_role: None,
        active_node_address: None,
        active_node_managed_by: None,
        active_execution_generation: None,
        active_pod_uid: None,
        active_activation_attempt_id: None,
        ecw_credential_epoch: pplx_space_sandbox_model::EcwCredentialEpoch::new(1)
            .expect("credential epoch is valid"),
        target_node_id: None,
        placement_changed_at: None,
        template_id: Some("seed".to_string()),
        content_hash: None,
        release_tags: Vec::new(),
        vcpu: None,
        memory_mib: None,
        disk_mib: None,
        disk_io_max_operations_per_sec: 1_000,
        disk_io_max_bandwidth_mib_per_sec: 100,
        env: BTreeMap::new(),
        metadata: BTreeMap::new(),
        auto_lifecycle: pplx_space_auto_lifecycle::AutoLifecyclePolicy::disabled(),
        auto_lifecycle_state: pplx_space_auto_lifecycle::AutoLifecycleRuntimeState::default(),
        network_policy: Some(pplx_space_net_common::NetworkPolicyV1::default()),
        network_policy_generation: 1,
        template_network_policy: None,
        template_network_policy_generation: None,
        snapshots_enabled_desired: false,
        command_ready_pending: false,
        volume_encryption: false,
        next_auto_event_at: None,
        last_used_at: None,
        last_access_at: None,
        last_command_at: None,
        created_at: time::OffsetDateTime::UNIX_EPOCH,
        updated_at: time::OffsetDateTime::UNIX_EPOCH,
        activating_client_id: None,
    }
}

/// The row's `placement_changed_at`, exactly.
pub async fn placement_changed_at(
    pool: &(impl Clone + Into<Db>),
    sandbox_id: SandboxId,
) -> OffsetDateTime {
    sandbox_record(pool, sandbox_id)
        .await
        .expect("placement clock must be queryable")
        .placement_changed_at
        .expect("placement clock must be queryable")
}

// ── Scripted Kubernetes apiserver ───────────────────────────────────────────

#[derive(Debug, Clone)]
pub struct KubeRequest {
    pub method: Method,
    pub path: String,
    /// The query string, when the request has one.
    pub query: Option<String>,
    pub body: Option<serde_json::Value>,
}

pub enum KubeReply {
    Json(StatusCode, serde_json::Value),
    /// A watch that sends these `{"type": ..., "object": ...}` events, then
    /// ends.
    WatchEvents(Vec<serde_json::Value>),
    /// An HTTP 200 watch stream that stays open and yields newline-delimited
    /// watch frames as the test sends them, ending when the sender drops.
    WatchStream(tokio::sync::mpsc::UnboundedReceiver<serde_json::Value>),
    /// Never answer, for callers that bound the read with their own budget.
    Hang,
}

pub type KubeLog = Arc<Mutex<Vec<KubeRequest>>>;

/// A kube client whose every request is recorded and answered by `reply`.
pub fn scripted_kube_client(
    reply: impl Fn(&KubeRequest) -> KubeReply + Send + Sync + 'static,
) -> (Client, KubeLog) {
    scripted_kube_client_async(move |request| std::future::ready(reply(&request)))
}

/// [`scripted_kube_client`] for replies that must first observe or change
/// other test state, such as the database, at the moment a request arrives.
pub fn scripted_kube_client_async<F, Fut>(reply: F) -> (Client, KubeLog)
where
    F: Fn(KubeRequest) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = KubeReply> + Send + 'static,
{
    let log: KubeLog = Arc::default();
    let reply = Arc::new(reply);
    let service_log = Arc::clone(&log);
    let service = tower::service_fn(move |req: http::Request<KubeBody>| {
        let log = Arc::clone(&service_log);
        let reply = Arc::clone(&reply);
        async move {
            let method = req.method().clone();
            let path = req.uri().path().to_string();
            let query = req.uri().query().map(str::to_owned);
            let bytes = req.into_body().collect().await?.to_bytes();
            let body = (!bytes.is_empty())
                .then(|| serde_json::from_slice(&bytes))
                .transpose()?;
            let request = KubeRequest {
                method,
                path,
                query,
                body,
            };
            log.lock()
                .expect("kube log mutex poisoned")
                .push(request.clone());
            let once_body = |bytes: Vec<u8>| {
                http_body_util::Full::new(Bytes::from(bytes))
                    .map_err(|never: Infallible| -> BoxError { match never {} })
                    .boxed_unsync()
            };
            match reply(request).await {
                KubeReply::Json(status, body) => Ok::<_, BoxError>(
                    http::Response::builder()
                        .status(status)
                        .header("content-type", "application/json")
                        .body(once_body(serde_json::to_vec(&body)?))?,
                ),
                KubeReply::WatchEvents(events) => {
                    let mut lines = Vec::new();
                    for event in &events {
                        serde_json::to_writer(&mut lines, event)?;
                        lines.push(b'\n');
                    }
                    Ok(http::Response::builder()
                        .status(StatusCode::OK)
                        .header("content-type", "application/json")
                        .body(once_body(lines))?)
                }
                KubeReply::WatchStream(rx) => {
                    let stream = futures_util::stream::unfold(rx, |mut rx| async move {
                        let event = rx.recv().await?;
                        let frame = serde_json::to_vec(&event)
                            .map(|mut line| {
                                line.push(b'\n');
                                Frame::data(Bytes::from(line))
                            })
                            .map_err(Into::<BoxError>::into);
                        Some((frame, rx))
                    });
                    Ok(http::Response::builder()
                        .status(StatusCode::OK)
                        .header("content-type", "application/json")
                        .body(http_body_util::StreamBody::new(stream).boxed_unsync())?)
                }
                KubeReply::Hang => std::future::pending().await,
            }
        }
    });
    (ClientBuilder::new(service, "space").build(), log)
}

pub fn kube_status(code: StatusCode, reason: &str) -> KubeReply {
    KubeReply::Json(
        code,
        serde_json::json!({
            "kind": "Status",
            "apiVersion": "v1",
            "status": if code.is_success() { "Success" } else { "Failure" },
            "message": reason,
            "reason": reason,
            "code": code.as_u16(),
        }),
    )
}

pub fn pod_reply(pod: &Pod) -> KubeReply {
    KubeReply::Json(
        StatusCode::OK,
        serde_json::to_value(pod).expect("pod serializes"),
    )
}

pub fn pod_path(pod_name: &str) -> String {
    format!("/api/v1/namespaces/space/pods/{pod_name}")
}

pub fn requests_matching(log: &KubeLog, method: &Method) -> Vec<KubeRequest> {
    log.lock()
        .expect("kube log mutex poisoned")
        .iter()
        .filter(|request| request.method == *method)
        .cloned()
        .collect()
}

/// Decoded `fieldSelector` values from a Kubernetes query string.
pub fn query_field_selectors(query: Option<&str>) -> Vec<String> {
    query
        .unwrap_or_default()
        .split('&')
        .filter(|pair| !pair.is_empty())
        .filter_map(|pair| {
            let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
            let key = percent_encoding::percent_decode_str(key).decode_utf8_lossy();
            (key == "fieldSelector").then(|| {
                percent_encoding::percent_decode_str(value)
                    .decode_utf8_lossy()
                    .into_owned()
            })
        })
        .collect()
}

/// A sandbox pod stamped with the identity annotations the create path writes.
pub fn sandbox_pod(
    pod_name: &str,
    pod_uid: &str,
    sandbox_id: SandboxId,
    generation: i64,
    phase: &str,
    pod_ip: Option<&str>,
) -> Pod {
    use k8s_openapi::api::core::v1::{PodSpec, PodStatus};
    Pod {
        metadata: kube::api::ObjectMeta {
            name: Some(pod_name.to_string()),
            namespace: Some("space".to_string()),
            uid: Some(pod_uid.to_string()),
            annotations: Some(BTreeMap::from([
                (SANDBOX_ID_ANNOTATION.to_string(), sandbox_id.to_string()),
                (
                    SANDBOX_EXECUTION_GENERATION_ANNOTATION.to_string(),
                    generation.to_string(),
                ),
            ])),
            ..Default::default()
        },
        spec: Some(PodSpec {
            node_name: Some(WORKER_NODE.to_string()),
            ..Default::default()
        }),
        status: Some(PodStatus {
            phase: Some(phase.to_string()),
            pod_ip: pod_ip.map(str::to_string),
            ..Default::default()
        }),
    }
}

pub mod slot_headroom {
    use super::*;
    use std::sync::Arc;

    use k8s_openapi::api::core::v1::{Node, Pod};
    use kube::runtime::reflector;

    /// A substrate whose caches hold `nodes` and `pods`, warm or cold as asked.
    /// Every read under test is a cache read, so its store never dials.
    pub fn substrate_with_caches(
        nodes: &[Arc<Node>],
        pods: &[Arc<Pod>],
        nodes_ready: bool,
        pods_ready: bool,
    ) -> KubernetesSubstrate {
        let mut substrate = seeded_substrate(
            Db::unreachable_for_tests(),
            inert_kubernetes_client(),
            DEFAULT_SANDBOX_PROXY_PORT,
            pods.iter().map(|pod| (**pod).clone()).collect(),
            nodes.iter().map(|node| (**node).clone()).collect(),
        );
        if !nodes_ready {
            let (node_api_pods, _) = reflector::store::<Pod>();
            let (nodes, _) = reflector::store::<Node>();
            substrate.k8s.caches = Arc::new(K8sCaches::for_test(node_api_pods, nodes, false));
        }
        if !pods_ready {
            substrate.pod_reflector_ready = ReflectorReady::new();
        }
        substrate
    }

    pub fn worker(name: &str, slots: Option<u64>) -> Arc<Node> {
        let labels = SandboxPodConfigValues::default()
            .base_node_selector()
            .into_labels();
        node_with_network_slots(name, labels, slots, None, true, false)
    }

    pub fn running(name: &str, node: &str) -> Arc<Pod> {
        sandbox_pod_on_node(name, node, 1, "Running")
    }
}

pub mod pooled_adoption {
    use super::*;

    use axum::http::StatusCode;
    use pplx_space_k8s_ids::PodUid;
    use pplx_space_net_common::NetworkPolicyV1;
    use pplx_space_sbx_mgr_client::proto as sbx;

    use super::adapter_characterization_tests::*;

    use pplx_space_substrate::{PooledExecutionClaim, PooledExecutionClaimRequest};
    pub const POOLED_POD_NAME: &str = "space-sbx-pooled-g1";

    pub const POOLED_POD_UID: &str = "pooled-pod-uid";

    pub const UPDATE: &str = "WorkerApi/UpdateSandbox";

    pub const SET_NETWORK_POLICY: &str = "WorkerApi/SetSandboxNetworkPolicy";

    pub const SET_AUTO_LIFECYCLE: &str = "WorkerApi/SetSandboxAutoLifecyclePolicy";

    pub const WAKE: &str = "WorkerApiInternal/WakeSandbox";

    /// The per-sandbox setup steps, in the order adoption applies them.
    pub const SETUP_STEPS: [&str; 3] = [UPDATE, SET_NETWORK_POLICY, SET_AUTO_LIFECYCLE];

    /// The status the node-api client returns when its own budget for `command`
    /// runs out.
    pub fn client_deadline(command: &str) -> tonic::Status {
        tonic::Status::deadline_exceeded(format!(
            "worker-node-api/{command} deadline exceeded while running RPC"
        ))
    }

    pub struct PooledInputs {
        pub create: CreateInputs,
        pub claim: PooledExecutionClaim,
        /// The claim request's override, at the request's generation.
        pub network_policy_override: Option<NetworkPolicyV1>,
        /// The generation of the claim request's template policy.
        pub template_network_policy_generation: u64,
    }

    impl PooledInputs {
        // Each call mints a fresh claim and slot, so there is no one default.
        #[allow(clippy::new_without_default)]
        pub fn new() -> Self {
            let mut create = CreateInputs::new();
            create
                .env
                .insert("SANDBOX_TYPE".to_string(), "example".to_string());
            Self {
                create,
                claim: PooledExecutionClaim {
                    claim_id: Uuid::now_v7(),
                    pool_slot_id: Some(Uuid::now_v7()),
                    sandbox_id: SandboxId::new(),
                    content_hash: "sha256:seed".to_string(),
                    template_release_id: None,
                    pod_name: POOLED_POD_NAME.to_string(),
                    pod_uid: Some(PodUid::parse(POOLED_POD_UID).expect("static pod uid parses")),
                    execution_generation: 1,
                    pod_ip: "127.0.0.1".to_string(),
                    vcpu: None,
                    memory_mib: None,
                    disk_mib: None,
                    disk_io_limits: Default::default(),
                    active_node_id: None,
                    route_identity: None,
                },
                network_policy_override: None,
                template_network_policy_generation: 7,
            }
        }

        pub fn request(&self) -> PooledExecutionClaimRequest<'_> {
            PooledExecutionClaimRequest {
                metric_identity: SandboxApiMetricIdentity::native("create"),
                actor: &self.create.actor,
                template: self.create.template.as_str(),
                content_hash: Some("sha256:seed"),
                template_release_id: None,
                runtime: "fc",
                vcpu: None,
                memory_mib: None,
                env: &self.create.env,
                auto_lifecycle: &self.create.auto_lifecycle,
                network_policy_override: self.network_policy_override.as_ref(),
                network_policy_generation: 3,
                template_network_policy: &self.create.template_policy,
                template_network_policy_generation: self.template_network_policy_generation,
                volume_encryption: false,
                client_id: None,
            }
        }

        /// The route-adoption Wake acknowledgement for this claim: its slot's
        /// route identity, optionally carrying the worker's node id.
        pub fn route_adoption_ack<R: From<Bytes>>(&self, current_node_id: Option<&str>) -> R {
            let claim = &self.claim;
            message(&sbx::WakeResponse {
                sandbox_id: claim.sandbox_id.to_string(),
                transition: sbx::WakeTransition::Noop as i32,
                route_identity: Some(sbx::SpaceApiRouteIdentity {
                    sandbox_id: None,
                    route_generation: Some(1),
                    current_node_id: current_node_id.map(str::to_string),
                    execution_generation: Some(1),
                    pod_uid: Some(POOLED_POD_UID.to_string()),
                    activation_attempt_id: claim.pool_slot_id.map(|id| id.to_string()),
                    substrate_kind: sbx::SandboxSubstrateKind::Kubernetes as i32,
                }),
                effective_shape: None,
            })
        }

        /// Every setup step accepted, and the route-adoption Wake acknowledged
        /// with the worker's node id.
        pub fn accepted<R: From<Bytes>>(&self) -> Vec<(&'static str, R)> {
            vec![
                (UPDATE, message(&sbx::UpdateResponse::default())),
                (
                    SET_NETWORK_POLICY,
                    network_policy_confirmed(&self.create.template_policy),
                ),
                (
                    SET_AUTO_LIFECYCLE,
                    message(&sbx::SetAutoLifecyclePolicyResponse::default()),
                ),
                (
                    WAKE,
                    self.route_adoption_ack(Some(&Uuid::now_v7().to_string())),
                ),
            ]
        }
    }

    /// A reply carrying `reply` encoded, as the scripted node-api double's
    /// `ScriptedReply::message` encodes it; `R` is that reply type, which this
    /// module doesn't name.
    fn message<R: From<Bytes>>(reply: &impl prost::Message) -> R {
        R::from(Bytes::from(reply.encode_to_vec()))
    }

    pub fn network_policy_confirmed<R: From<Bytes>>(policy: &NetworkPolicyV1) -> R {
        network_policy_installed(policy, "")
    }

    /// A confirmed policy update whose gateway reports `applied_policy_ref`
    /// installed.
    pub fn network_policy_installed<R: From<Bytes>>(
        policy: &NetworkPolicyV1,
        applied_policy_ref: &str,
    ) -> R {
        message(&sbx::SetNetworkPolicyResponse {
            effective_policy: Some(pplx_space_net_common::proto::NetworkPolicyV1::from(policy)),
            applied_policy_ref: applied_policy_ref.to_string(),
            ..Default::default()
        })
    }

    /// Have `substrate` build and send policy references for every cluster
    /// policy, as `SPACE_EMIT_GUARDED_CLUSTER_POLICY_WRITES` does.
    pub fn emit_policy_refs(substrate: &mut KubernetesSubstrate) {
        substrate.k8s.guarded_cluster_policy_writes =
            pplx_space_policy_authority::GuardedClusterPolicyWrites::Emit;
    }

    /// Replace the scripted reply for `method`.
    pub fn with_reply<R>(
        mut replies: Vec<(&'static str, R)>,
        method: &'static str,
        reply: R,
    ) -> Vec<(&'static str, R)> {
        replies.retain(|(scripted, _)| *scripted != method);
        replies.push((method, reply));
        replies
    }

    /// The claimed warm-pool execution row as the pool claim binds it: generation
    /// 1, `running` on [`WORKER_NODE`], routed by `route_activation_id` (the pool
    /// slot id). `None` seeds the same execution with no route, as a create's
    /// claim records it until an activation initializes one: the legacy route
    /// the adoption adopts. The caller seeds the `started` sandbox row first,
    /// with `pplx_space_sandbox_test_fixtures::insert_unplaced_k8s_sandbox`.
    pub async fn insert_claimed_pool_execution(
        pool: &(impl Clone + Into<Db>),
        claim: &PooledExecutionClaim,
        route_activation_id: Option<Uuid>,
    ) -> TestResult {
        let db: Db = pool.clone().into();
        let Some(route_activation_id) = route_activation_id else {
            return insert_execution(
                &db,
                claim.sandbox_id,
                ExecutionSeed {
                    pod_ip: Some(&claim.pod_ip),
                    ..ExecutionSeed::running(&claim.pod_name, POOLED_POD_UID)
                },
            )
            .await;
        };
        let mut tx = db.begin().await?;
        pplx_space_sandbox_store::k8s_executions::pool_claim::insert_first_generation(
            &mut tx,
            claim.sandbox_id,
            &pplx_space_cluster_pool::ClaimedSlotBindSource {
                pod_name: claim.pod_name.clone(),
                pod_namespace: "space".to_string(),
                pod_uid: Some(POOLED_POD_UID.to_string()),
                pod_ip: Some(claim.pod_ip.clone()),
                k8s_node_name: Some(WORKER_NODE.to_string()),
            },
            route_activation_id,
        )
        .await?;
        tx.commit().await?;
        Ok(())
    }

    /// Started adoption leaves the route-adoption Wake to the worker's own
    /// identity echo, so only the setup steps are scripted.
    pub fn started_setup<R: From<Bytes>>(inputs: &PooledInputs) -> Vec<(&'static str, R)> {
        let mut replies = inputs.accepted();
        replies.retain(|(method, _)| *method != WAKE);
        replies
    }

    /// A substrate over `pool` that reaches the worker on `worker_port` as the
    /// claimed pod, whose apiserver refuses every request.
    pub fn substrate_with_claimed_pod_store(
        pool: &(impl Clone + Into<Db>),
        worker_port: u16,
    ) -> KubernetesSubstrate {
        let (client, _log) =
            scripted_kube_client(|_| kube_status(StatusCode::BAD_REQUEST, "BadRequest"));
        let mut pod = k8s_openapi::api::core::v1::Pod::default();
        pod.metadata.name = Some(POOLED_POD_NAME.to_string());
        pod.metadata.namespace = Some("space".to_string());
        pod.metadata.uid = Some(POOLED_POD_UID.to_string());
        substrate_with_store_client_proxy_port_and_pod(pool.clone(), client, worker_port, Some(pod))
    }

    pub const SPACED_WAIT_READY: &str = "WorkerApi/SpacedWaitReady";

    /// Cap how long a started adoption waits for the guest's command readiness.
    pub fn set_pooled_command_ready_budget(substrate: &mut KubernetesSubstrate, budget: Duration) {
        substrate.budgets.pooled_command_ready = budget;
    }

    /// The readiness budget [`prepare`] hands the adoption.
    pub const PREPARE_TIMEOUT: Duration = Duration::from_secs(10);

    pub async fn prepare(
        substrate: &KubernetesSubstrate,
        inputs: &PooledInputs,
        wait_until_ready: bool,
    ) -> Result<(), ControllerError> {
        prepare_with_shape(substrate, inputs, wait_until_ready)
            .await
            .map(|_| ())
    }

    pub async fn prepare_with_shape(
        substrate: &KubernetesSubstrate,
        inputs: &PooledInputs,
        wait_until_ready: bool,
    ) -> Result<Option<pplx_space_substrate::AppliedSandboxResources>, ControllerError> {
        substrate
            .prepare_pooled_execution(
                SandboxApiMetricIdentity::native("create"),
                &inputs.request(),
                &inputs.claim,
                &inputs.create.auto_lifecycle,
                wait_until_ready,
                PREPARE_TIMEOUT,
            )
            .await
    }

    /// A substrate that reaches the worker on `worker_port` as the claimed pod
    /// and whose store dials only a closed loopback port and fails fast, for
    /// paths that must not touch the database. Its pod cache holds an
    /// unannotated claimed Pod; tests exercising pre-annotated or uncached
    /// Pods replace `substrate.pod_store`.
    pub fn substrate_without_store(worker_port: u16) -> KubernetesSubstrate {
        let mut substrate = substrate_with_unreachable_store();
        substrate.k8s.sandbox_proxy_port = worker_port;
        let mut pod = k8s_openapi::api::core::v1::Pod::default();
        pod.metadata.name = Some(POOLED_POD_NAME.to_string());
        pod.metadata.namespace = Some(substrate.k8s.sandbox_namespace.clone());
        pod.metadata.uid = Some(POOLED_POD_UID.to_string());
        let (pod_store, _, mut writer) = crate::sandbox_pod_view::sandbox_pod_cache();
        writer.apply_watcher_event(&kube::runtime::watcher::Event::Apply(pod.into()));
        substrate.pod_store = pod_store;
        substrate
    }
}

pub mod hydration_and_suspend {
    use super::*;

    pub const HYDRATE_POD: &str = "space-sbx-hydrate-g2";

    /// Long enough that a correct suspend retirement never misses it on a slow
    /// runner; the doubles answer the DELETE and the absence check immediately.
    pub const BLOCKING_DELETE_TIMEOUT: Duration = Duration::from_millis(500);

    /// Mark `artifact` as the sandbox's current full suspend artifact: the
    /// marker a node's suspend publication sets.
    pub async fn mark_suspend_artifact(
        pool: &(impl Clone + Into<Db>),
        sandbox_id: SandboxId,
        artifact: LocalArtifactId,
    ) -> Result<(), BoxError> {
        let db: Db = pool.clone().into();
        let mut tx = db.begin().await?;
        pplx_space_sandbox_store::artifact_marker::set_current_local_artifact(
            &mut tx,
            sandbox_id,
            Some((artifact, ArtifactKind::Full)),
            pplx_space_snapshot_model::ArtifactOrigin::Suspend,
        )
        .await?;
        tx.commit().await?;
        Ok(())
    }

    #[derive(Debug, Clone, Copy)]
    pub enum HydrationPod {
        /// The apiserver has no pod at the execution's name.
        Absent,
        /// A Running pod with an IP whose annotations name this execution.
        Matching,
        /// A Running pod with an IP whose generation annotation is a predecessor's.
        PriorGeneration,
        /// The apiserver rejects the read.
        Forbidden,
    }

    /// A substrate whose reflector already holds a stale, settled pod at the
    /// execution's name, so only an authoritative read sees the apiserver's pod.
    pub fn substrate_with_stale_cached_pod(
        pool: &(impl Clone + Into<Db>),
        client: Client,
        sandbox_id: SandboxId,
    ) -> KubernetesSubstrate {
        substrate_with_store_client_proxy_port_and_pod(
            pool.clone(),
            client,
            DEFAULT_SANDBOX_PROXY_PORT,
            Some(sandbox_pod(
                HYDRATE_POD,
                "stale-cached-uid",
                sandbox_id,
                2,
                "Running",
                Some("192.0.2.50"),
            )),
        )
    }
}

pub mod k8s_store_postgres_tests {
    use super::*;

    use pplx_space_sandbox_model::SandboxId;
    use pplx_space_sandbox_store::action_stamp::{self, ActionStamp};

    type TestResult = Result<(), BoxError>;
    pub const SEED_USER_ID: Uuid = Uuid::from_u128(0x10);

    pub const SEED_ORG_ID: Uuid = Uuid::from_u128(0x1);

    /// Create `sandbox_id` unplaced as the create path does (`creating`), then
    /// move it to `lifecycle` with a post-action stamp that admits `creating`
    /// (`Resume` for `started`, `Pause`, `Stop`, and `Suspend` for `suspended`
    /// and `restoring`), which writes only the lifecycle. On Kubernetes a
    /// `started` row comes from the create's finalize and a `suspended` one
    /// from the suspend's finalize instead; production writes the `Suspend`
    /// stamp only for a Direct suspend. For `restoring`, a user restore is then
    /// claimed from `suspended` and its lease released, as a clean failure
    /// leaves it. Other lifecycles need an execution or a node, so their tests
    /// reach them on their own.
    pub async fn seed_sandbox(
        pool: &(impl Clone + Into<Db>),
        sandbox_id: SandboxId,
        lifecycle: SandboxLifecycle,
    ) -> TestResult {
        let db: Db = pool.clone().into();
        let network_policy =
            serde_json::to_value(pplx_space_net_common::NetworkPolicyV1::default())?;
        pplx_space_sandbox_store::insert_unplaced(
            &db,
            &pplx_space_sandbox_store::SandboxCreate {
                id: sandbox_id,
                name: None,
                user_id: UserId::from_uuid(SEED_USER_ID),
                org_id: pplx_space_accounts::OrgId::from_uuid(SEED_ORG_ID),
                managed_by: "k8s",
                template: "base",
                content_hash: "sha256:base",
                vcpu: None,
                memory_mib: None,
                disk_mib: None,
                disk_io_limits: pplx_space_execution_spec::DiskIoLimits::default(),
                env: &std::collections::BTreeMap::new(),
                metadata: &std::collections::BTreeMap::new(),
                auto_lifecycle: &pplx_space_auto_lifecycle::AutoLifecyclePolicy::default(),
                network_policy_override_json: Some(&network_policy),
                egress_profiles: &[],
                activating_client_id: None,
            },
            false,
            None,
            0,
        )
        .await?;
        let stamp = match lifecycle {
            SandboxLifecycle::Creating => None,
            SandboxLifecycle::Started => Some(ActionStamp::Resume),
            SandboxLifecycle::Paused => Some(ActionStamp::Pause),
            SandboxLifecycle::Stopped => Some(ActionStamp::Stop),
            SandboxLifecycle::Suspended | SandboxLifecycle::Restoring => Some(ActionStamp::Suspend),
            other => return Err(format!("seed_sandbox does not reach {other}").into()),
        };
        if let Some(stamp) = stamp
            && !action_stamp::stamp_action_lifecycle(&db, sandbox_id, stamp).await?
        {
            return Err(format!("sandbox {sandbox_id}: the {stamp:?} stamp was refused").into());
        }
        if lifecycle == SandboxLifecycle::Restoring {
            let token = Uuid::now_v7();
            pplx_space_sandbox_store::restore_lease::claim_user_restore(
                &db, sandbox_id, 60, token, 60, None,
            )
            .await?
            .ok_or("the user restore claim matched nothing")?;
            pplx_space_sandbox_store::restore_lease::release_user_restore_lease(
                &db, sandbox_id, token,
            )
            .await?;
        }
        Ok(())
    }

    /// Register a `ready` Kubernetes worker node named `name` at `address`, as
    /// the node inventory sync does.
    pub async fn seed_ready_k8s_node(
        pool: &(impl Clone + Into<Db>),
        node_id: NodeId,
        name: &str,
        address: &str,
    ) -> TestResult {
        let db: Db = pool.clone().into();
        let uid = format!("uid-{name}");
        let mut tx = db.begin().await?;
        let changed = pplx_space_node_registration_store::register_k8s_node(
            &mut tx,
            pplx_space_node_registration_store::K8sNodeRegistration {
                node_id,
                name,
                uid: &uid,
                role: SpaceNodeRole::Worker,
                address: Some(address),
                state: NodeLifecycleState::Ready.as_str(),
                manage_state: true,
                instance_id: None,
            },
            |_| {},
        )
        .await?;
        tx.commit().await?;
        if !changed {
            return Err("the node registration wrote nothing".into());
        }
        Ok(())
    }

    /// Register a ready Kubernetes worker named `node_name`, then create
    /// `sandbox_id` as the create path does and finalize it `started` on that
    /// node.
    pub async fn seed_started_on_node(
        pool: &(impl Clone + Into<Db>),
        sandbox_id: SandboxId,
        node_id: NodeId,
        node_name: &str,
    ) -> TestResult {
        let db: Db = pool.clone().into();
        seed_ready_k8s_node(&db, node_id, node_name, "10.0.0.61").await?;
        seed_sandbox(&db, sandbox_id, SandboxLifecycle::Creating).await?;
        if !pplx_space_sandbox_store::create::finalize_created(
            &db,
            sandbox_id,
            "started",
            "on_node",
            Some(node_id),
            true,
            None,
        )
        .await?
        {
            return Err("the create finalize matched nothing".into());
        }
        Ok(())
    }

    /// Claim the user restore of the `suspended` sandbox through the Kubernetes
    /// store (`begin_restore_lifecycle`, not a re-drive), and return the restore
    /// lease token of the fresh claim it must make.
    pub async fn begin_user_restore(
        pool: &(impl Clone + Into<Db>),
        sandbox_id: SandboxId,
    ) -> Result<Uuid, BoxError> {
        let store = K8sStore::new(
            pool.clone(),
            "space".to_string(),
            pplx_space_substrate::ActivationClientAttribution::Enabled,
        );
        match store.begin_restore_lifecycle(sandbox_id, false).await? {
            RestoreClaim::FreshFromSuspended {
                restore_lease_token: Some(token),
            } => Ok(token),
            other => Err(format!("expected user fresh restore claim, got {other:?}").into()),
        }
    }
}

pub mod adapter_characterization_tests {
    use super::*;
    use pplx_space_accounts::{Email, OrgId, UserId};
    use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
    use pplx_space_net_common::NetworkPolicyV1;
    use pplx_space_sandbox_model::SandboxId;
    use pplx_space_sandbox_store::debug_reads;

    use pplx_space_substrate::{ActorRef, CreateBootMode, SandboxResources, TemplateRef};
    pub type TestResult = Result<(), BoxError>;

    /// A documentation-range (TEST-NET-1) address for pods no test intends to
    /// dial, so a regression that reaches for a runtime fails to connect instead
    /// of reaching whatever listens on this host's loopback.
    pub const UNDIALED_POD_IP: &str = "192.0.2.1";

    /// The columns these tests vary on an active `sandbox_k8s_executions` row.
    pub struct ExecutionSeed<'a> {
        pub generation: i64,
        pub pod_name: &'a str,
        pub pod_uid: Option<&'a str>,
        pub pod_ip: Option<&'a str>,
        pub k8s_node_name: Option<&'a str>,
        pub state: &'a str,
    }

    impl<'a> ExecutionSeed<'a> {
        pub fn running(pod_name: &'a str, pod_uid: &'a str) -> Self {
            Self {
                generation: 1,
                pod_name,
                pod_uid: Some(pod_uid),
                pod_ip: Some(UNDIALED_POD_IP),
                k8s_node_name: Some(WORKER_NODE),
                state: "running",
            }
        }
    }

    /// Seed the active execution through the writes production makes: each
    /// earlier generation claimed and replaced, then this one claimed, the pod
    /// it tracks recorded, and its state moved by the writer that moves it there
    /// (the replacement's recovery CAS for `recovering`, the suspend commit for
    /// `suspended`).
    pub async fn insert_execution(
        pool: &(impl Clone + Into<Db>),
        sandbox_id: SandboxId,
        seed: ExecutionSeed<'_>,
    ) -> TestResult {
        let db: Db = pool.clone().into();
        use pplx_space_sandbox_store::k8s_executions::{
            claim, materialize, retire, suspend, transition,
        };

        for generation in 1..seed.generation {
            let replaced = format!("{}-replaced-g{generation}", seed.pod_name);
            claim::insert_creating_claim(&db, sandbox_id, generation, &replaced, "space")
                .await?
                .ok_or("an earlier generation's claim conflicted")?;
            if !retire::finish_generation(&db, sandbox_id, generation, "replaced").await? {
                return Err("no earlier generation to replace".into());
            }
        }
        claim::insert_creating_claim(&db, sandbox_id, seed.generation, seed.pod_name, "space")
            .await?
            .ok_or("the execution claim conflicted")?;
        if seed.state == "recovering"
            && transition::compare_and_set_active_state(
                &db,
                sandbox_id,
                seed.generation,
                "recovering",
                "creating",
            )
            .await?
            .is_none()
        {
            return Err("no creating claim to mark recovering".into());
        }
        if (seed.pod_uid.is_some() || seed.pod_ip.is_some())
            && !materialize::record_pod_metadata(
                &db,
                sandbox_id,
                seed.generation,
                seed.pod_uid,
                seed.pod_ip,
            )
            .await?
        {
            return Err("no execution to record the pod on".into());
        }
        if let Some(node_name) = seed.k8s_node_name
            && !materialize::record_node_name(&db, sandbox_id, node_name).await?
        {
            return Err("no active execution to record the node on".into());
        }
        if seed.state == "suspended" {
            let pod_uid = seed.pod_uid.ok_or("a committed suspend tracks a pod")?;
            if suspend::mark_committed(
                &db,
                sandbox_id,
                seed.generation,
                pod_uid,
                "suspended",
                "running",
            )
            .await?
                != 1
            {
                return Err("no running execution to commit the suspend on".into());
            }
        }
        let state = execution_row(&db, sandbox_id, seed.generation).await?.0;
        if state != seed.state {
            return Err(format!("seeded {state}, not {}", seed.state).into());
        }
        Ok(())
    }

    /// `(state, active, pod_uid, pod_ip)` of one execution generation, with a
    /// blank UID read as absent.
    pub async fn execution_row(
        pool: &(impl Clone + Into<Db>),
        sandbox_id: SandboxId,
        generation: i64,
    ) -> Result<(String, bool, Option<String>, Option<String>), BoxError> {
        let db: Db = pool.clone().into();
        let execution = debug_reads::executions(&db, sandbox_id)
            .await?
            .into_iter()
            .find(|execution| execution.generation == generation)
            .ok_or("no execution at that generation")?;
        Ok((
            execution.state,
            execution.active,
            execution.pod_uid.map(|uid| uid.as_str().to_owned()),
            execution.pod_ip,
        ))
    }

    /// The caller-owned inputs a create or a warm-pool claim borrows.
    pub struct CreateInputs {
        pub actor: ActorRef,
        pub template: TemplateName,
        pub resources: SandboxResources,
        pub env: BTreeMap<String, String>,
        pub auto_lifecycle: AutoLifecyclePolicy,
        pub template_policy: NetworkPolicyV1,
    }

    impl Default for CreateInputs {
        fn default() -> Self {
            Self::new()
        }
    }

    impl CreateInputs {
        pub fn new() -> Self {
            Self {
                actor: ActorRef::new(
                    UserId::from_uuid(Uuid::from_u128(0x10)),
                    OrgId::from_uuid(Uuid::from_u128(0x1)),
                    Email::parse("user@example.com".to_string()).expect("static email parses"),
                ),
                template: TemplateName::parse("seed").expect("static template name parses"),
                resources: SandboxResources {
                    vcpu: None,
                    memory_mib: None,
                    disk_mib: None,
                },
                env: BTreeMap::new(),
                auto_lifecycle: AutoLifecyclePolicy::default(),
                template_policy: NetworkPolicyV1::default(),
            }
        }

        pub fn template_ref(&self) -> TemplateRef<'_> {
            TemplateRef {
                template: &self.template,
                content_hash: Some("sha256:seed"),
                boot_mode: CreateBootMode::Fallthrough,
                runtime: "fc",
            }
        }

        pub fn create_request<'a>(
            &'a self,
            sandbox_id: SandboxId,
            template_ref: &'a TemplateRef<'a>,
        ) -> CreateExecutionRequest<'a> {
            CreateExecutionRequest {
                metric_identity: SandboxApiMetricIdentity::native("create"),
                sandbox_id,
                actor: &self.actor,
                template_ref,
                resources: &self.resources,
                disk_io_limits: Default::default(),
                env: &self.env,
                auto_lifecycle: &self.auto_lifecycle,
                network_policy_override: None,
                network_policy_generation: 1,
                template_network_policy: &self.template_policy,
                template_network_policy_generation: 1,
                restore_from: None,
                wait_until_ready: false,
                command_ready_wait: None,
                volume_encryption: false,
                node_pool: None,
                gpu: None,
                client_id: None,
                memory_declared: false,
            }
        }
    }
}

pub mod unscheduled_backlog {
    use super::*;
    use std::sync::Arc;

    use k8s_openapi::api::core::v1::{Node, Pod};
    use kube::runtime::reflector;

    pub fn substrate_with_caches(
        nodes: &[Arc<Node>],
        pods: &[Pod],
        nodes_ready: bool,
        pods_ready: bool,
    ) -> KubernetesSubstrate {
        let mut substrate = seeded_substrate(
            Db::unreachable_for_tests(),
            inert_kubernetes_client(),
            DEFAULT_SANDBOX_PROXY_PORT,
            pods.to_vec(),
            nodes.iter().map(|node| (**node).clone()).collect(),
        );
        if !nodes_ready {
            let (node_api_pods, _) = reflector::store::<Pod>();
            let (nodes, _) = reflector::store::<Node>();
            substrate.k8s.caches = Arc::new(K8sCaches::for_test(node_api_pods, nodes, false));
        }
        if !pods_ready {
            substrate.pod_reflector_ready = ReflectorReady::new();
        }
        substrate
    }
}
