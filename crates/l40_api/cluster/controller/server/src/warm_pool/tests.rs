use pplx_space_accounts::{NodeId, OrgId, UserId};
use pplx_space_sandbox_model::SandboxId;

use pplx_space_sql_locator::sql;
use std::collections::{BTreeMap, VecDeque};
use std::convert::Infallible;
use std::future::Future;
use std::net::IpAddr;
use std::pin::Pin;
use std::str::FromStr;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::Full;
use k8s_openapi::api::core::v1::{Node, PodCondition, PodSpec, PodStatus};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use kube::{
    client::{Body as KubeBody, ClientBuilder},
    runtime::{reflector, watcher::Event},
};
use pplx_space_byte_size::MemorySize;
use pplx_space_cluster_pool::{NewPoolSlot, PoolSlot, PoolSlotState};
use pplx_space_content_digest::{ContentHash, Digest};
use pplx_space_control_plane::controllers::substrate::direct::DirectSubstrate;
use pplx_space_db_test_fixtures::{TestDb, pg_test_db};
use pplx_space_execution_spec::VcpuCount;
use pplx_space_node_model::{NodeGroupId, NodeGroupName, NodeRole};
use pplx_space_sandbox_pod::{
    DEFAULT_SANDBOX_INTERNAL_CONTROL_TOKEN_KEY, DEFAULT_SANDBOX_INTERNAL_SECRET_NAME,
    DEFAULT_SANDBOX_INTERNAL_TOKEN_KEY, DEFAULT_SANDBOX_NODE_SELECTOR_KEY,
    DEFAULT_SANDBOX_NODE_SELECTOR_VALUE, DEFAULT_SANDBOX_POD_IMAGE, DEFAULT_SANDBOX_RUNTIME_CLASS,
    SANDBOX_INTERNAL_SECRET_NAME_ENV, SANDBOX_NODE_SELECTOR_LABELS_ENV,
    SANDBOX_NODE_SELECTOR_VALUE_ENV, SANDBOX_POD_IMAGE_ENV, SANDBOX_POOL_CONFIG_ID_KEY,
    SANDBOX_POOL_ROLE_KEY, SANDBOX_POOL_ROLE_WARM, TEMPLATE_PRESENT_LABEL_VALUE,
    TemplateEnvironmentWrite, template_build_presence_label_key, template_write_annotation_key_for,
};
use pplx_space_template_model::{TemplateName, TemplateVisibility};

use pplx_space_sbx_mgr_client::proto::{SetNetworkPolicyRequest, SetNetworkPolicyResponse};
use prost::Message as _;
use time::{Duration as TimeDuration, OffsetDateTime};
use tokio::{net::TcpListener, sync::oneshot};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    Code,
    body::Body as GrpcBody,
    codegen::http::{Method, Request, Response, StatusCode},
    transport::Server,
};
use tower::Service;

use super::node_health::{
    NodeEvictionScope, NodeHealthSnapshot, UnhealthyNodeReason, node_is_cordoned,
};
use super::probe::{
    ClaimableSlotMetadata, WARM_SLOT_STARTED_PROBE_TIMEOUT, WarmSlotProbeAttemptError,
    WarmSlotProbeError, WarmSlotProbeResult, WarmSlotReadyProbe, WarmSlotRuntimeEndpointError,
    claimable_slot_metadata, is_retryable_warm_slot_probe_error, ready_slot_matches_pod,
    warm_slot_probe_failure_reason, warm_slot_probe_outcome, warm_slot_probe_retry_delay,
};
use super::sweeps::BackstopLap;
use super::template_annotations::{
    TemplateWriteTarget, needs_template_write_annotation, template_write_node_list_params,
    template_write_request, template_write_target,
};

use super::*;
use crate::metrics::warm_pool::{ProbeOutcome, SlotDeleteReason};

pub(super) type BoxError = Box<dyn std::error::Error + Send + Sync + 'static>;
pub(super) type TestResult<T = ()> = std::result::Result<T, BoxError>;

const POD_CONFIG_ENV_VARS: &[&str] = &[
    SANDBOX_POD_IMAGE_ENV,
    SANDBOX_NODE_SELECTOR_VALUE_ENV,
    SANDBOX_NODE_SELECTOR_LABELS_ENV,
    SANDBOX_INTERNAL_SECRET_NAME_ENV,
];

pub(super) const SPACED_WAIT_READY: &str = "/space.node.api.v1.WorkerApi/SpacedWaitReady";
pub(super) const SET_SANDBOX_NETWORK_POLICY: &str =
    "/space.node.api.v1.WorkerApi/SetSandboxNetworkPolicy";

/// What the test worker answers one SetSandboxNetworkPolicy with.
pub(super) type PolicyAnswer = Result<SetNetworkPolicyResponse, Code>;

pub(super) struct TestWorkerApi {
    port: u16,
    state: Arc<Mutex<FaultState>>,
    shutdown: Option<oneshot::Sender<()>>,
}

impl TestWorkerApi {
    pub(super) async fn spawn_ready() -> Self {
        Self::spawn(Vec::new()).await
    }

    async fn spawn(faults: Vec<Fault>) -> Self {
        Self::spawn_with_barrier(faults, None).await
    }

    /// A worker whose sandbox is started and that answers its
    /// SetSandboxNetworkPolicy calls with `answers`, in order.
    pub(super) async fn spawn_answering_policy(answers: Vec<PolicyAnswer>) -> Self {
        let worker = Self::spawn_ready().await;
        worker.state.lock().unwrap().policy_answers = VecDeque::from(answers);
        worker
    }

    async fn spawn_with_barrier(
        faults: Vec<Fault>,
        overlap_barrier: Option<Arc<tokio::sync::Barrier>>,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let state = Arc::new(Mutex::new(FaultState {
            calls: 0,
            in_flight: 0,
            peak_in_flight: 0,
            overlap_barrier,
            faults: VecDeque::from(faults),
            policy_answers: VecDeque::new(),
            policy_requests: Vec::new(),
        }));
        let service = FaultyGrpcService {
            state: Arc::clone(&state),
        };
        let (shutdown_tx, shutdown_rx) = oneshot::channel();

        tokio::spawn(async move {
            Server::builder()
                .serve_with_incoming_shutdown(
                    service,
                    TcpListenerStream::new(listener),
                    async move {
                        let _ = shutdown_rx.await;
                    },
                )
                .await
                .unwrap();
        });

        Self {
            port,
            state,
            shutdown: Some(shutdown_tx),
        }
    }

    pub(super) fn port(&self) -> u16 {
        self.port
    }

    pub(super) fn calls(&self, path: &str) -> usize {
        let state = self.state.lock().unwrap();
        match path {
            SPACED_WAIT_READY => state.calls,
            SET_SANDBOX_NETWORK_POLICY => state.policy_requests.len(),
            _ => panic!("the test worker serves no {path}"),
        }
    }

    /// The SetSandboxNetworkPolicy requests the worker received.
    pub(super) fn policy_requests(&self) -> Vec<SetNetworkPolicyRequest> {
        self.state.lock().unwrap().policy_requests.clone()
    }

    fn peak_in_flight(&self) -> usize {
        self.state.lock().unwrap().peak_in_flight
    }
}

impl Drop for TestWorkerApi {
    fn drop(&mut self) {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(());
        }
    }
}

/// A resolver with the gate closed, which is what these tests exercise: they
/// assert warm-slot lifecycle, not placement, and a closed gate issues no
/// query — so the lazily-connected pool is never dialed. Placement rendering is
/// covered by the pod-builder snapshots and by `build_pool_pod`'s own tests.
pub(super) fn disabled_node_group_placement() -> NodeGroupPlacementResolver {
    NodeGroupPlacementResolver::new(
        sqlx::PgPool::connect_lazy("postgresql://localhost/unused").unwrap(),
        false,
    )
}

fn reconcile_stage_test_reconciler(runtime: &tokio::runtime::Runtime) -> Reconciler {
    let _guard = runtime.enter();
    reconcile_stage_test_reconciler_inner()
}

fn reconcile_stage_test_reconciler_inner() -> Reconciler {
    let kube = ClientBuilder::new(
        tower::service_fn(|_: Request<KubeBody>| async {
            Err::<Response<KubeBody>, BoxError>(
                "reconcile_config_stage unexpectedly called Kubernetes".into(),
            )
        }),
        "space",
    )
    .build();
    let (pod_store, _) = reflector::store();
    let (node_store, _) = reflector::store();
    let postgres = sqlx::PgPool::connect_lazy("postgresql://localhost/unused").unwrap();

    Reconciler {
        kube,
        pod_cache: PodCache {
            store: pod_store,
            ready: ReflectorReady::always_ready(),
        },
        node_store,
        store: WarmPoolStore::new(Db::from(postgres.clone())),
        pool: Db::from(postgres.clone()),
        // Direct is only a placeholder: the tests using this never reach the substrate.
        substrate: Arc::new(Substrate::from_direct(DirectSubstrate::new(postgres))),
        namespace: "space".to_string(),
        pod_config: pool_pod_config(),
        warming_slot_timeout: DEFAULT_WARMING_SLOT_TIMEOUT,
        unscheduled_warming_slot_timeout: None,
        claimed_slot_timeout: DEFAULT_CLAIMED_SLOT_TIMEOUT,
        max_concurrent_configs: DEFAULT_MAX_CONCURRENT_CONFIGS,
        create_permits: Arc::new(Semaphore::new(MAX_WARM_SLOT_CREATE_CONCURRENCY)),
        observe_permits: Arc::new(Semaphore::new(MAX_WARM_SLOT_OBSERVE_CONCURRENCY)),
        io_timeouts: ReconcileIoTimeouts {
            postgres: DEFAULT_RECONCILE_POSTGRES_IO_TIMEOUT,
            k8s: DEFAULT_RECONCILE_K8S_IO_TIMEOUT,
            grpc_substrate: DEFAULT_RECONCILE_GRPC_SUBSTRATE_IO_TIMEOUT,
        },
        ready_probe: SbxManagerWarmSlotReadyProbe::new(DEFAULT_SANDBOX_PROXY_PORT),
        inventory_publications: Mutex::new(HashMap::new()),
        orphan_sweep: crate::warm_pool_orphan_sweep::SweepConfig::default(),
        orphan_sweep_cursor: AtomicUsize::new(0),
        config_reconcile_cursor: AtomicUsize::new(0),
        unscheduled_reap_backoff: Mutex::new(UnscheduledReapBackoffState::default()),
        receipt_backstops: Mutex::new(ReceiptBackstopState::default()),
        forward_rules_label_absence: Mutex::new(ForwardRulesLabelAbsence::default()),
        node_group_placement: disabled_node_group_placement(),
        pass_report: Mutex::new(super::PassReport::default()),
        guarded_cluster_policy_writes: pplx_space_policy_authority::GuardedClusterPolicyWrites::Off,
        shutdown_grace: None,
        shutdown_token: CancellationToken::new(),
    }
}

/// [`reconcile_test_reconciler`] with the node-group placement gate **open**,
/// resolving against the fixture's own database.
fn reconcile_test_reconciler_with_placement(
    kube: Client,
    store: WarmPoolStore,
    postgres: sqlx::PgPool,
) -> Reconciler {
    let resolver = NodeGroupPlacementResolver::new(postgres.clone(), true);
    Reconciler {
        node_group_placement: resolver,
        ..reconcile_test_reconciler(kube, store, postgres)
    }
}

pub(super) fn reconcile_test_reconciler(
    kube: Client,
    store: WarmPoolStore,
    postgres: sqlx::PgPool,
) -> Reconciler {
    let (pod_store, _) = reflector::store();
    let (node_store, _) = reflector::store();
    Reconciler {
        kube,
        pod_cache: PodCache {
            store: pod_store,
            ready: ReflectorReady::always_ready(),
        },
        node_store,
        store,
        pool: Db::from(postgres.clone()),
        // Direct is only a placeholder: the tests using this never reach the substrate.
        substrate: Arc::new(Substrate::from_direct(DirectSubstrate::new(postgres))),
        namespace: "space".to_string(),
        pod_config: pool_pod_config(),
        warming_slot_timeout: DEFAULT_WARMING_SLOT_TIMEOUT,
        unscheduled_warming_slot_timeout: None,
        claimed_slot_timeout: DEFAULT_CLAIMED_SLOT_TIMEOUT,
        max_concurrent_configs: DEFAULT_MAX_CONCURRENT_CONFIGS,
        create_permits: Arc::new(Semaphore::new(MAX_WARM_SLOT_CREATE_CONCURRENCY)),
        observe_permits: Arc::new(Semaphore::new(MAX_WARM_SLOT_OBSERVE_CONCURRENCY)),
        io_timeouts: ReconcileIoTimeouts {
            postgres: DEFAULT_RECONCILE_POSTGRES_IO_TIMEOUT,
            k8s: DEFAULT_RECONCILE_K8S_IO_TIMEOUT,
            grpc_substrate: DEFAULT_RECONCILE_GRPC_SUBSTRATE_IO_TIMEOUT,
        },
        ready_probe: SbxManagerWarmSlotReadyProbe::new(DEFAULT_SANDBOX_PROXY_PORT),
        inventory_publications: Mutex::new(HashMap::new()),
        orphan_sweep: crate::warm_pool_orphan_sweep::SweepConfig::default(),
        orphan_sweep_cursor: AtomicUsize::new(0),
        config_reconcile_cursor: AtomicUsize::new(0),
        unscheduled_reap_backoff: Mutex::new(UnscheduledReapBackoffState::default()),
        receipt_backstops: Mutex::new(ReceiptBackstopState::default()),
        forward_rules_label_absence: Mutex::new(ForwardRulesLabelAbsence::default()),
        node_group_placement: disabled_node_group_placement(),
        pass_report: Mutex::new(super::PassReport::default()),
        guarded_cluster_policy_writes: pplx_space_policy_authority::GuardedClusterPolicyWrites::Off,
        shutdown_grace: None,
        shutdown_token: CancellationToken::new(),
    }
}

pub(super) async fn seeded_pool_config(store: &WarmPoolStore, config_id: Uuid) -> PoolConfig {
    store
        .reconcilable_configs()
        .await
        .expect("pool config query should succeed")
        .configs
        .into_iter()
        .find(|config| config.id == config_id)
        .expect("seeded pool config is reconcilable")
}

struct FaultState {
    calls: usize,
    in_flight: usize,
    peak_in_flight: usize,
    overlap_barrier: Option<Arc<tokio::sync::Barrier>>,
    faults: VecDeque<Fault>,
    policy_answers: VecDeque<PolicyAnswer>,
    policy_requests: Vec<SetNetworkPolicyRequest>,
}

struct Fault {
    code: Code,
    message: &'static str,
}

impl Fault {
    fn new(code: Code, message: &'static str) -> Self {
        Self { code, message }
    }
}

#[derive(Clone)]
struct FaultyGrpcService {
    state: Arc<Mutex<FaultState>>,
}

impl Service<Request<GrpcBody>> for FaultyGrpcService {
    type Response = Response<GrpcBody>;
    type Error = Infallible;
    type Future =
        Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send + 'static>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: Request<GrpcBody>) -> Self::Future {
        let path = request.uri().path().to_string();
        let state_arc = Arc::clone(&self.state);
        if path == SET_SANDBOX_NETWORK_POLICY {
            return Box::pin(answer_policy_update(state_arc, request));
        }
        let (response, overlap_barrier) = {
            let mut state = state_arc.lock().unwrap();
            assert_eq!(path, SPACED_WAIT_READY);
            state.calls += 1;
            state.in_flight += 1;
            state.peak_in_flight = state.peak_in_flight.max(state.in_flight);
            let response = match state.faults.pop_front() {
                Some(fault) => grpc_status_response(fault.code, fault.message),
                None => grpc_ok_response(),
            };
            (response, state.overlap_barrier.clone())
        };
        Box::pin(async move {
            if let Some(barrier) = overlap_barrier {
                let _ = tokio::time::timeout(Duration::from_secs(1), barrier.wait()).await;
            }
            state_arc.lock().unwrap().in_flight -= 1;
            Ok(response)
        })
    }
}

/// Records one SetSandboxNetworkPolicy and answers it with the next queued
/// answer; with none left, as a worker that doesn't serve the call.
async fn answer_policy_update(
    state: Arc<Mutex<FaultState>>,
    request: Request<GrpcBody>,
) -> Result<Response<GrpcBody>, Infallible> {
    let body = http_body_util::BodyExt::collect(request.into_body())
        .await
        .unwrap()
        .to_bytes();
    let decoded = SetNetworkPolicyRequest::decode(&body[5..]).unwrap();
    let answer = {
        let mut state = state.lock().unwrap();
        state.policy_requests.push(decoded);
        state.policy_answers.pop_front()
    };
    Ok(match answer {
        Some(Ok(response)) => {
            let message = response.encode_to_vec();
            let mut frame = Vec::with_capacity(5 + message.len());
            frame.push(0);
            frame.extend_from_slice(&u32::try_from(message.len()).unwrap().to_be_bytes());
            frame.extend_from_slice(&message);
            Response::builder()
                .status(StatusCode::OK)
                .header("content-type", "application/grpc")
                .header("grpc-status", "0")
                .body(GrpcBody::new(Full::new(Bytes::from(frame))))
                .unwrap()
        }
        Some(Err(code)) => grpc_status_response(code, "policy update refused"),
        None => grpc_status_response(Code::Unimplemented, "no policy answer queued"),
    })
}

fn grpc_status_response(code: Code, message: &str) -> Response<GrpcBody> {
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "application/grpc")
        .header("grpc-status", (code as i32).to_string())
        .header("grpc-message", message)
        .body(GrpcBody::empty())
        .unwrap()
}

fn grpc_ok_response() -> Response<GrpcBody> {
    static EMPTY_GRPC_MESSAGE: &[u8] = &[0, 0, 0, 0, 0];
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "application/grpc")
        .header("grpc-status", "0")
        .body(GrpcBody::new(Full::new(Bytes::from_static(
            EMPTY_GRPC_MESSAGE,
        ))))
        .unwrap()
}

async fn seed_org(pool: &sqlx::PgPool, id: OrgId, name: &str, slug: String) -> TestResult {
    pplx_space_accounts_store::organizations::create_organization(
        pool,
        pplx_space_accounts_store::NewOrganization {
            id,
            name: name.to_owned(),
            slug,
            parent_id: None,
            theme_primary: None,
            theme_secondary: None,
            logo_url: None,
        },
    )
    .await?;
    Ok(())
}

pub(super) async fn seed_pool_config(
    pool: &sqlx::PgPool,
    template_name: &TemplateName,
    template_release_id: Uuid,
    config_id: Uuid,
    content_hash: ContentHash,
) -> TestResult {
    let user_id = UserId::new();
    let org_id = OrgId::new();

    seed_org(
        pool,
        org_id,
        "Warm Pool Probe Test",
        format!("warm-pool-probe-test-{org_id}"),
    )
    .await?;
    pplx_space_accounts_store::users::create_user(
        pool,
        pplx_space_accounts_store::NewUser {
            id: user_id,
            email: format!("warm-pool-probe-test-{user_id}@example.com"),
            password_hash: "unused".to_owned(),
            display_name: "Warm Pool Probe Test".to_owned(),
            org_id,
            role: pplx_space_accounts_store::UserRole::Member,
        },
    )
    .await?;
    insert_template(pool, template_name, org_id).await?;
    sqlx::query(sql!(
        "INSERT INTO template_releases (id, template_name, type, hash)
         VALUES ($1, $2, 'fc', $3)"
    ))
    .bind(template_release_id)
    .bind(template_name.as_str())
    .bind(content_hash.to_string())
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO kubernetes_pool_configs (
             id, template_release_id, vcpu, memory_mib, target_ready_slots,
             refill_per_tick, max_warming_slots, namespace, enabled
         )
         VALUES ($1, $2, 2, 1024, 1, 1, 1, 'space', true)"
    ))
    .bind(config_id)
    .bind(template_release_id)
    .execute(pool)
    .await?;

    Ok(())
}

pub(super) async fn set_pool_max_warming(
    pool: &sqlx::PgPool,
    config_id: Uuid,
    max_warming_slots: i32,
) -> TestResult {
    sqlx::query(sql!(
        "UPDATE kubernetes_pool_configs SET max_warming_slots = $2 WHERE id = $1"
    ))
    .bind(config_id)
    .bind(max_warming_slots)
    .execute(pool)
    .await?;
    Ok(())
}

/// Register `template_name`, owned by `org_id` and visible to every org.
async fn insert_template(
    pool: &sqlx::PgPool,
    template_name: &TemplateName,
    org_id: OrgId,
) -> TestResult {
    pplx_space_template_store::templates::insert_if_absent(
        pool,
        pplx_space_template_store::templates::NewTemplate {
            id: pplx_space_template_model::TemplateId::new(),
            name: template_name.as_str(),
            description: None,
            org_id: Some(org_id),
            visibility: pplx_space_template_model::TemplateVisibility::Generic,
            network_policy: &Default::default(),
            desired_state: pplx_space_template_model::TemplateDesiredState::Present,
        },
    )
    .await?
    .ok_or_else(|| format!("template {template_name} is already registered"))?;
    Ok(())
}

/// Record `execution` as the execution metadata of a release recording none.
pub(super) async fn fill_execution_metadata(
    pool: &sqlx::PgPool,
    release: Uuid,
    execution: &serde_json::Value,
) -> TestResult {
    let mut tx = pool.begin().await?;
    if !pplx_space_template_release_store::registration::fill_execution_metadata(
        &mut *tx, release, execution,
    )
    .await?
    {
        return Err("the release is missing or already records execution metadata".into());
    }
    tx.commit().await?;
    Ok(())
}

fn kubernetes_client_rejecting_requests(message: &'static str) -> Client {
    ClientBuilder::new(
        tower::service_fn(move |_: Request<KubeBody>| async move {
            Err::<Response<KubeBody>, BoxError>(message.into())
        }),
        "space",
    )
    .build()
}

/// [`reconcile_kubernetes_client`] whose node LIST returns **one** worker that
/// `needs_template_write_annotation` accepts, and which acks the annotation
/// patch.
///
/// Needed because the plain fake answers the LIST with an empty `items`, which
/// makes `template_write_annotations == 0` hold on every path — including the
/// one where the annotation stage ran. An assertion that the pull did not
/// happen is only evidence if the fixture makes the pull possible.
fn reconcile_kubernetes_client_with_annotatable_worker(patched: Arc<AtomicUsize>) -> Client {
    let config = pool_pod_config();
    let node = serde_json::json!({
        "apiVersion": "v1",
        "kind": "Node",
        "metadata": {
            "name": "worker-annotatable",
            "labels": { config.sandbox_node_selector_key.clone(): config.sandbox_node_selector_value.clone() },
        },
    });
    ClientBuilder::new(
        tower::service_fn(move |request: Request<KubeBody>| {
            let patched = Arc::clone(&patched);
            let node = node.clone();
            async move {
                let method = request.method().clone();
                let path = request.uri().path().to_string();
                match (method, path.as_str()) {
                    (Method::GET, "/api/v1/nodes") => kubernetes_json_response(
                        StatusCode::OK,
                        &serde_json::json!({
                            "apiVersion": "v1",
                            "kind": "NodeList",
                            "metadata": {},
                            "items": [node],
                        }),
                    ),
                    (Method::PATCH, "/api/v1/nodes/worker-annotatable") => {
                        patched.fetch_add(1, Ordering::SeqCst);
                        kubernetes_json_response(StatusCode::OK, &node)
                    }
                    (Method::POST, "/api/v1/namespaces/space/pods") => {
                        let body = http_body_util::BodyExt::collect(request.into_body())
                            .await?
                            .to_bytes();
                        let pod: serde_json::Value = serde_json::from_slice(&body)?;
                        kubernetes_json_response(StatusCode::CREATED, &pod)
                    }
                    _ => kubernetes_json_response(
                        StatusCode::OK,
                        &serde_json::json!({
                            "apiVersion": "v1",
                            "kind": "PodList",
                            "metadata": {},
                            "items": []
                        }),
                    ),
                }
            }
        }),
        "space",
    )
    .build()
}

fn reconcile_kubernetes_client(observation_failure: Arc<AtomicBool>) -> Client {
    ClientBuilder::new(
        tower::service_fn(move |request: Request<KubeBody>| {
            let observation_failure = Arc::clone(&observation_failure);
            async move {
                let method = request.method().clone();
                let path = request.uri().path().to_string();
                match (method, path.as_str()) {
                    (Method::GET, "/api/v1/nodes") => kubernetes_json_response(
                        StatusCode::OK,
                        &serde_json::json!({
                            "apiVersion": "v1",
                            "kind": "NodeList",
                            "metadata": {},
                            "items": []
                        }),
                    ),
                    (Method::POST, "/api/v1/namespaces/space/pods") => {
                        let body = http_body_util::BodyExt::collect(request.into_body())
                            .await?
                            .to_bytes();
                        let pod: serde_json::Value = serde_json::from_slice(&body)?;
                        kubernetes_json_response(StatusCode::CREATED, &pod)
                    }
                    _ if observation_failure.load(Ordering::SeqCst) => {
                        observation_failure.store(false, Ordering::SeqCst);
                        kubernetes_status_response(
                            StatusCode::INTERNAL_SERVER_ERROR,
                            "injected Kubernetes observation failure",
                        )
                    }
                    (method, path) => kubernetes_status_response(
                        StatusCode::BAD_REQUEST,
                        &format!("unexpected Kubernetes request: {method} {path}"),
                    ),
                }
            }
        }),
        "space",
    )
    .build()
}

fn mock_kubernetes_client_for_pool_creation() -> Client {
    let service = tower::service_fn(move |request: Request<KubeBody>| async move {
        match (request.method().clone(), request.uri().path()) {
            (Method::GET, "/api/v1/nodes") => Ok::<_, BoxError>(kubernetes_json_response(
                StatusCode::OK,
                &serde_json::json!({
                    "apiVersion": "v1",
                    "kind": "NodeList",
                    "items": []
                }),
            )?),
            (Method::POST, "/api/v1/namespaces/space/pods") => Ok::<_, BoxError>(
                kubernetes_json_response(StatusCode::CREATED, &Pod::default())?,
            ),
            (method, path) => {
                let body = serde_json::json!({
                    "kind": "Status",
                    "apiVersion": "v1",
                    "status": "Failure",
                    "message": format!("unexpected mock Kubernetes request: {method} {path}"),
                    "reason": "BadRequest",
                    "code": 400
                });
                Ok::<_, BoxError>(kubernetes_json_response(StatusCode::BAD_REQUEST, &body)?)
            }
        }
    });
    ClientBuilder::new(service, "space").build()
}

pub(super) fn kubernetes_json_response<T: serde::Serialize>(
    status: StatusCode,
    value: &T,
) -> Result<Response<KubeBody>, BoxError> {
    let mut body = serde_json::to_value(value)?;
    if let Some(object) = body.as_object_mut() {
        object
            .entry("apiVersion".to_string())
            .or_insert_with(|| serde_json::Value::String("v1".to_string()));
        object
            .entry("kind".to_string())
            .or_insert_with(|| serde_json::Value::String("Pod".to_string()));
    }
    Ok(Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(KubeBody::from(serde_json::to_vec(&body)?))?)
}

fn kubernetes_status_response(
    status: StatusCode,
    message: &str,
) -> Result<Response<KubeBody>, BoxError> {
    kubernetes_json_response(
        status,
        &serde_json::json!({
            "apiVersion": "v1",
            "kind": "Status",
            "status": "Failure",
            "message": message,
            "reason": "InternalError",
            "code": status.as_u16()
        }),
    )
}

#[tokio::test(start_paused = true)]
async fn timed_io_times_out_slow_future() {
    let result = super::timed_io("test-slow-io", Duration::from_millis(1), async {
        tokio::time::sleep(Duration::from_secs(1)).await;
        Ok::<(), std::io::Error>(())
    })
    .await;

    let err = result.expect_err("slow I/O should time out");

    assert!(matches!(&err, TimedIoError::Timeout(_)));
    assert!(err.to_string().contains("operation=test-slow-io"));
    assert!(err.to_string().contains("timed out after 1ms"));
}

#[tokio::test(start_paused = true)]
async fn pod_create_timeout_keeps_warming_slot_row_for_later_observation() {
    let result = super::timed_io("test-create-timeout", Duration::from_millis(1), async {
        tokio::time::sleep(Duration::from_secs(1)).await;
        Ok::<(), KubeError>(())
    })
    .await;
    let err = result.expect_err("pod create should time out");

    assert!(!super::should_cleanup_warming_slot_after_create_error(&err));
    for (code, rsn, clean, nf) in [
        (422, "Invalid", true, false),
        (409, "AlreadyExists", false, false),
        (500, "InternalError", false, false),
        (400, "Failed to parse error data", false, false),
        (404, "NotFound", true, true),
        (404, "Failed to parse error data", false, false),
    ] {
        let s = kube::core::Status::failure("", rsn).with_code(code).boxed();
        let e = KubeError::Api(s);
        assert_eq!(super::is_not_found(&e), nf);
        let io_err = TimedIoError::Operation(e);
        assert_eq!(
            super::should_cleanup_warming_slot_after_create_error(&io_err),
            clean
        );
    }
}

#[test]
fn warm_slot_create_concurrency_follows_refill_per_tick() {
    // Below the ceiling the concurrency tracks `refill_per_tick` exactly,
    // so the whole tick's batch can be created concurrently.
    let config = pool_config(20, 5, 30);

    assert_eq!(super::warm_slot_create_concurrency(&config), 5);
}

#[test]
fn warm_slot_create_concurrency_clamps_to_minimum_one() {
    // A zero (or negative) `refill_per_tick` floors at 1 so a buffer of 0
    // never stalls the fan-out entirely.
    let config = pool_config(20, 0, 30);

    assert_eq!(super::warm_slot_create_concurrency(&config), 1);
}

#[test]
fn warm_slot_create_concurrency_clamps_to_ceiling() {
    // A `refill_per_tick` set very high in the DB is capped at the hard
    // ceiling so the fan-out cannot spike the K8s apiserver.
    let config = pool_config(500, 100, 500);

    assert_eq!(
        super::warm_slot_create_concurrency(&config),
        super::MAX_WARM_SLOT_CREATE_CONCURRENCY
    );
}

#[test]
fn sandbox_namespace_prefers_space_sandbox_namespace() {
    let mut env = pplx_space_test_env::TestEnv::default();
    env.set(super::SANDBOX_NAMESPACE_ENV, "sandboxes");
    env.set(super::POD_NAMESPACE_ENV, "space");

    let namespace = super::sandbox_namespace_from_environment(&env);

    assert_eq!(namespace, "sandboxes");
}

#[test]
fn sandbox_namespace_falls_back_to_pod_namespace() {
    let mut env = pplx_space_test_env::TestEnv::default();
    env.set(super::POD_NAMESPACE_ENV, "space");

    let namespace = super::sandbox_namespace_from_environment(&env);

    assert_eq!(namespace, "space");
}

#[test]
fn pod_config_uses_api_compatible_env_defaults() {
    {
        let vars: Vec<(&str, Option<&std::ffi::OsStr>)> =
            POD_CONFIG_ENV_VARS.iter().map(|key| (*key, None)).collect();

        if !pplx_space_test_env::enter_test_process(&vars) {
            return;
        }

        let config = super::pool_pod_config_from_env().unwrap();

        assert_eq!(config.sandbox_image, DEFAULT_SANDBOX_POD_IMAGE);
        assert_eq!(config.runtime_class_name, DEFAULT_SANDBOX_RUNTIME_CLASS);
        assert_eq!(
            config.sandbox_node_selector_key,
            DEFAULT_SANDBOX_NODE_SELECTOR_KEY
        );
        assert_eq!(
            config.sandbox_node_selector_value,
            DEFAULT_SANDBOX_NODE_SELECTOR_VALUE
        );
        assert!(config.extra_node_selector_labels.is_empty());
        assert_eq!(
            config.internal_secret_name,
            DEFAULT_SANDBOX_INTERNAL_SECRET_NAME
        );
        assert_eq!(
            config.internal_token_key,
            DEFAULT_SANDBOX_INTERNAL_TOKEN_KEY
        );
        assert_eq!(
            config.internal_control_token_key,
            DEFAULT_SANDBOX_INTERNAL_CONTROL_TOKEN_KEY
        );
    };
}

#[test]
fn slots_to_create_respects_target_refill_and_warming_budget() {
    let config = pool_config(10, 3, 5);

    let create_count = slots_to_create(&config, 4, 6);

    assert_eq!(create_count, 1);
}

#[test]
fn slots_to_create_stops_when_open_slots_meet_target() {
    let config = pool_config(2, 3, 5);

    let create_count = slots_to_create(&config, 0, 2);

    assert_eq!(create_count, 0);
}

#[test]
fn slots_to_create_stops_when_pool_is_disabled() {
    let mut config = pool_config(10, 3, 5);
    config.enabled = false;

    let create_count = slots_to_create(&config, 0, 0);

    assert_eq!(create_count, 0);
}

#[test]
fn target_open_slots_is_zero_when_pool_is_disabled() {
    let mut config = pool_config(10, 3, 5);
    config.enabled = false;

    let target = target_open_slots(&config);

    assert_eq!(target, 0);
}

#[test]
fn slot_matches_config_requires_cached_policy_and_namespace() {
    let config = pool_config(10, 3, 5);
    let mut slot = pool_slot_created_at(OffsetDateTime::now_utc());
    slot.template_release_id = config.template_release_id;

    let matches = slot_matches_config(&slot, &config, "space");

    assert!(matches);

    slot.disk_io_limits = pplx_space_execution_spec::DiskIoLimits::try_new(
        5_000,
        slot.disk_io_limits.max_bandwidth_mib_per_sec(),
    )
    .unwrap();
    assert!(!slot_matches_config(&slot, &config, "space"));
    slot.disk_io_limits = config.disk_io_limits;

    slot.disk_mib = Some(32768);
    assert!(!slot_matches_config(&slot, &config, "space"));
    slot.disk_mib = config.disk_mib;

    slot.pod_namespace = "old-space".to_string();
    let matches = slot_matches_config(&slot, &config, "space");

    assert!(!matches);
}

#[test]
fn ready_slot_requires_matching_pod_identity() {
    let mut slot = pool_slot_created_at(OffsetDateTime::now_utc());
    slot.pod_uid = Some("pod-uid".to_string());
    slot.pod_ip = Some("10.90.0.9".to_string());
    slot.k8s_node_name = Some("worker-1".to_string());
    let mut pod = Pod {
        metadata: ObjectMeta {
            uid: Some("pod-uid".to_string()),
            ..Default::default()
        },
        spec: Some(PodSpec {
            node_name: Some("worker-1".to_string()),
            ..Default::default()
        }),
        status: Some(PodStatus {
            phase: Some("Running".to_string()),
            pod_ip: Some("10.90.0.9".to_string()),
            conditions: Some(vec![ready_condition("True")]),
            ..Default::default()
        }),
    };

    assert!(ready_slot_matches_pod(
        &slot,
        &SandboxPodView::from(pod.clone())
    ));

    pod.metadata.uid = Some("replacement-pod-uid".to_string());
    assert!(!ready_slot_matches_pod(
        &slot,
        &SandboxPodView::from(pod.clone())
    ));
}

#[tokio::test]
async fn claimable_slot_metadata_rejects_running_pod_until_sandbox_started() {
    let slot = pool_slot_created_at(OffsetDateTime::now_utc());
    let pod = running_ready_pod("pod-uid", "10.90.0.9", "worker-1");

    let metadata = claimable_slot_metadata(
        &slot,
        &SandboxPodView::from(pod.clone()),
        &FakeReadyProbe { started: false },
        "sha256:test",
        &CancellationToken::new(),
    )
    .await;

    assert!(matches!(metadata, ClaimableSlotMetadata::ProbeFailed(_)));
}

#[tokio::test]
async fn claimable_slot_metadata_accepts_started_sandbox() {
    let slot = pool_slot_created_at(OffsetDateTime::now_utc());
    let pod = running_ready_pod("pod-uid", "10.90.0.9", "worker-1");

    let metadata = claimable_slot_metadata(
        &slot,
        &SandboxPodView::from(pod.clone()),
        &FakeReadyProbe { started: true },
        "sha256:test",
        &CancellationToken::new(),
    )
    .await;

    let ClaimableSlotMetadata::Ready(metadata) = metadata else {
        panic!("started sandbox should be claimable");
    };

    assert_eq!(metadata.uid, "pod-uid");
    assert_eq!(metadata.pod_ip, "10.90.0.9");
    assert_eq!(metadata.node_name, "worker-1");
}

#[tokio::test]
async fn observe_warming_slots_retries_not_started_probe_and_promotes_slot() -> TestResult {
    // arrange

    if !pplx_space_test_env::enter_test_process(&[
        (
            "SPACE_INTERNAL_TOKEN",
            Some(std::ffi::OsStr::new("warm-pool-probe-test-token")),
        ),
        (
            "SPACE_INTERNAL_RPC_INSECURE_DEV",
            Some(std::ffi::OsStr::new("true")),
        ),
    ]) {
        return Ok(());
    }

    let db = pg_test_db().await?;
    let store = WarmPoolStore::new(Db::from(db.pool.clone()));
    let template_name = TemplateName::parse("app-runtime")?;
    let template_release_id = Uuid::now_v7();
    let config_id = Uuid::now_v7();
    let content_hash = ContentHash::new(Digest::sha256([0x42; 32]));
    seed_pool_config(
        &db.pool,
        &template_name,
        template_release_id,
        config_id,
        content_hash,
    )
    .await?;
    let pod_name = format!("space-sbx-{}-g1", Uuid::now_v7().simple());
    let slot = store
        .insert_warming_slot(NewPoolSlot {
            config_id,
            template_release_id,
            reserved_sandbox_id: SandboxId::new(),
            template_name: &template_name,
            content_hash,
            vcpu: VcpuCount::try_from_u32(2)?,
            memory: MemorySize::mib(1024)?,
            pod_name: &pod_name,
            pod_namespace: "space",
        })
        .await?;
    let worker = TestWorkerApi::spawn(vec![Fault::new(
        Code::FailedPrecondition,
        "sandbox is starting",
    )])
    .await;
    let mut pod = running_ready_pod("pod-uid", "127.0.0.1", "worker-1");
    pod.metadata.name = Some(pod_name.clone());
    pod.metadata.namespace = Some("space".to_string());
    pod.metadata.labels = Some(BTreeMap::from([
        (
            SANDBOX_POOL_ROLE_KEY.to_string(),
            SANDBOX_POOL_ROLE_WARM.to_string(),
        ),
        (
            SANDBOX_POOL_CONFIG_ID_KEY.to_string(),
            config_id.to_string(),
        ),
    ]));
    let kube = kubernetes_client_rejecting_requests(
        "cache-based warming observation made a Kubernetes request",
    );
    let (pod_store, mut pod_writer) = reflector::store();
    pod_writer.apply_watcher_event(&Event::Init);
    pod_writer.apply_watcher_event(&Event::InitApply(SandboxPodView::from(pod)));
    pod_writer.apply_watcher_event(&Event::InitDone);
    let (node_store, _) = reflector::store();
    let reconciler = Reconciler {
        kube,
        pod_cache: PodCache {
            store: pod_store,
            ready: ReflectorReady::always_ready(),
        },
        node_store,
        store: store.clone(),
        pool: Db::from(db.pool.clone()),
        // Direct is only a placeholder here: this test never reaches the substrate.
        substrate: Arc::new(Substrate::from_direct(DirectSubstrate::new(
            db.pool.clone(),
        ))),
        namespace: "space".to_string(),
        pod_config: pool_pod_config(),
        warming_slot_timeout: DEFAULT_WARMING_SLOT_TIMEOUT,
        unscheduled_warming_slot_timeout: None,
        claimed_slot_timeout: DEFAULT_CLAIMED_SLOT_TIMEOUT,
        max_concurrent_configs: DEFAULT_MAX_CONCURRENT_CONFIGS,
        create_permits: Arc::new(Semaphore::new(MAX_WARM_SLOT_CREATE_CONCURRENCY)),
        observe_permits: Arc::new(Semaphore::new(MAX_WARM_SLOT_OBSERVE_CONCURRENCY)),
        io_timeouts: ReconcileIoTimeouts {
            postgres: DEFAULT_RECONCILE_POSTGRES_IO_TIMEOUT,
            k8s: DEFAULT_RECONCILE_K8S_IO_TIMEOUT,
            grpc_substrate: DEFAULT_RECONCILE_GRPC_SUBSTRATE_IO_TIMEOUT,
        },
        ready_probe: SbxManagerWarmSlotReadyProbe {
            sandbox_proxy_port: worker.port(),
            probe_timeout: WARM_SLOT_STARTED_PROBE_TIMEOUT,
        },
        inventory_publications: Mutex::new(HashMap::new()),
        orphan_sweep: crate::warm_pool_orphan_sweep::SweepConfig::default(),
        orphan_sweep_cursor: AtomicUsize::new(0),
        config_reconcile_cursor: AtomicUsize::new(0),
        unscheduled_reap_backoff: Mutex::new(UnscheduledReapBackoffState::default()),
        receipt_backstops: Mutex::new(ReceiptBackstopState::default()),
        forward_rules_label_absence: Mutex::new(ForwardRulesLabelAbsence::default()),
        node_group_placement: disabled_node_group_placement(),
        pass_report: Mutex::new(super::PassReport::default()),
        guarded_cluster_policy_writes: pplx_space_policy_authority::GuardedClusterPolicyWrites::Off,
        shutdown_grace: None,
        shutdown_token: CancellationToken::new(),
    };
    let config = store
        .reconcilable_configs()
        .await?
        .configs
        .into_iter()
        .find(|config| config.id == config_id)
        .expect("seeded pool config is reconcilable");

    // act
    let empty = NodeHealthSnapshot::empty();
    let summary = reconciler
        .observe_warming_slots(&config, NodeEvictionScope::unobserved(&empty))
        .await?;

    // assert
    assert_eq!(summary.marked_ready_slots, 1);
    assert_eq!(worker.calls(SPACED_WAIT_READY), 2);
    let counts = store.slot_counts(config_id).await?;
    assert_eq!(counts.warming, 0);
    assert_eq!(counts.ready, 1);
    let open_slots = store.open_slots(config_id).await?;
    assert_eq!(open_slots.len(), 1);
    assert_eq!(open_slots[0].id, slot.id);
    assert_eq!(open_slots[0].state, PoolSlotState::Ready);
    assert_eq!(open_slots[0].pod_uid.as_deref(), Some("pod-uid"));
    assert_eq!(open_slots[0].pod_ip.as_deref(), Some("127.0.0.1"));
    assert_eq!(open_slots[0].k8s_node_name.as_deref(), Some("worker-1"));
    Ok(())
}

#[tokio::test]
async fn observe_warming_slots_probes_slots_concurrently_within_permit_bound() -> TestResult {
    if !pplx_space_test_env::enter_test_process(&[
        (
            "SPACE_INTERNAL_TOKEN",
            Some(std::ffi::OsStr::new("warm-pool-probe-test-token")),
        ),
        (
            "SPACE_INTERNAL_RPC_INSECURE_DEV",
            Some(std::ffi::OsStr::new("true")),
        ),
    ]) {
        return Ok(());
    }

    const SLOT_COUNT: usize = 4;
    const PERMIT_BOUND: usize = 2;

    let db = pg_test_db().await?;
    let store = WarmPoolStore::new(Db::from(db.pool.clone()));
    let template_name = TemplateName::parse("app-runtime")?;
    let template_release_id = Uuid::now_v7();
    let config_id = Uuid::now_v7();
    let content_hash = ContentHash::new(Digest::sha256([0x44; 32]));
    seed_pool_config(
        &db.pool,
        &template_name,
        template_release_id,
        config_id,
        content_hash,
    )
    .await?;
    set_pool_max_warming(&db.pool, config_id, i32::try_from(SLOT_COUNT)?).await?;

    let worker = TestWorkerApi::spawn_with_barrier(
        vec![],
        Some(Arc::new(tokio::sync::Barrier::new(PERMIT_BOUND))),
    )
    .await;
    let (pod_store, mut pod_writer) = reflector::store();
    pod_writer.apply_watcher_event(&Event::Init);
    for idx in 0..SLOT_COUNT {
        let pod_name = format!("space-sbx-{}-g1", Uuid::now_v7().simple());
        store
            .insert_warming_slot(NewPoolSlot {
                config_id,
                template_release_id,
                reserved_sandbox_id: SandboxId::new(),
                template_name: &template_name,
                content_hash,
                vcpu: VcpuCount::try_from_u32(2)?,
                memory: MemorySize::mib(1024)?,
                pod_name: &pod_name,
                pod_namespace: "space",
            })
            .await?;
        let mut pod = running_ready_pod(&format!("pod-uid-{idx}"), "127.0.0.1", "worker-1");
        pod.metadata.name = Some(pod_name);
        pod.metadata.namespace = Some("space".to_string());
        pod.metadata.labels = Some(BTreeMap::from([
            (
                SANDBOX_POOL_ROLE_KEY.to_string(),
                SANDBOX_POOL_ROLE_WARM.to_string(),
            ),
            (
                SANDBOX_POOL_CONFIG_ID_KEY.to_string(),
                config_id.to_string(),
            ),
        ]));
        pod_writer.apply_watcher_event(&Event::InitApply(SandboxPodView::from(pod)));
    }
    pod_writer.apply_watcher_event(&Event::InitDone);

    let (node_store, _) = reflector::store();
    let reconciler = Reconciler {
        kube: kubernetes_client_rejecting_requests(
            "cache-based warming observation made a Kubernetes request",
        ),
        pod_cache: PodCache {
            store: pod_store,
            ready: ReflectorReady::always_ready(),
        },
        node_store,
        store: store.clone(),
        pool: Db::from(db.pool.clone()),
        substrate: Arc::new(Substrate::from_direct(DirectSubstrate::new(
            db.pool.clone(),
        ))),
        namespace: "space".to_string(),
        pod_config: pool_pod_config(),
        warming_slot_timeout: DEFAULT_WARMING_SLOT_TIMEOUT,
        unscheduled_warming_slot_timeout: None,
        claimed_slot_timeout: DEFAULT_CLAIMED_SLOT_TIMEOUT,
        max_concurrent_configs: DEFAULT_MAX_CONCURRENT_CONFIGS,
        create_permits: Arc::new(Semaphore::new(MAX_WARM_SLOT_CREATE_CONCURRENCY)),
        observe_permits: Arc::new(Semaphore::new(PERMIT_BOUND)),
        io_timeouts: ReconcileIoTimeouts {
            postgres: DEFAULT_RECONCILE_POSTGRES_IO_TIMEOUT,
            k8s: DEFAULT_RECONCILE_K8S_IO_TIMEOUT,
            grpc_substrate: DEFAULT_RECONCILE_GRPC_SUBSTRATE_IO_TIMEOUT,
        },
        ready_probe: SbxManagerWarmSlotReadyProbe {
            sandbox_proxy_port: worker.port(),
            probe_timeout: WARM_SLOT_STARTED_PROBE_TIMEOUT,
        },
        inventory_publications: Mutex::new(HashMap::new()),
        orphan_sweep: crate::warm_pool_orphan_sweep::SweepConfig::default(),
        orphan_sweep_cursor: AtomicUsize::new(0),
        config_reconcile_cursor: AtomicUsize::new(0),
        unscheduled_reap_backoff: Mutex::new(UnscheduledReapBackoffState::default()),
        receipt_backstops: Mutex::new(ReceiptBackstopState::default()),
        forward_rules_label_absence: Mutex::new(ForwardRulesLabelAbsence::default()),
        node_group_placement: disabled_node_group_placement(),
        pass_report: Mutex::new(super::PassReport::default()),
        guarded_cluster_policy_writes: pplx_space_policy_authority::GuardedClusterPolicyWrites::Off,
        shutdown_grace: None,
        shutdown_token: CancellationToken::new(),
    };
    let config = store
        .reconcilable_configs()
        .await?
        .configs
        .into_iter()
        .find(|config| config.id == config_id)
        .expect("seeded pool config is reconcilable");

    let empty = NodeHealthSnapshot::empty();
    let summary = reconciler
        .observe_warming_slots(&config, NodeEvictionScope::unobserved(&empty))
        .await?;

    assert_eq!(summary.marked_ready_slots, SLOT_COUNT);
    assert_eq!(worker.calls(SPACED_WAIT_READY), SLOT_COUNT);
    assert_eq!(worker.peak_in_flight(), PERMIT_BOUND);
    let counts = store.slot_counts(config_id).await?;
    assert_eq!(counts.warming, 0);
    assert_eq!(counts.ready, SLOT_COUNT as i64);
    Ok(())
}

#[tokio::test]
async fn observe_warming_slots_keeps_young_slot_missing_from_cache() -> TestResult {
    let db = pg_test_db().await?;
    let store = WarmPoolStore::new(Db::from(db.pool.clone()));
    let template_name = TemplateName::parse("app-runtime")?;
    let template_release_id = Uuid::now_v7();
    let config_id = Uuid::now_v7();
    let content_hash = ContentHash::new(Digest::sha256([0x43; 32]));
    seed_pool_config(
        &db.pool,
        &template_name,
        template_release_id,
        config_id,
        content_hash,
    )
    .await?;
    store
        .insert_warming_slot(NewPoolSlot {
            config_id,
            template_release_id,
            reserved_sandbox_id: SandboxId::new(),
            template_name: &template_name,
            content_hash,
            vcpu: VcpuCount::try_from_u32(2)?,
            memory: MemorySize::mib(1024)?,
            pod_name: "space-sbx-not-yet-observed-g1",
            pod_namespace: "space",
        })
        .await?;
    let kube = kubernetes_client_rejecting_requests(
        "cache-based warming observation made a Kubernetes request",
    );
    let (pod_store, _) = reflector::store();
    let (node_store, _) = reflector::store();
    let reconciler = Reconciler {
        kube,
        pod_cache: PodCache {
            store: pod_store,
            ready: ReflectorReady::always_ready(),
        },
        node_store,
        store: store.clone(),
        pool: Db::from(db.pool.clone()),
        // Direct is only a placeholder here: this test never reaches the substrate.
        substrate: Arc::new(Substrate::from_direct(DirectSubstrate::new(
            db.pool.clone(),
        ))),
        namespace: "space".to_string(),
        pod_config: pool_pod_config(),
        warming_slot_timeout: DEFAULT_WARMING_SLOT_TIMEOUT,
        unscheduled_warming_slot_timeout: None,
        claimed_slot_timeout: DEFAULT_CLAIMED_SLOT_TIMEOUT,
        max_concurrent_configs: DEFAULT_MAX_CONCURRENT_CONFIGS,
        create_permits: Arc::new(Semaphore::new(MAX_WARM_SLOT_CREATE_CONCURRENCY)),
        observe_permits: Arc::new(Semaphore::new(MAX_WARM_SLOT_OBSERVE_CONCURRENCY)),
        io_timeouts: ReconcileIoTimeouts {
            postgres: DEFAULT_RECONCILE_POSTGRES_IO_TIMEOUT,
            k8s: DEFAULT_RECONCILE_K8S_IO_TIMEOUT,
            grpc_substrate: DEFAULT_RECONCILE_GRPC_SUBSTRATE_IO_TIMEOUT,
        },
        ready_probe: SbxManagerWarmSlotReadyProbe::new(DEFAULT_SANDBOX_PROXY_PORT),
        inventory_publications: Mutex::new(HashMap::new()),
        orphan_sweep: crate::warm_pool_orphan_sweep::SweepConfig::default(),
        orphan_sweep_cursor: AtomicUsize::new(0),
        config_reconcile_cursor: AtomicUsize::new(0),
        unscheduled_reap_backoff: Mutex::new(UnscheduledReapBackoffState::default()),
        receipt_backstops: Mutex::new(ReceiptBackstopState::default()),
        forward_rules_label_absence: Mutex::new(ForwardRulesLabelAbsence::default()),
        node_group_placement: disabled_node_group_placement(),
        pass_report: Mutex::new(super::PassReport::default()),
        guarded_cluster_policy_writes: pplx_space_policy_authority::GuardedClusterPolicyWrites::Off,
        shutdown_grace: None,
        shutdown_token: CancellationToken::new(),
    };
    let config = store
        .reconcilable_configs()
        .await?
        .configs
        .into_iter()
        .find(|config| config.id == config_id)
        .expect("seeded pool config is reconcilable");

    let empty = NodeHealthSnapshot::empty();
    let summary = reconciler
        .observe_warming_slots(&config, NodeEvictionScope::unobserved(&empty))
        .await?;

    assert_eq!(summary.deleted_missing_pods, 0);
    assert_eq!(store.slot_counts(config_id).await?.warming, 1);
    Ok(())
}

#[tokio::test]
async fn reconcile_config_refills_after_observation_failure() -> TestResult {
    let db = pg_test_db().await?;
    let store = WarmPoolStore::new(Db::from(db.pool.clone()));
    let template_name = TemplateName::parse("app-runtime")?;
    let template_release_id = Uuid::now_v7();
    let config_id = Uuid::now_v7();
    let content_hash = ContentHash::new(Digest::sha256([0x44; 32]));
    seed_pool_config(
        &db.pool,
        &template_name,
        template_release_id,
        config_id,
        content_hash,
    )
    .await?;
    set_pool_max_warming(&db.pool, config_id, 5).await?;
    let ready_slot = store
        .insert_warming_slot(NewPoolSlot {
            config_id,
            template_release_id,
            reserved_sandbox_id: SandboxId::new(),
            template_name: &template_name,
            content_hash,
            vcpu: VcpuCount::try_from_u32(2)?,
            memory: MemorySize::mib(1024)?,
            pod_name: "space-sbx-ready-but-cache-missing-g1",
            pod_namespace: "space",
        })
        .await?;
    store
        .mark_slot_ready(ready_slot.id, "pod-uid", "127.0.0.1", "worker-1")
        .await?;
    let observation_failure = Arc::new(AtomicBool::new(true));
    let reconciler = reconcile_test_reconciler(
        reconcile_kubernetes_client(Arc::clone(&observation_failure)),
        store.clone(),
        db.pool.clone(),
    );
    let mut config = seeded_pool_config(&store, config_id).await;
    config.target_ready_slots = 2;

    let summary = reconciler
        .reconcile_config(&config, &NodeHealthSnapshot::empty())
        .await?;

    assert!(
        !observation_failure.load(Ordering::SeqCst),
        "the injected ready-slot observation failure must be exercised"
    );
    assert_eq!(summary.created_slots, 1);
    assert_eq!(summary.failed_required_operations, 1);
    assert!(!summary.completed_required_operations());
    let counts = store.slot_counts(config_id).await?;
    assert_eq!(counts.ready, 0);
    assert!(
        store
            .fence_stale_unbound_claimed_slot_for_delete(ready_slot.id, Duration::ZERO)
            .await?
    );
    assert_eq!(counts.warming, 1);
    let warming_slots = store.warming_slots(config_id).await?;
    assert_eq!(warming_slots[0].template_release_id, template_release_id);
    assert_eq!(warming_slots[0].content_hash, content_hash);

    // Now fail `ObserveWarmingSlots` while another warming slot remains open,
    // verifying refill still creates the remaining deficit up to
    // `target_ready_slots` and charges surviving warming slots against worker
    // `network-slots` headroom without double-spending them.
    let surviving_warming = store
        .insert_warming_slot(NewPoolSlot {
            config_id,
            template_release_id,
            reserved_sandbox_id: SandboxId::new(),
            template_name: &template_name,
            content_hash,
            vcpu: VcpuCount::try_from_u32(2)?,
            memory: MemorySize::mib(1024)?,
            pod_name: "space-sbx-warming-surviving-g1",
            pod_namespace: "space",
        })
        .await?;
    sqlx::query(sql!(
        "UPDATE kubernetes_pool_slots
         SET created_at = NOW() - INTERVAL '11 minutes'
         WHERE id = $1"
    ))
    .bind(warming_slots[0].id)
    .execute(&db.pool)
    .await?;
    let worker_snap = |slots: &'static str| {
        super::readiness_tests::cap(
            [super::readiness_tests::wnode_slots(
                "worker-1",
                false,
                true,
                super::readiness_tests::OK,
                Some(slots),
            )],
            &pool_pod_config(),
        )
    };
    config.target_ready_slots = 3;
    config.refill_per_tick = 3;
    config.max_warming_slots = 3;
    observation_failure.store(true, Ordering::SeqCst);
    let warming_obs_summary = reconciler
        .reconcile_config(&config, &worker_snap("4"))
        .await?;
    assert!(
        !observation_failure.load(Ordering::SeqCst),
        "the injected warming-slot observation failure must be exercised"
    );
    assert_eq!(warming_obs_summary.failed_required_operations, 1);
    assert!(!warming_obs_summary.completed_required_operations());
    assert!(
        store
            .stale_unbound_claimed_slots(Duration::ZERO, 10)
            .await?
            .iter()
            .any(|slot| slot.id == warming_slots[0].id)
    );
    assert_eq!(warming_obs_summary.created_slots, 2);
    assert_eq!(store.slot_counts(config_id).await?.warming, 3);

    sqlx::query(sql!(
        "UPDATE kubernetes_pool_slots
         SET created_at = NOW() - INTERVAL '11 minutes'
         WHERE id = $1"
    ))
    .bind(surviving_warming.id)
    .execute(&db.pool)
    .await?;
    config.target_ready_slots = 5;
    config.refill_per_tick = 5;
    config.max_warming_slots = 5;
    observation_failure.store(true, Ordering::SeqCst);
    let headroom_summary = reconciler
        .reconcile_config(&config, &worker_snap("4"))
        .await?;
    assert!(!observation_failure.load(Ordering::SeqCst));
    assert_eq!(headroom_summary.failed_required_operations, 1);
    assert_eq!(
        headroom_summary.created_slots, 2,
        "2 surviving warming slots must stay charged against the 4-slot worker"
    );
    assert_eq!(store.slot_counts(config_id).await?.warming, 4);
    Ok(())
}

/// A config whose candidate set cannot be resolved must stop **growing** and
/// keep **shrinking**.
///
/// The property, in operator terms: a pool config naming a template no pooled
/// pod may host is a misconfiguration an operator has to fix, and while it
/// stands the config must not pull that template onto shared workers or fill
/// new slots. But it must still be drainable — the same tick evicts slots on
/// cordoned nodes (which node drain waits on) and deletes excess slots (which
/// is how disabling a config drains it to zero). Aborting the tick on the
/// refusal would take those away, and because an unhostable template is a
/// standing condition, it would take them away permanently.
///
/// `reconciled_slot_counts` is the discriminator: it is populated by a stage
/// that runs *after* the resolve, so its presence proves execution continued
/// past the refusal rather than merely not erroring.
#[tokio::test]
async fn reconcile_config_refused_by_placement_still_runs_teardown() -> TestResult {
    let db = pg_test_db().await?;
    let store = WarmPoolStore::new(Db::from(db.pool.clone()));
    let template_name = TemplateName::parse("acme-private-tools")?;
    let template_release_id = Uuid::now_v7();
    let config_id = Uuid::now_v7();
    let content_hash = ContentHash::new(Digest::sha256([0x51; 32]));
    seed_pool_config(
        &db.pool,
        &template_name,
        template_release_id,
        config_id,
        content_hash,
    )
    .await?;
    // Flip the template org-specific: no org-less pooled pod may host it, so
    // the warm-pool subject's candidate set is empty and the resolver fails
    // closed. Phase 2 below seeds a generic group to show the refusal is by
    // *visibility* and not merely by an empty `node_groups` table.
    pplx_space_template_store::templates::update_visibility(
        &db.pool,
        template_name.as_str(),
        TemplateVisibility::OrgSpecific,
        None,
    )
    .await?;
    let config = seeded_pool_config(&store, config_id).await;
    // One annotatable worker, so "no worker was told to pull this template" is
    // a claim the fixture can falsify. The `patched` counter is the direct
    // observation: the summary's own count would read 0 either way if the LIST
    // returned nothing.
    let patched = Arc::new(AtomicUsize::new(0));
    let reconciler = reconcile_test_reconciler_with_placement(
        reconcile_kubernetes_client_with_annotatable_worker(Arc::clone(&patched)),
        store.clone(),
        db.pool.clone(),
    );

    let summary = reconciler
        .reconcile_config(&config, &NodeHealthSnapshot::empty())
        .await
        .expect("a refused candidate set must not abort the config's tick");

    assert_eq!(
        summary.created_slots, 0,
        "a config that cannot be placed must not grow"
    );
    assert_eq!(
        summary.failed_required_operations, 1,
        "the refusal must be booked, not swallowed"
    );
    assert!(
        summary.reconciled_slot_counts.is_some(),
        "the stages after the resolve must still run, or a standing \
         misconfiguration would freeze eviction and drain forever"
    );
    assert_eq!(
        patched.load(Ordering::SeqCst),
        0,
        "an unhostable template must not be pulled onto any worker"
    );
    assert_eq!(summary.template_write_annotations, 0);
    assert_eq!(store.newest_slot_id().await?, None);

    // Phase 2 — a generic group now exists, and the template is still
    // org-specific. Nothing changes: the refusal is a property of the
    // template's visibility, not of an empty node-group table, so the
    // mechanism this test names is the one operating.
    if !pplx_space_node_group_store::insert_default_node_group(
        &db.pool,
        NodeGroupId::new(),
        &NodeGroupName::parse("workers")?,
    )
    .await?
    {
        return Err("a workers group or another default group already exists".into());
    }

    let still_refused = reconciler
        .reconcile_config(&config, &NodeHealthSnapshot::empty())
        .await
        .expect("a refused candidate set must not abort the config's tick");

    assert_eq!(still_refused.failed_required_operations, 1);
    assert_eq!(
        patched.load(Ordering::SeqCst),
        0,
        "generic capacity existing does not make an org-specific template \
         hostable by an org-less pooled pod"
    );

    // Phase 3 — the control. Same fixture, same worker, same generic group,
    // template flipped back to generic. The pull happens and the slot fills,
    // which is what makes the two zeros above evidence rather than an artifact
    // of a fixture that could never have produced a one.
    pplx_space_template_store::templates::update_visibility(
        &db.pool,
        template_name.as_str(),
        TemplateVisibility::Generic,
        None,
    )
    .await?;

    let resolvable = reconciler
        .reconcile_config(&config, &NodeHealthSnapshot::empty())
        .await
        .expect("a resolvable config reconciles");

    assert_eq!(
        patched.load(Ordering::SeqCst),
        1,
        "a resolvable config does pull its template onto the worker"
    );
    assert_eq!(
        resolvable.created_slots, 1,
        "and it does fill, so the blocked growth above was the gate's doing"
    );
    assert_eq!(resolvable.failed_required_operations, 0);
    Ok(())
}

#[tokio::test]
async fn reconcile_config_does_not_refill_when_slot_counts_fail() -> TestResult {
    let db = pg_test_db().await?;
    let store = WarmPoolStore::new(Db::from(db.pool.clone()));
    let template_name = TemplateName::parse("app-runtime")?;
    let template_release_id = Uuid::now_v7();
    let config_id = Uuid::now_v7();
    let content_hash = ContentHash::new(Digest::sha256([0x45; 32]));
    seed_pool_config(
        &db.pool,
        &template_name,
        template_release_id,
        config_id,
        content_hash,
    )
    .await?;
    let config = seeded_pool_config(&store, config_id).await;
    sqlx::query(sql!("ALTER TABLE kubernetes_pool_slots DROP COLUMN state"))
        .execute(&db.pool)
        .await?;
    let reconciler = reconcile_test_reconciler(
        reconcile_kubernetes_client(Arc::new(AtomicBool::new(false))),
        store.clone(),
        db.pool.clone(),
    );

    let err = reconciler
        .reconcile_config(&config, &NodeHealthSnapshot::empty())
        .await
        .expect_err("slot_counts failure must abort refill");

    assert!(err.to_string().contains("column \"state\" does not exist"));
    assert_eq!(store.newest_slot_id().await?, None);
    Ok(())
}

/// A policy-owned template whose retained release is the older, republished
/// one: the autoscaler's only candidate. Returns that release and its hash.
async fn seed_republished_policy_release(
    db: &TestDb,
) -> TestResult<(Uuid, ContentHash, TemplateName)> {
    let template_name = TemplateName::parse("ask-project-files")?;
    let republished_hash = ContentHash::new(Digest::sha256([0x63; 32]));
    let current_hash = ContentHash::new(Digest::sha256([0x64; 32]));
    let org_id = OrgId::new();
    seed_org(
        &db.pool,
        org_id,
        "Warm Pool Republish Test",
        format!("warm-pool-republish-test-{org_id}"),
    )
    .await?;
    insert_template(&db.pool, &template_name, org_id).await?;
    // Published and tagged in turn: the republished build first, then the
    // current one.
    let mut published = Vec::new();
    for hash in [&republished_hash, &current_hash] {
        let mut tx = db.pool.begin().await?;
        let release = pplx_space_template_release_store::registration::insert_release(
            &mut *tx,
            template_name.as_str(),
            "fc",
            &hash.to_string(),
            None,
            None,
        )
        .await?
        .ok_or("the release is already registered")?;
        tx.commit().await?;
        pplx_space_template_store::release_tags::upsert(
            &db.pool,
            release.id,
            template_name.as_str(),
            &hash.to_string(),
        )
        .await?;
        published.push(release.id);
    }
    let republished_release_id = published[0];
    pplx_space_cluster_pool::upsert_fc_warm_pool_policy(
        &db.pool,
        &pplx_space_cluster_pool::WarmPoolPolicyUpsert {
            template_name: template_name.as_str(),
            vcpu: 2,
            memory_mib: 1024,
            disk_mib: None,
            min_ready_slots: 1,
            max_ready_slots: 10,
            refill_per_tick: 1,
            max_warming_slots: 1,
            retain_releases: 1,
            disk_io_max_operations_per_sec: None,
            disk_io_max_bandwidth_mib_per_sec: None,
            enabled: true,
            reset_disk_to_template_default: false,
            reset_disk_io_to_default: false,
        },
    )
    .await?;
    pplx_space_template_store::release_tags::upsert(
        &db.pool,
        republished_release_id,
        template_name.as_str(),
        &republished_hash.to_string(),
    )
    .await?;

    Ok((republished_release_id, republished_hash, template_name))
}

/// The first open slot of the first stored config that has one.
async fn first_open_slot(store: &WarmPoolStore) -> TestResult<PoolSlot> {
    for config in store.list_configs_with_counts().await? {
        if let Some(slot) = store.open_slots(config.id).await?.into_iter().next() {
            return Ok(slot);
        }
    }
    Err("no open pool slot".into())
}

/// A reconciler over `store` that can create pool pods and never reaches the
/// substrate.
fn pool_creating_reconciler(db: &TestDb, store: &WarmPoolStore) -> Reconciler {
    let (pod_store, _) = reflector::store();
    let (node_store, _) = reflector::store();
    Reconciler {
        kube: mock_kubernetes_client_for_pool_creation(),
        pod_cache: PodCache {
            store: pod_store,
            ready: ReflectorReady::always_ready(),
        },
        node_store,
        store: store.clone(),
        pool: Db::from(db.pool.clone()),
        // Direct is only a placeholder here: these passes never reach the substrate.
        substrate: Arc::new(Substrate::from_direct(DirectSubstrate::new(
            db.pool.clone(),
        ))),
        namespace: "space".to_string(),
        pod_config: pool_pod_config(),
        warming_slot_timeout: DEFAULT_WARMING_SLOT_TIMEOUT,
        unscheduled_warming_slot_timeout: None,
        claimed_slot_timeout: DEFAULT_CLAIMED_SLOT_TIMEOUT,
        max_concurrent_configs: DEFAULT_MAX_CONCURRENT_CONFIGS,
        create_permits: Arc::new(Semaphore::new(MAX_WARM_SLOT_CREATE_CONCURRENCY)),
        observe_permits: Arc::new(Semaphore::new(MAX_WARM_SLOT_OBSERVE_CONCURRENCY)),
        io_timeouts: ReconcileIoTimeouts {
            postgres: DEFAULT_RECONCILE_POSTGRES_IO_TIMEOUT,
            k8s: DEFAULT_RECONCILE_K8S_IO_TIMEOUT,
            grpc_substrate: DEFAULT_RECONCILE_GRPC_SUBSTRATE_IO_TIMEOUT,
        },
        ready_probe: SbxManagerWarmSlotReadyProbe::new(DEFAULT_SANDBOX_PROXY_PORT),
        inventory_publications: Mutex::new(HashMap::new()),
        orphan_sweep: crate::warm_pool_orphan_sweep::SweepConfig::default(),
        orphan_sweep_cursor: AtomicUsize::new(0),
        config_reconcile_cursor: AtomicUsize::new(0),
        unscheduled_reap_backoff: Mutex::new(UnscheduledReapBackoffState::default()),
        receipt_backstops: Mutex::new(ReceiptBackstopState::default()),
        forward_rules_label_absence: Mutex::new(ForwardRulesLabelAbsence::default()),
        node_group_placement: disabled_node_group_placement(),
        pass_report: Mutex::new(super::PassReport::default()),
        guarded_cluster_policy_writes: pplx_space_policy_authority::GuardedClusterPolicyWrites::Off,
        shutdown_grace: None,
        shutdown_token: CancellationToken::new(),
    }
}

#[tokio::test]
async fn reconcile_once_starts_preparing_republished_exact_release() -> TestResult {
    let db = pg_test_db().await?;
    let store = WarmPoolStore::new(Db::from(db.pool.clone()));
    let (republished_release_id, republished_hash, template_name) =
        seed_republished_policy_release(&db).await?;
    let reconciler = pool_creating_reconciler(&db, &store);

    let summary = reconciler.reconcile_once().await?;

    assert_eq!(summary.created_slots, 1);
    let configs = store.list_configs_with_counts().await?;
    let config = configs.first().ok_or("the pass stored a pool config")?;
    let (template_release_id, target_ready_slots, enabled, managed_by) = (
        config.template_release_id,
        config.target_ready_slots,
        config.enabled,
        config.managed_by.as_str(),
    );
    assert_eq!(template_release_id, republished_release_id);
    assert_eq!(target_ready_slots, 1);
    assert!(enabled);
    assert_eq!(managed_by, "autoscaler");
    let slot = store
        .open_slots(config.id)
        .await?
        .into_iter()
        .next()
        .map(|slot| {
            (
                slot.template_release_id,
                slot.template_name.to_string(),
                slot.content_hash.to_string(),
                slot.state.as_str().to_owned(),
            )
        })
        .ok_or("the pass opened a slot")?;
    assert_eq!(
        slot,
        (
            republished_release_id,
            template_name.to_string(),
            republished_hash.to_string(),
            "warming".to_string(),
        )
    );

    Ok(())
}

/// Autoscaling runs first in a pass. When it fails, here after it wrote its
/// candidate's config, the pass still reconciles the stored configs instead of
/// ending for every template, and its report says autoscaling failed.
#[tokio::test]
async fn reconcile_once_reconciles_stored_configs_when_autoscaling_fails() -> TestResult {
    let db = pg_test_db().await?;
    let store = WarmPoolStore::new(Db::from(db.pool.clone()));
    let (republished_release_id, _, _) = seed_republished_policy_release(&db).await?;
    // Deleting retired configs is the step's last write, and it runs even when
    // nothing is retired. Nothing else in a pass deletes a pool config. An
    // UPDATE trigger would refuse the step's upsert too: Postgres fires
    // statement-level UPDATE triggers for INSERT ... ON CONFLICT DO UPDATE.
    sqlx::query(sql!(
        "CREATE FUNCTION refuse_pool_config_delete_for_test()
         RETURNS trigger
         LANGUAGE plpgsql
         AS $$
         BEGIN
             RAISE EXCEPTION 'pool config delete refused for test';
         END;
         $$"
    ))
    .execute(&db.pool)
    .await?;
    sqlx::query(sql!(
        "CREATE TRIGGER refuse_pool_config_delete_for_test
         BEFORE DELETE ON kubernetes_pool_configs
         FOR EACH STATEMENT
         EXECUTE FUNCTION refuse_pool_config_delete_for_test()"
    ))
    .execute(&db.pool)
    .await?;
    let reconciler = pool_creating_reconciler(&db, &store);

    let summary = reconciler.reconcile_once().await?;

    assert_eq!(summary.created_slots, 1);
    assert_eq!(
        reconciler.take_pass_report().autoscale,
        AutoscaleOutcome::Failed
    );
    let slot_release_id = first_open_slot(&store).await?.template_release_id;
    assert_eq!(slot_release_id, republished_release_id);

    Ok(())
}

#[test]
fn warm_slot_probe_retry_classification_treats_not_started_as_transient() {
    let timeout = WarmSlotProbeAttemptError::Timeout(ReconcileIoTimeout {
        operation: "warm-slot-started-probe",
        timeout_ms: 300,
    });
    assert_eq!(warm_slot_probe_outcome(&timeout), ProbeOutcome::Timeout);
    assert!(!is_retryable_warm_slot_probe_error(&timeout));
    assert_eq!(warm_slot_probe_failure_reason(&timeout), "probe_timeout");

    let unavailable = WarmSlotProbeAttemptError::Probe(WarmSlotProbeError::WaitReadyStatus(
        tonic::Status::unavailable("deploy blip"),
    ));
    assert_eq!(warm_slot_probe_outcome(&unavailable), ProbeOutcome::Error);
    assert!(is_retryable_warm_slot_probe_error(&unavailable));
    assert_eq!(
        warm_slot_probe_failure_reason(&unavailable),
        "wait_ready_unavailable"
    );

    let deadline_exceeded = WarmSlotProbeAttemptError::Probe(WarmSlotProbeError::WaitReadyStatus(
        tonic::Status::deadline_exceeded("deadline exceeded"),
    ));
    assert!(!is_retryable_warm_slot_probe_error(&deadline_exceeded));
    assert_eq!(
        warm_slot_probe_failure_reason(&deadline_exceeded),
        "wait_ready_deadline_exceeded"
    );

    let not_started = WarmSlotProbeAttemptError::Probe(WarmSlotProbeError::WaitReadyStatus(
        tonic::Status::failed_precondition("sandbox is starting"),
    ));
    assert_eq!(
        warm_slot_probe_outcome(&not_started),
        ProbeOutcome::NotStarted
    );
    assert!(is_retryable_warm_slot_probe_error(&not_started));
    assert_eq!(
        warm_slot_probe_failure_reason(&not_started),
        "sandbox_not_started"
    );

    let invalid_endpoint = WarmSlotProbeAttemptError::Probe(WarmSlotProbeError::InvalidEndpoint(
        WarmSlotRuntimeEndpointError::InvalidIp {
            pod_ip: "bad pod IP".to_string(),
            source: "bad pod IP".parse::<IpAddr>().unwrap_err(),
        },
    ));
    assert_eq!(
        warm_slot_probe_outcome(&invalid_endpoint),
        ProbeOutcome::Error
    );
    assert!(!is_retryable_warm_slot_probe_error(&invalid_endpoint));
}

#[test]
fn warm_slot_probe_retry_delay_desynchronizes_slots() {
    let slot_without_jitter = Uuid::from_u128(0);
    let slot_with_jitter = Uuid::from_u128(1);

    assert_eq!(
        warm_slot_probe_retry_delay(slot_without_jitter, 0),
        Duration::from_millis(40)
    );
    assert_eq!(
        warm_slot_probe_retry_delay(slot_with_jitter, 0),
        Duration::from_millis(41)
    );
    assert_ne!(
        warm_slot_probe_retry_delay(slot_without_jitter, 0),
        warm_slot_probe_retry_delay(slot_with_jitter, 0)
    );
    assert_eq!(
        warm_slot_probe_retry_delay(slot_without_jitter, 1),
        Duration::from_millis(80)
    );
}

#[test]
fn summary_add_assign_accumulates_deleted_excess_slots() {
    let mut summary = ReconcileSummary {
        template_write_annotations: 1,
        deleted_unready_pods: 5,
        deleted_excess_slots: 1,
        deleted_mismatched_slots: 3,
        deleted_cleanup_pending_slots: 9,
        ..Default::default()
    };

    summary += ReconcileSummary {
        template_write_annotations: 2,
        deleted_unready_pods: 7,
        deleted_excess_slots: 2,
        deleted_mismatched_slots: 4,
        deleted_cleanup_pending_slots: 11,
        ..Default::default()
    };

    assert_eq!(summary.template_write_annotations, 3);
    assert_eq!(summary.deleted_unready_pods, 12);
    assert_eq!(summary.deleted_excess_slots, 3);
    assert_eq!(summary.deleted_mismatched_slots, 7);
    assert_eq!(summary.deleted_cleanup_pending_slots, 20);
}

#[test]
fn summary_delete_counts_maps_every_delete_field_to_its_reason() {
    // Distinct primes per field so a swapped or dropped mapping in
    // delete_counts() can't cancel out in the assertions below.
    let summary = ReconcileSummary {
        deleted_missing_pods: 2,
        deleted_unready_pods: 3,
        deleted_excess_slots: 5,
        deleted_mismatched_slots: 7,
        deleted_stale_claimed_slots: 11,
        deleted_dead_claimed_slots: 13,
        deleted_orphaned_receipts: 23,
        deleted_cleanup_pending_slots: 17,
        deleted_cordoned_slots: 19,
        deleted_unhealthy_node_slots: 29,
        deleted_unlabeled_node_slots: 31,
        ..Default::default()
    };

    assert_eq!(
        summary.delete_counts(),
        [
            (SlotDeleteReason::MissingPod, 2),
            (SlotDeleteReason::UnreadyPod, 3),
            (SlotDeleteReason::Excess, 5),
            (SlotDeleteReason::Mismatched, 7),
            (SlotDeleteReason::StaleClaimed, 11),
            (SlotDeleteReason::DeadClaimed, 13),
            (SlotDeleteReason::OrphanedReceipt, 23),
            (SlotDeleteReason::CleanupPending, 17),
            (SlotDeleteReason::Cordoned, 19),
            (SlotDeleteReason::UnhealthyNode, 29),
            (SlotDeleteReason::UnlabeledNode, 31),
        ]
    );
    assert_eq!(
        summary.deleted_slots(),
        2 + 3 + 5 + 7 + 11 + 13 + 17 + 19 + 23 + 29 + 31
    );
}

#[test]
fn summary_add_assign_accumulates_required_operation_failures() {
    let mut summary = ReconcileSummary {
        failed_required_operations: 1,
        ..Default::default()
    };

    summary += ReconcileSummary {
        failed_required_operations: 2,
        ..Default::default()
    };

    assert_eq!(summary.failed_required_operations, 3);
    assert!(!summary.completed_required_operations());
}

#[test]
fn cleanup_pending_slot_delete_result_keeps_sweep_best_effort() {
    let slot = pool_slot_created_at(OffsetDateTime::now_utc());
    let mut summary = ReconcileSummary::default();

    Reconciler::record_cleanup_pending_slot_delete_result(
        &mut summary,
        &slot,
        Err(super::WarmPoolError::io(std::io::Error::other(
            "node-api unavailable",
        ))),
    );
    Reconciler::record_cleanup_pending_slot_delete_result(&mut summary, &slot, Ok(false));
    Reconciler::record_cleanup_pending_slot_delete_result(&mut summary, &slot, Ok(true));

    assert_eq!(summary.deleted_cleanup_pending_slots, 1);
}

#[tokio::test]
async fn cleanup_pending_slot_batch_attempts_remaining_slots_after_delete_failure() {
    let failed = cleanup_pending_slot(
        "019e6040-4a23-7472-bf54-d1feb6f0d201",
        "019e6040-5356-72a0-a1da-c3360aa8d43b",
        "space-sbx-failed-g1",
    );
    let skipped = cleanup_pending_slot(
        "019e6040-59c0-7551-866f-f5f39196c79d",
        "019e6040-601a-7196-bef6-d2762c6a9a60",
        "space-sbx-skipped-g1",
    );
    let deleted = cleanup_pending_slot(
        "019e6040-68c4-75b5-9817-6a76d6922058",
        "019e6040-6e6f-72fc-8420-2f71aef7c7a7",
        "space-sbx-deleted-g1",
    );
    let mut outcomes: VecDeque<Result<bool, super::WarmPoolError>> = VecDeque::from([
        Err(super::WarmPoolError::io(std::io::Error::other(
            "node-api unavailable",
        ))),
        Ok(false),
        Ok(true),
    ]);
    let mut attempted = Vec::new();

    let summary = Reconciler::delete_cleanup_pending_slot_batch(
        vec![failed.clone(), skipped.clone(), deleted.clone()],
        |slot| {
            attempted.push(slot.id);
            let result = outcomes.pop_front().expect("one outcome per slot");
            async move { result }
        },
    )
    .await;

    assert!(outcomes.is_empty());
    assert_eq!(attempted, vec![failed.id, skipped.id, deleted.id]);
    assert_eq!(summary.deleted_cleanup_pending_slots, 1);
}

#[tokio::test(start_paused = true)]
async fn cleanup_pending_slot_batch_attempts_remaining_slots_after_timeout() {
    let timed_out = cleanup_pending_slot(
        "019e6040-4a23-7472-bf54-d1feb6f0d201",
        "019e6040-5356-72a0-a1da-c3360aa8d43b",
        "space-sbx-timed-out-g1",
    );
    let deleted = cleanup_pending_slot(
        "019e6040-68c4-75b5-9817-6a76d6922058",
        "019e6040-6e6f-72fc-8420-2f71aef7c7a7",
        "space-sbx-deleted-g1",
    );
    let mut attempted = Vec::new();

    let summary = Reconciler::delete_cleanup_pending_slot_batch(
        vec![timed_out.clone(), deleted.clone()],
        |slot| {
            attempted.push(slot.id);
            async move {
                if slot.id == timed_out.id {
                    return super::timed_io(
                        "test-cleanup-timeout",
                        Duration::from_millis(1),
                        async {
                            tokio::time::sleep(Duration::from_secs(1)).await;
                            Ok::<bool, std::io::Error>(true)
                        },
                    )
                    .await
                    .map_err(Into::into);
                }

                Ok(true)
            }
        },
    )
    .await;

    assert_eq!(attempted, vec![timed_out.id, deleted.id]);
    assert_eq!(summary.deleted_cleanup_pending_slots, 1);
}

#[tokio::test]
async fn stale_claimed_slot_batch_attempts_remaining_slots_after_delete_failure() {
    let failed = claimed_slot(
        "019e6040-4a23-7472-bf54-d1feb6f0d201",
        "019e6040-5356-72a0-a1da-c3360aa8d43b",
        "space-sbx-failed-g1",
    );
    let skipped = claimed_slot(
        "019e6040-59c0-7551-866f-f5f39196c79d",
        "019e6040-601a-7196-bef6-d2762c6a9a60",
        "space-sbx-skipped-g1",
    );
    let deleted = claimed_slot(
        "019e6040-68c4-75b5-9817-6a76d6922058",
        "019e6040-6e6f-72fc-8420-2f71aef7c7a7",
        "space-sbx-deleted-g1",
    );
    let mut outcomes: VecDeque<Result<bool, super::WarmPoolError>> = VecDeque::from([
        Err(super::WarmPoolError::io(std::io::Error::other(
            "k8s delete timed out",
        ))),
        Ok(false),
        Ok(true),
    ]);
    let mut attempted = Vec::new();

    let summary = Reconciler::delete_stale_claimed_slot_batch(
        vec![failed.clone(), skipped.clone(), deleted.clone()],
        |slot| {
            attempted.push(slot.id);
            let result = outcomes.pop_front().expect("one outcome per slot");
            async move { result }
        },
    )
    .await;

    assert!(outcomes.is_empty());
    assert_eq!(attempted, vec![failed.id, skipped.id, deleted.id]);
    assert_eq!(summary.deleted_stale_claimed_slots, 1);
}

#[tokio::test]
async fn reap_stale_claimed_slot_runs_recheck_then_pod_delete_then_row_finalize() {
    let events = std::cell::RefCell::new(Vec::new());

    let deleted = Reconciler::reap_stale_claimed_slot(
        || async {
            events.borrow_mut().push("recheck");
            Ok(true)
        },
        || async {
            events.borrow_mut().push("delete-pod");
            Ok(())
        },
        || async {
            events.borrow_mut().push("finalize-row");
            Ok(true)
        },
    )
    .await
    .expect("reap succeeds");

    assert!(deleted);
    assert_eq!(
        *events.borrow(),
        vec!["recheck", "delete-pod", "finalize-row"],
    );
}

#[tokio::test]
async fn reap_stale_claimed_slot_skips_pod_delete_when_recheck_fails() {
    let deleted = Reconciler::reap_stale_claimed_slot(
        || async { Ok(false) },
        || async { panic!("pod delete must not run when the recheck fails") },
        || async { panic!("row finalize must not run when the recheck fails") },
    )
    .await
    .expect("skipped reap is not an error");

    assert!(!deleted);
}

#[tokio::test]
async fn reap_stale_claimed_slot_keeps_row_when_pod_delete_fails() {
    let error = Reconciler::reap_stale_claimed_slot(
        || async { Ok(true) },
        || async {
            Err(super::WarmPoolError::io(std::io::Error::other(
                "k8s api unavailable",
            )))
        },
        || async { panic!("row finalize must not run when the pod delete fails") },
    )
    .await
    .unwrap_err();

    assert!(error.to_string().contains("k8s api unavailable"));
}

#[tokio::test]
async fn reap_stale_claimed_slot_reports_skip_when_locked_verify_fails() {
    let deleted = Reconciler::reap_stale_claimed_slot(
        || async { Ok(true) },
        || async { Ok(()) },
        || async { Ok(false) },
    )
    .await
    .expect("skipped finalize is not an error");

    assert!(!deleted);
}

#[test]
fn template_write_request_targets_exact_pool_release_digest() {
    let config = pool_config(10, 3, 5);

    let request = template_write_request(&config);

    assert_eq!(request.to_string(), format!("seed@{}", config.content_hash));
}

/// With the environment placement gate on, a pool of a twin asks nodes for
/// that environment's build and counts only its partition's presence label;
/// otherwise the write is the digest in any partition, as before twins.
#[test]
fn a_pool_requiring_its_environment_asks_nodes_for_that_environment_s_build() {
    let config = pool_config(10, 3, 5);
    let environment: pplx_space_execution_spec::EnvironmentReference =
        format!("sha256:{}", "e".repeat(64)).parse().unwrap();
    let request = template_write_request(&config);

    let unbound = template_write_target(&config, None);
    assert_eq!(
        unbound,
        TemplateWriteTarget {
            presence_label: template_build_presence_label_key(
                config.template_name.as_str(),
                &config.content_hash.to_string(),
            ),
            annotation_key: template_write_annotation_key_for(&request),
            annotation_value: request.to_string(),
            environment: None,
        }
    );

    let bound = template_write_target(&config, Some(environment));
    let write = TemplateEnvironmentWrite::new(request, environment).unwrap();
    assert_eq!(
        bound,
        TemplateWriteTarget {
            presence_label: pplx_space_sandbox_pod::template_partition_presence_label_key(
                config.template_name.as_str(),
                &config.content_hash.to_string(),
                PodEnvironment {
                    reference: environment,
                    required: true,
                }
                .cache_partition(),
            ),
            annotation_key: write.annotation_key(),
            annotation_value: write.annotation_value(),
            environment: Some(environment),
        }
    );
    // A node publishing the environment and holding only another
    // partition's build of the digest still needs the write. One that
    // doesn't publish it isn't asked: no pod requiring it lands there.
    let pod_config = pool_pod_config();
    let environment_label = pplx_space_sandbox_pod::environment_label_key(&environment);
    let node = |publishes: bool| {
        let mut labels = vec![
            (
                pod_config.sandbox_node_selector_key.as_str(),
                pod_config.sandbox_node_selector_value.as_str(),
            ),
            (
                unbound.presence_label.as_str(),
                TEMPLATE_PRESENT_LABEL_VALUE,
            ),
        ];
        if publishes {
            labels.push((
                environment_label.as_str(),
                pplx_space_sandbox_pod::ENVIRONMENT_USABLE_LABEL_VALUE,
            ));
        }
        node_with_metadata(labels, [])
    };
    assert!(needs_template_write_annotation(
        &node(true),
        &pod_config,
        &bound
    ));
    assert!(!needs_template_write_annotation(
        &node(false),
        &pod_config,
        &bound
    ));
    // The write of the digest in any partition doesn't depend on it.
    let unscoped = TemplateWriteTarget {
        presence_label: bound.presence_label.clone(),
        ..unbound
    };
    assert!(needs_template_write_annotation(
        &node(false),
        &pod_config,
        &unscoped
    ));
}

#[test]
fn template_write_node_list_params_filters_to_sandbox_nodes() {
    let pod_config = pool_pod_config();

    let params = template_write_node_list_params(&pod_config);

    assert_eq!(
        params.label_selector.as_deref(),
        Some("space.pplx.net/node-pool=workers")
    );
}

#[test]
fn cached_warm_pods_by_name_filters_to_pool_config() {
    let config = pool_config(10, 3, 5);
    let mut other_config = pool_config(10, 3, 5);
    other_config.id = Uuid::from_str("019e6040-0f0f-7296-b521-a1043e0ff49b").unwrap();
    let config_id = config.id.to_string();
    let other_config_id = other_config.id.to_string();
    let (pod_store, mut pod_writer) = reflector::store::<SandboxPodView>();
    pod_writer.apply_watcher_event(&Event::Init);
    pod_writer.apply_watcher_event(&Event::InitApply(SandboxPodView::from(pod_with_labels(
        "matching-warm",
        [
            (SANDBOX_POOL_ROLE_KEY, SANDBOX_POOL_ROLE_WARM),
            (SANDBOX_POOL_CONFIG_ID_KEY, config_id.as_str()),
        ],
    ))));
    pod_writer.apply_watcher_event(&Event::InitApply(SandboxPodView::from(pod_with_labels(
        "other-config-warm",
        [
            (SANDBOX_POOL_ROLE_KEY, SANDBOX_POOL_ROLE_WARM),
            (SANDBOX_POOL_CONFIG_ID_KEY, other_config_id.as_str()),
        ],
    ))));
    pod_writer.apply_watcher_event(&Event::InitApply(SandboxPodView::from(pod_with_labels(
        "matching-config-non-warm",
        [
            (SANDBOX_POOL_ROLE_KEY, "claimed"),
            (SANDBOX_POOL_CONFIG_ID_KEY, config_id.as_str()),
        ],
    ))));
    pod_writer.apply_watcher_event(&Event::InitDone);

    let pods = cached_warm_pods_by_name(&pod_store, &config);

    assert!(pods.contains_key("matching-warm"));
    assert!(!pods.contains_key("other-config-warm"));
    assert!(!pods.contains_key("matching-config-non-warm"));
}

#[test]
fn cached_cordoned_node_names_filters_reflector_state() {
    let (node_store, mut node_writer) = reflector::store::<Node>();
    node_writer.apply_watcher_event(&Event::Init);
    node_writer.apply_watcher_event(&Event::InitApply(node_with_name_and_unschedulable(
        "cordoned-worker",
        Some(true),
    )));
    node_writer.apply_watcher_event(&Event::InitApply(node_with_name_and_unschedulable(
        "schedulable-worker",
        Some(false),
    )));
    node_writer.apply_watcher_event(&Event::InitApply(node_with_name_and_unschedulable(
        "unset-worker",
        None,
    )));
    node_writer.apply_watcher_event(&Event::InitDone);

    let cfg = pool_pod_config();
    let (pod_store, _) = reflector::store();
    let snap = NodeHealthSnapshot::capture(&node_store, &pod_store, &cfg);
    let reason = |n| snap.eviction_reason(n, &cfg, false, None, None, false);
    assert_eq!(
        reason("cordoned-worker"),
        Some(UnhealthyNodeReason::Cordoned)
    );
    assert_eq!(reason("schedulable-worker"), None);
    assert_eq!(reason("unset-worker"), None);
}

#[test]
fn matching_node_without_template_presence_needs_template_write_annotation() {
    let config = pool_config(10, 3, 5);
    let pod_config = pool_pod_config();
    let target = template_write_target(&config, None);
    let node = node_with_metadata(
        [(
            pod_config.sandbox_node_selector_key.as_str(),
            pod_config.sandbox_node_selector_value.as_str(),
        )],
        [],
    );

    assert!(needs_template_write_annotation(&node, &pod_config, &target,));
}

#[test]
fn node_with_template_presence_does_not_need_template_write_annotation() {
    let config = pool_config(10, 3, 5);
    let pod_config = pool_pod_config();
    let target = template_write_target(&config, None);
    let node = node_with_metadata(
        [
            (
                pod_config.sandbox_node_selector_key.as_str(),
                pod_config.sandbox_node_selector_value.as_str(),
            ),
            (target.presence_label.as_str(), TEMPLATE_PRESENT_LABEL_VALUE),
        ],
        [],
    );

    assert!(!needs_template_write_annotation(
        &node,
        &pod_config,
        &target,
    ));
}

#[test]
fn node_with_existing_matching_template_write_annotation_is_current() {
    let config = pool_config(10, 3, 5);
    let pod_config = pool_pod_config();
    let target = template_write_target(&config, None);
    let node = node_with_metadata(
        [(
            pod_config.sandbox_node_selector_key.as_str(),
            pod_config.sandbox_node_selector_value.as_str(),
        )],
        [(
            target.annotation_key.as_str(),
            target.annotation_value.as_str(),
        )],
    );

    assert!(!needs_template_write_annotation(
        &node,
        &pod_config,
        &target,
    ));
}

#[test]
fn unready_warming_pod_deletion_keeps_young_pending_pods() {
    let slot = pool_slot_created_at(OffsetDateTime::now_utc());
    let pod = pod_with_phase("Pending");

    let should_delete = should_delete_unready_warming_pod(
        &SandboxPodView::from(pod.clone()),
        &slot,
        super::DEFAULT_WARMING_SLOT_TIMEOUT,
    );

    assert!(!should_delete);
}

#[test]
fn unready_warming_pod_deletion_removes_old_pending_pods() {
    let slot = pool_slot_created_at(OffsetDateTime::now_utc() - TimeDuration::minutes(11));
    let pod = pod_with_phase("Pending");

    let should_delete = should_delete_unready_warming_pod(
        &SandboxPodView::from(pod.clone()),
        &slot,
        super::DEFAULT_WARMING_SLOT_TIMEOUT,
    );

    assert!(should_delete);
}

#[test]
fn unready_warming_pod_deletion_removes_failed_pods() {
    let slot = pool_slot_created_at(OffsetDateTime::now_utc());
    let pod = pod_with_phase("Failed");

    let should_delete = should_delete_unready_warming_pod(
        &SandboxPodView::from(pod.clone()),
        &slot,
        super::DEFAULT_WARMING_SLOT_TIMEOUT,
    );

    assert!(should_delete);
}

#[test]
fn reconcile_config_stage_or_continue_marks_failure_and_returns_empty_work() {
    let config = pool_config(10, 3, 5);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let reconciler = reconcile_stage_test_reconciler(&runtime);

    let summary = runtime
        .block_on(reconciler.reconcile_config_stage_or_continue(
            &config,
            super::ConfigStage::ObserveWarmingSlots,
            async {
                Err(super::WarmPoolError::io(std::io::Error::other(
                    "transient stage failure",
                )))
            },
        ))
        .expect("non-shutdown stage error should degrade to failed_required_operations");

    assert_eq!(
        summary,
        ReconcileSummary {
            failed_required_operations: 1,
            ..Default::default()
        }
    );
    assert!(!summary.completed_required_operations());
}

pub(super) fn pool_config(
    target_ready_slots: i32,
    refill_per_tick: i32,
    max_warming_slots: i32,
) -> PoolConfig {
    pool_config_with_id_and_limits(
        "019e5f3d-9f9f-7e90-9fdb-c944972bbff5",
        "seed",
        target_ready_slots,
        refill_per_tick,
        max_warming_slots,
    )
}

fn pool_config_with_id(id: &str, template_name: &str) -> PoolConfig {
    pool_config_with_id_and_limits(id, template_name, 10, 3, 5)
}

fn pool_config_with_id_and_limits(
    id: &str,
    template_name: &str,
    target_ready_slots: i32,
    refill_per_tick: i32,
    max_warming_slots: i32,
) -> PoolConfig {
    let now = OffsetDateTime::now_utc();
    PoolConfig {
        id: Uuid::from_str(id).unwrap(),
        template_release_id: Uuid::from_str("019e5f3d-a31d-7442-9075-85f654c148f7").unwrap(),
        template_name: TemplateName::parse(template_name).unwrap(),
        content_hash: ContentHash::new(Digest::sha256([0x11; 32])),
        vcpu: VcpuCount::try_from_u32(2).unwrap(),
        memory: MemorySize::mib(1024).unwrap(),
        disk_mib: None,
        disk_io_limits: Default::default(),
        target_ready_slots,
        refill_per_tick,
        max_warming_slots,
        namespace: "space".to_string(),
        enabled: true,
        encryptable: false,
        managed_by: pplx_space_cluster_pool::PoolConfigOwner::Manual,
        created_at: now,
        updated_at: now,
    }
}

/// A rogue-enabled encryptable config (only reachable out of band today) must
/// drain, not fill: members would boot plaintext and be claimable only by
/// encrypted creates.
#[test]
fn target_open_slots_is_zero_for_encryptable_configs() {
    let mut config = pool_config(5, 1, 2);
    assert_eq!(target_open_slots(&config), 5);

    config.encryptable = true;
    assert_eq!(target_open_slots(&config), 0);
}

pub(super) fn pool_pod_config() -> SandboxPodConfigValues {
    SandboxPodConfigValues {
        sandbox_image: DEFAULT_SANDBOX_POD_IMAGE.to_string(),
        runtime_class_name: DEFAULT_SANDBOX_RUNTIME_CLASS.to_string(),
        sandbox_node_selector_key: "space.pplx.net/node-pool".to_string(),
        sandbox_node_selector_value: "workers".to_string(),
        extra_node_selector_labels: BTreeMap::new(),
        internal_secret_name: DEFAULT_SANDBOX_INTERNAL_SECRET_NAME.to_string(),
        internal_token_key: DEFAULT_SANDBOX_INTERNAL_TOKEN_KEY.to_string(),
        internal_control_token_key: DEFAULT_SANDBOX_INTERNAL_CONTROL_TOKEN_KEY.to_string(),
        ..SandboxPodConfigValues::default()
    }
}

fn node_with_metadata<'a>(
    labels: impl IntoIterator<Item = (&'a str, &'a str)>,
    annotations: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> Node {
    Node {
        metadata: ObjectMeta {
            name: Some("worker-1".to_string()),
            labels: Some(
                labels
                    .into_iter()
                    .map(|(key, value)| (key.to_string(), value.to_string()))
                    .collect::<BTreeMap<_, _>>(),
            ),
            annotations: Some(
                annotations
                    .into_iter()
                    .map(|(key, value)| (key.to_string(), value.to_string()))
                    .collect::<BTreeMap<_, _>>(),
            ),
            ..Default::default()
        },
        ..Default::default()
    }
}

fn pod_with_labels<'a>(name: &str, labels: impl IntoIterator<Item = (&'a str, &'a str)>) -> Pod {
    Pod {
        metadata: ObjectMeta {
            name: Some(name.to_string()),
            labels: Some(
                labels
                    .into_iter()
                    .map(|(key, value)| (key.to_string(), value.to_string()))
                    .collect::<BTreeMap<_, _>>(),
            ),
            ..Default::default()
        },
        ..Default::default()
    }
}

pub(super) fn pool_slot_created_at(created_at: OffsetDateTime) -> PoolSlot {
    PoolSlot {
        id: Uuid::from_str("019e5f46-5374-7e42-b1e3-a604b80a4a62").unwrap(),
        config_id: Uuid::from_str("019e5f46-5889-76d1-af26-815258e35f40").unwrap(),
        template_release_id: Uuid::from_str("019e5f46-5ae8-7123-82e3-4273cc150730").unwrap(),
        reserved_sandbox_id: SandboxId::from_uuid(
            Uuid::from_str("019e5f46-5d30-7700-baf8-5a774c185a67").unwrap(),
        ),
        template_name: TemplateName::parse("seed").unwrap(),
        content_hash: ContentHash::new(Digest::sha256([0x11; 32])),
        vcpu: VcpuCount::try_from_u32(2).unwrap(),
        memory: MemorySize::mib(1024).unwrap(),
        disk_mib: None,
        disk_io_limits: Default::default(),
        pod_name: "space-sbx-test-g1".to_string(),
        pod_namespace: "space".to_string(),
        pod_uid: None,
        pod_ip: None,
        k8s_node_name: None,
        state: pplx_space_cluster_pool::PoolSlotState::Warming,
        claim_id: None,
        ready_at: None,
        claimed_at: None,
        created_at,
        updated_at: created_at,
    }
}

fn cleanup_pending_slot(slot_id: &str, sandbox_id: &str, pod_name: &str) -> PoolSlot {
    let mut slot = pool_slot_created_at(OffsetDateTime::now_utc());
    slot.id = Uuid::from_str(slot_id).unwrap();
    slot.reserved_sandbox_id = SandboxId::from_uuid(Uuid::from_str(sandbox_id).unwrap());
    slot.pod_name = pod_name.to_string();
    slot.state = pplx_space_cluster_pool::PoolSlotState::CleanupPending;
    slot
}

fn claimed_slot(slot_id: &str, sandbox_id: &str, pod_name: &str) -> PoolSlot {
    let mut slot = pool_slot_created_at(OffsetDateTime::now_utc());
    slot.id = Uuid::from_str(slot_id).unwrap();
    slot.reserved_sandbox_id = SandboxId::from_uuid(Uuid::from_str(sandbox_id).unwrap());
    slot.pod_name = pod_name.to_string();
    slot.state = pplx_space_cluster_pool::PoolSlotState::Claimed;
    slot
}

fn pod_with_phase(phase: &str) -> Pod {
    Pod {
        metadata: ObjectMeta::default(),
        status: Some(PodStatus {
            phase: Some(phase.to_string()),
            ..Default::default()
        }),
        ..Default::default()
    }
}

pub(super) fn running_ready_pod(uid: &str, pod_ip: &str, node_name: &str) -> Pod {
    Pod {
        metadata: ObjectMeta {
            uid: Some(uid.to_string()),
            ..Default::default()
        },
        spec: Some(PodSpec {
            node_name: Some(node_name.to_string()),
            ..Default::default()
        }),
        status: Some(PodStatus {
            phase: Some("Running".to_string()),
            pod_ip: Some(pod_ip.to_string()),
            conditions: Some(vec![ready_condition("True")]),
            ..Default::default()
        }),
    }
}

fn ready_condition(status: &str) -> PodCondition {
    PodCondition {
        type_: "Ready".to_string(),
        status: status.to_string(),
        ..Default::default()
    }
}

struct FakeReadyProbe {
    started: bool,
}

impl WarmSlotReadyProbe for FakeReadyProbe {
    async fn slot_started(
        &self,
        _slot: &PoolSlot,
        _metadata: &crate::pod::ReadyPodMetadata,
        _content_hash: &str,
        _shutdown_token: &CancellationToken,
    ) -> WarmSlotProbeResult {
        if self.started {
            WarmSlotProbeResult::Started
        } else {
            WarmSlotProbeResult::NotReady
        }
    }
}

fn node_with_unschedulable(unschedulable: Option<bool>) -> Node {
    Node {
        spec: Some(k8s_openapi::api::core::v1::NodeSpec {
            unschedulable,
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn node_with_name_and_unschedulable(name: &str, unschedulable: Option<bool>) -> Node {
    let mut node = node_with_unschedulable(unschedulable);
    node.metadata.name = Some(name.to_string());
    node
}

#[test]
fn node_is_cordoned_true_only_when_unschedulable_set() {
    assert!(node_is_cordoned(&node_with_unschedulable(Some(true))));
}

#[test]
fn node_is_cordoned_false_when_schedulable_unset_or_no_spec() {
    // Explicit `false`, absent field, and a missing spec entirely all
    // mean schedulable — warm capacity must NOT be evicted off them.
    assert!(!node_is_cordoned(&node_with_unschedulable(Some(false))));
    assert!(!node_is_cordoned(&node_with_unschedulable(None)));
    assert!(!node_is_cordoned(&Node::default()));
}

#[tokio::test]
async fn create_warming_slots_bounds_in_flight_concurrency() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    const CONCURRENCY: usize = 4;
    const CREATE_COUNT: usize = 20;
    let in_flight = Arc::new(AtomicUsize::new(0));
    let peak_in_flight = Arc::new(AtomicUsize::new(0));

    let results = super::create_warming_slots(CREATE_COUNT, CONCURRENCY, || {
        let in_flight = Arc::clone(&in_flight);
        let peak_in_flight = Arc::clone(&peak_in_flight);
        async move {
            let current = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            peak_in_flight.fetch_max(current, Ordering::SeqCst);
            // Yield so the scheduler fills the buffer before any create
            // completes, exposing the true peak concurrency.
            tokio::task::yield_now().await;
            in_flight.fetch_sub(1, Ordering::SeqCst);
            Ok::<(), super::WarmPoolError>(())
        }
    })
    .await;

    assert_eq!(results.len(), CREATE_COUNT);
    assert!(results.iter().all(Result::is_ok));
    // More work than the bound, so concurrency saturates at exactly the
    // bound and never exceeds it.
    assert_eq!(peak_in_flight.load(Ordering::SeqCst), CONCURRENCY);
}

#[tokio::test]
async fn create_permits_bound_in_flight_creates_across_config_batches() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Semaphore;

    const CREATE_COUNT: usize = 10;
    const PER_CONFIG_CONCURRENCY: usize = 10;
    const GLOBAL_CONCURRENCY: usize = 3;
    let permits = Arc::new(Semaphore::new(GLOBAL_CONCURRENCY));
    let in_flight = Arc::new(AtomicUsize::new(0));
    let peak_in_flight = Arc::new(AtomicUsize::new(0));

    let run_batch = || {
        let permits = Arc::clone(&permits);
        let in_flight = Arc::clone(&in_flight);
        let peak_in_flight = Arc::clone(&peak_in_flight);
        async move {
            super::create_warming_slots(CREATE_COUNT, PER_CONFIG_CONCURRENCY, || {
                let permits = Arc::clone(&permits);
                let in_flight = Arc::clone(&in_flight);
                let peak_in_flight = Arc::clone(&peak_in_flight);
                async move {
                    super::with_create_permit(permits.as_ref(), async {
                        let current = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                        peak_in_flight.fetch_max(current, Ordering::SeqCst);
                        tokio::task::yield_now().await;
                        in_flight.fetch_sub(1, Ordering::SeqCst);
                        Ok::<(), super::WarmPoolError>(())
                    })
                    .await
                }
            })
            .await
        }
    };

    let (left, right) = tokio::join!(run_batch(), run_batch());

    assert_eq!(left.len() + right.len(), CREATE_COUNT * 2);
    assert!(left.iter().chain(right.iter()).all(Result::is_ok));
    assert_eq!(peak_in_flight.load(Ordering::SeqCst), GLOBAL_CONCURRENCY);
}

#[tokio::test]
async fn create_warming_slots_returns_every_result_on_partial_failure() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let attempts = Arc::new(AtomicUsize::new(0));
    let results = super::create_warming_slots(6, 3, || {
        let attempts = Arc::clone(&attempts);
        async move {
            let n = attempts.fetch_add(1, Ordering::SeqCst);
            if n.is_multiple_of(2) {
                return Err(super::WarmPoolError::io(std::io::Error::other(format!(
                    "slot {n} failed"
                ))));
            }
            Ok(n)
        }
    })
    .await;

    // A failing slot is surfaced as an Err, not propagated: the whole
    // batch still runs and every outcome comes back for the caller to
    // aggregate.
    assert_eq!(results.len(), 6);
    assert_eq!(results.iter().filter(|result| result.is_ok()).count(), 3);
    assert_eq!(results.iter().filter(|result| result.is_err()).count(), 3);
}

#[tokio::test]
async fn create_warming_slots_does_nothing_when_count_is_zero() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let calls = Arc::new(AtomicUsize::new(0));
    let results = super::create_warming_slots(0, 8, || {
        let calls = Arc::clone(&calls);
        async move {
            calls.fetch_add(1, Ordering::SeqCst);
            Ok::<(), super::WarmPoolError>(())
        }
    })
    .await;

    assert!(results.is_empty());
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn reconcile_configs_runs_configs_concurrently_and_isolates_failures() {
    use std::sync::Arc;
    use tokio::sync::{Notify, mpsc};

    let slow = pool_config_with_id("019e6040-1111-7111-8111-111111111111", "slow-template");
    let failed = pool_config_with_id("019e6040-2222-7222-8222-222222222222", "failed-template");
    let fast = pool_config_with_id("019e6040-3333-7333-8333-333333333333", "fast-template");
    let slow_id = slow.id;
    let failed_id = failed.id;
    let fast_id = fast.id;
    let slow_started = Arc::new(Notify::new());
    let release_slow = Arc::new(Notify::new());
    let (completed_tx, mut completed_rx) = mpsc::unbounded_channel();

    let handle = tokio::spawn({
        let slow_started = Arc::clone(&slow_started);
        let release_slow = Arc::clone(&release_slow);
        async move {
            super::reconcile_configs(vec![slow, failed, fast], 2, move |config| {
                let slow_started = Arc::clone(&slow_started);
                let release_slow = Arc::clone(&release_slow);
                let completed_tx = completed_tx.clone();
                async move {
                    if config.id == slow_id {
                        slow_started.notify_one();
                        release_slow.notified().await;
                        completed_tx.send(config.id).unwrap();
                        return Ok((
                            ReconcileSummary {
                                created_slots: 1,
                                ..Default::default()
                            },
                            None,
                        ));
                    }

                    completed_tx.send(config.id).unwrap();
                    if config.id == failed_id {
                        return Err(super::WarmPoolError::io(std::io::Error::other(
                            "config-local failure",
                        )));
                    }

                    Ok((
                        ReconcileSummary {
                            marked_ready_slots: 1,
                            ..Default::default()
                        },
                        None,
                    ))
                }
            })
            .await
        }
    });

    slow_started.notified().await;
    let completed_before_slow = [completed_rx.recv().await, completed_rx.recv().await];
    assert_eq!(
        completed_before_slow
            .into_iter()
            .collect::<Option<Vec<_>>>()
            .unwrap(),
        vec![failed_id, fast_id]
    );

    release_slow.notify_one();
    let results = handle.await.unwrap();
    let mut summary = ReconcileSummary::default();
    let mut failed_configs = Vec::new();
    for config_result in results {
        let (config, result) = config_result.into_parts();
        match result {
            Ok(config_summary) => summary += config_summary,
            Err(_) => failed_configs.push(config.id),
        }
    }

    assert_eq!(completed_rx.recv().await, Some(slow_id));
    assert_eq!(failed_configs, vec![failed_id]);
    assert_eq!(
        summary,
        ReconcileSummary {
            created_slots: 1,
            marked_ready_slots: 1,
            ..Default::default()
        }
    );
}

/// Inside the cadence interval the receipt backstops must be a pure no-op —
/// the fixture's lazy pool never connects, so any Postgres round trip here
/// fails the test.
#[tokio::test]
async fn receipt_backstops_are_noops_inside_the_cadence_interval() {
    let reconciler = reconcile_stage_test_reconciler_inner();
    {
        let mut state = reconciler.receipt_backstops.lock().unwrap();
        state.last_run = Some(Instant::now());
        state.dead_claimed_lap = Some(BackstopLap {
            cursor: Uuid::now_v7(),
            high_water: Uuid::now_v7(),
        });
    }

    let summary = reconciler
        .sweep_receipt_backstops()
        .await
        .expect("gated sweep must not touch the database");

    assert_eq!(summary, ReconcileSummary::default());
    let state = reconciler.receipt_backstops.lock().unwrap();
    assert!(
        state.dead_claimed_lap.is_some(),
        "a gated tick must not move the sweep lap"
    );
}

/// A refill hands the config's environment to the pods it creates: with the
/// gate on, a warm pod of a bound release records the release's environment
/// and requires its label.
#[tokio::test]
async fn refill_creates_pool_pods_that_require_the_release_environment() -> TestResult {
    use pplx_space_control_plane::controllers::substrate::environment_placement::EnvironmentPlacementGate;
    const E1: &str = "sha256:1111111111111111111111111111111111111111111111111111111111111111";
    let db = pg_test_db().await?;
    let store = WarmPoolStore::new(Db::from(db.pool.clone()));
    let template_name = TemplateName::parse("app-runtime")?;
    let template_release_id = Uuid::now_v7();
    let config_id = Uuid::now_v7();
    seed_pool_config(
        &db.pool,
        &template_name,
        template_release_id,
        config_id,
        ContentHash::new(Digest::sha256([0x45; 32])),
    )
    .await?;
    fill_execution_metadata(
        &db.pool,
        template_release_id,
        &serde_json::json!({"environment": E1, "components": []}),
    )
    .await?;
    let creates: Arc<Mutex<Vec<serde_json::Value>>> = Arc::default();
    let captured = Arc::clone(&creates);
    let kube = ClientBuilder::new(
        tower::service_fn(move |request: Request<KubeBody>| {
            let captured = Arc::clone(&captured);
            async move {
                match (request.method().clone(), request.uri().path()) {
                    (Method::POST, "/api/v1/namespaces/space/pods") => {
                        let body = http_body_util::BodyExt::collect(request.into_body())
                            .await?
                            .to_bytes();
                        let pod: serde_json::Value = serde_json::from_slice(&body)?;
                        captured.lock().unwrap().push(pod.clone());
                        kubernetes_json_response(StatusCode::CREATED, &pod)
                    }
                    _ => kubernetes_json_response(
                        StatusCode::OK,
                        &serde_json::json!({
                            "apiVersion": "v1",
                            "kind": "List",
                            "metadata": {},
                            "items": []
                        }),
                    ),
                }
            }
        }),
        "space",
    )
    .build();
    let reconciler = Reconciler {
        substrate: Arc::new(Substrate::from_direct(
            DirectSubstrate::new(db.pool.clone())
                .with_environment_placement_gate(EnvironmentPlacementGate::On),
        )),
        ..reconcile_test_reconciler(kube, store.clone(), db.pool.clone())
    };
    let config = seeded_pool_config(&store, config_id).await;

    let summary = reconciler
        .reconcile_config(&config, &NodeHealthSnapshot::empty())
        .await?;

    assert_eq!(summary.created_slots, 1);
    let creates = creates.lock().unwrap();
    let [pod] = creates.as_slice() else {
        panic!("expected one pool pod create, got {}", creates.len());
    };
    let pod = pplx_space_control_plane::controllers::substrate::kubernetes::SandboxPodView::from(
        serde_json::from_value::<Pod>(pod.clone())?,
    );
    assert_eq!(
        pod.annotation(
            pplx_space_control_plane::controllers::substrate::kubernetes::SandboxPodKey::Environment
        ),
        Some(E1)
    );
    assert!(pod.requires_environment_label());
    Ok(())
}

/// With the gate on, the create stage reads the pods' environment afresh. A
/// release without a binding takes its build's holders', and a holder that
/// reports one while the tick asks nodes for the build (here, during the node
/// list) is what the pods have to require.
#[tokio::test]
async fn refill_requires_the_environment_a_holder_reported_during_the_tick() -> TestResult {
    use pplx_space_control_plane::controllers::substrate::environment_placement::EnvironmentPlacementGate;
    const E1: &str = "sha256:1111111111111111111111111111111111111111111111111111111111111111";
    let db = pg_test_db().await?;
    let store = WarmPoolStore::new(Db::from(db.pool.clone()));
    let template_name = TemplateName::parse("app-runtime")?;
    let template_release_id = Uuid::now_v7();
    let config_id = Uuid::now_v7();
    let content_hash = ContentHash::new(Digest::sha256([0x49; 32]));
    seed_pool_config(
        &db.pool,
        &template_name,
        template_release_id,
        config_id,
        content_hash,
    )
    .await?;
    let holder = Uuid::now_v7();
    // A Kubernetes worker, as its Node's registration records it.
    let mut conn = db.pool.acquire().await?;
    pplx_space_node_registration_store::register_k8s_node(
        &mut *conn,
        pplx_space_node_registration_store::K8sNodeRegistration {
            node_id: NodeId::from_uuid(holder),
            name: "synthetic-holder",
            uid: "synthetic-holder-uid",
            role: NodeRole::Worker,
            address: Some("10.9.8.7"),
            state: "registered",
            manage_state: true,
            instance_id: None,
        },
        |_| {},
    )
    .await?;
    drop(conn);
    let creates: Arc<Mutex<Vec<serde_json::Value>>> = Arc::default();
    let captured = Arc::clone(&creates);
    let pool = db.pool.clone();
    let hash = content_hash.to_string();
    let kube = ClientBuilder::new(
        tower::service_fn(move |request: Request<KubeBody>| {
            let captured = Arc::clone(&captured);
            let pool = pool.clone();
            let hash = hash.clone();
            async move {
                match (request.method().clone(), request.uri().path()) {
                    (Method::POST, "/api/v1/namespaces/space/pods") => {
                        let body = http_body_util::BodyExt::collect(request.into_body())
                            .await?
                            .to_bytes();
                        let pod: serde_json::Value = serde_json::from_slice(&body)?;
                        captured.lock().unwrap().push(pod.clone());
                        kubernetes_json_response(StatusCode::CREATED, &pod)
                    }
                    (Method::GET, "/api/v1/nodes") => {
                        // The holder reports the build's environment while
                        // the tick asks nodes to write it.
                        pplx_space_node_template_inventory_store::upsert_published_templates(
                            &pool,
                            NodeId::from_uuid(holder),
                            &serde_json::json!([{
                                "template_name": "app-runtime",
                                "content_hash": hash,
                                "runtime": "fc",
                                "arch": "aarch64",
                                "has_base_snapshot": true,
                                "vcpu": 1,
                                "memory_mib": 512,
                                "guest_os": "linux",
                                "state_format_name": "firecracker-snapshot",
                                "state_format_version": "9.0.0",
                                "execution_metadata": { "environment": E1 },
                            }]),
                        )
                        .await?;
                        kubernetes_json_response(
                            StatusCode::OK,
                            &serde_json::json!({
                                "apiVersion": "v1",
                                "kind": "List",
                                "metadata": {},
                                "items": []
                            }),
                        )
                    }
                    _ => kubernetes_json_response(
                        StatusCode::OK,
                        &serde_json::json!({
                            "apiVersion": "v1",
                            "kind": "List",
                            "metadata": {},
                            "items": []
                        }),
                    ),
                }
            }
        }),
        "space",
    )
    .build();
    let reconciler = Reconciler {
        substrate: Arc::new(Substrate::from_direct(
            DirectSubstrate::new(db.pool.clone())
                .with_environment_placement_gate(EnvironmentPlacementGate::On),
        )),
        ..reconcile_test_reconciler(kube, store.clone(), db.pool.clone())
    };
    let config = seeded_pool_config(&store, config_id).await;

    let summary = reconciler
        .reconcile_config(&config, &NodeHealthSnapshot::empty())
        .await?;

    assert_eq!(summary.created_slots, 1);
    let creates = creates.lock().unwrap();
    let [pod] = creates.as_slice() else {
        panic!("expected one pool pod create, got {}", creates.len());
    };
    let pod = pplx_space_control_plane::controllers::substrate::kubernetes::SandboxPodView::from(
        serde_json::from_value::<Pod>(pod.clone())?,
    );
    assert_eq!(
        pod.annotation(
            pplx_space_control_plane::controllers::substrate::kubernetes::SandboxPodKey::Environment
        ),
        Some(E1)
    );
    assert!(pod.requires_environment_label());
    Ok(())
}

/// The environment read is bounded like the placement read. With the gate on
/// it runs before the teardown stages: a stalled read times out, the tick runs
/// on and creates nothing, and the failure is booked. In shadow a stalled read
/// reads as unbound, so the refill creates as it would with the gate off.
#[tokio::test]
async fn a_stalled_environment_read_is_bounded_and_shadow_places_as_off() -> TestResult {
    use pplx_space_control_plane::controllers::substrate::environment_placement::EnvironmentPlacementGate;
    let on = stalled_environment_read_tick(EnvironmentPlacementGate::On, 0x47).await?;
    assert_eq!(on.created_slots, 0);
    assert_eq!(on.failed_required_operations, 1);
    let shadow = stalled_environment_read_tick(EnvironmentPlacementGate::Shadow, 0x48).await?;
    assert_eq!(shadow.created_slots, 1);
    assert_eq!(shadow.failed_required_operations, 0);
    Ok(())
}

/// One reconcile tick of a fresh pool config under `gate`, while a lock on the
/// inventory table stalls the environment read.
async fn stalled_environment_read_tick(
    gate: pplx_space_control_plane::controllers::substrate::environment_placement::EnvironmentPlacementGate,
    digest_byte: u8,
) -> TestResult<ReconcileSummary> {
    // Room for the lock's holder and the abandoned read's connection.
    let db = pplx_space_db_test_fixtures::pg_test_db_with_max_connections(4).await?;
    let store = WarmPoolStore::new(Db::from(db.pool.clone()));
    let template_name = TemplateName::parse("app-runtime")?;
    let template_release_id = Uuid::now_v7();
    let config_id = Uuid::now_v7();
    seed_pool_config(
        &db.pool,
        &template_name,
        template_release_id,
        config_id,
        ContentHash::new(Digest::sha256([digest_byte; 32])),
    )
    .await?;
    let kube = ClientBuilder::new(
        tower::service_fn(|request: Request<KubeBody>| async move {
            if request.method() == Method::POST {
                let body = http_body_util::BodyExt::collect(request.into_body())
                    .await?
                    .to_bytes();
                let pod: serde_json::Value = serde_json::from_slice(&body)?;
                return kubernetes_json_response(StatusCode::CREATED, &pod);
            }
            kubernetes_json_response(
                StatusCode::OK,
                &serde_json::json!({"apiVersion": "v1", "kind": "List", "metadata": {}, "items": []}),
            )
        }),
        "space",
    )
    .build();
    let base = reconcile_test_reconciler(kube, store.clone(), db.pool.clone());
    let reconciler = Reconciler {
        substrate: Arc::new(Substrate::from_direct(
            DirectSubstrate::new(db.pool.clone()).with_environment_placement_gate(gate),
        )),
        io_timeouts: ReconcileIoTimeouts {
            postgres: Duration::from_millis(200),
            ..base.io_timeouts
        },
        ..base
    };
    let config = seeded_pool_config(&store, config_id).await;
    // The release names no environment, so the read falls back to the
    // build's holders; hold the inventory table, which nothing else in the
    // tick reads, so that read blocks.
    let mut holder = db.pool.begin().await?;
    sqlx::query(sql!(
        "LOCK TABLE node_template_inventory IN ACCESS EXCLUSIVE MODE"
    ))
    .execute(&mut *holder)
    .await?;

    let summary = tokio::time::timeout(
        Duration::from_secs(30),
        reconciler.reconcile_config(&config, &NodeHealthSnapshot::empty()),
    )
    .await
    .expect("the stalled environment read is bounded")?;
    holder.rollback().await?;
    Ok(summary)
}

/// With the gate on, a refill that can't read its build's environment creates
/// nothing and books the failure, so the config reports as failing rather
/// than succeeded, as it does for an unresolved candidate set.
#[tokio::test]
async fn refill_books_a_failed_environment_read_when_the_gate_is_on() -> TestResult {
    use pplx_space_control_plane::controllers::substrate::environment_placement::EnvironmentPlacementGate;
    let db = pg_test_db().await?;
    let store = WarmPoolStore::new(Db::from(db.pool.clone()));
    let template_name = TemplateName::parse("app-runtime")?;
    let template_release_id = Uuid::now_v7();
    let config_id = Uuid::now_v7();
    seed_pool_config(
        &db.pool,
        &template_name,
        template_release_id,
        config_id,
        ContentHash::new(Digest::sha256([0x46; 32])),
    )
    .await?;
    // A binding that doesn't parse as an environment reference.
    fill_execution_metadata(
        &db.pool,
        template_release_id,
        &serde_json::json!({"environment": "E1", "components": []}),
    )
    .await?;
    let posts = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&posts);
    let kube = ClientBuilder::new(
        tower::service_fn(move |request: Request<KubeBody>| {
            let counted = Arc::clone(&counted);
            async move {
                if request.method() == Method::POST {
                    counted.fetch_add(1, Ordering::SeqCst);
                }
                kubernetes_json_response(
                    StatusCode::OK,
                    &serde_json::json!({"apiVersion": "v1", "kind": "List", "metadata": {}, "items": []}),
                )
            }
        }),
        "space",
    )
    .build();
    let reconciler = Reconciler {
        substrate: Arc::new(Substrate::from_direct(
            DirectSubstrate::new(db.pool.clone())
                .with_environment_placement_gate(EnvironmentPlacementGate::On),
        )),
        ..reconcile_test_reconciler(kube, store.clone(), db.pool.clone())
    };
    let config = seeded_pool_config(&store, config_id).await;

    let summary = reconciler
        .reconcile_config(&config, &NodeHealthSnapshot::empty())
        .await?;

    assert_eq!(summary.created_slots, 0);
    assert_eq!(posts.load(Ordering::SeqCst), 0, "no pool pod is created");
    assert_eq!(summary.failed_required_operations, 1);
    assert!(!summary.completed_required_operations());
    Ok(())
}
