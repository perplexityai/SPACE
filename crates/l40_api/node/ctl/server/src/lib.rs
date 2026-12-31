//! The SPACE node controller: the per-node reconciler that keeps a node's
//! facets (network policies, sandbox and template desired state, outbound
//! inventory and status) converged with the cluster, and the Unix-socket gRPC
//! surface that lets local services trigger and inspect it.
//!
//! This crate is the whole service. The `space-nodectl-svc` binary is a thin
//! `main` that parses flags, initializes telemetry, and calls [`run`], so a
//! deployment that needs private wiring can supply its own `main` against this
//! library without copying any of the service.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use futures_util::future::join_all;
use pplx_space_host_layout::{identities::group_names, identities::user_names, identities::users};
use pplx_space_local_health::LocalHealthServer;
use pplx_space_node_api_client::node_status_freshness::{
    DEFAULT_NODE_CTL_POLL_INTERVAL, MAX_NODE_CTL_POLL_INTERVAL, NODE_STATUS_OUTBOUND_RECONCILER,
};
use pplx_space_node_api_client::proto::cluster_api_client::ClusterApiClient;
use pplx_space_node_api_client::proto::node_ctl_server::{NodeCtl, NodeCtlServer};
use pplx_space_node_api_client::proto::{
    ClaimNodeReconcileRefsRequest, CompleteNodeReconcileRefsRequest, FacetControllerState,
    FacetDirection, FacetRef as ProtoFacetRef, FacetSyncOverride, FailedNodeReconcileRef,
    GetControllerStateRequest, GetControllerStateResponse, GetReconciliationStatusRequest,
    GetReconciliationStatusResponse, MarkFacetDirtyRequest, MarkFacetDirtyResponse, NodeCtlStatus,
    NodeRole, NodeSchedulingStatus, PublishedNodeStatus, ReconciliationStatus,
    RefreshFacetStateRequest, RefreshFacetStateResponse, ReportVolumeCapabilityRequest,
    ReportVolumeCapabilityResponse, SetFacetSyncDisabledRequest, SetFacetSyncDisabledResponse,
    TriggerStateReconciliationRequest, TriggerStateReconciliationResponse,
};
use pplx_space_node_ctl_store::database::{self, Connection, SharedConnection, Transaction};
use pplx_space_node_ctl_store::reconciliation_status;
use pplx_space_node_mgr_client::{
    CacheDiskSchedulingEffect, NetworkPoolStatusReader, NodeManagerGrpcClient,
    NodeResourceStatusReader, local_manager_request,
};
use pplx_space_service_lifecycle::DEFAULT_DRAIN_TIMEOUT;
use pplx_space_service_mutex::{AcquireOutcome, ServiceMutex};
use pplx_space_state_reconciliation::ReconcileReason;
use pplx_space_template_mgr_client::TemplateManagerGrpcClient;
use pplx_space_uds_peer_auth::{LocalRole, UdsPeerAccount, UdsPeerAuthorizer, UdsPeerPrincipal};
use serde::Deserialize;
use tokio::sync::mpsc;
use tokio_stream::wrappers::UnixListenerStream;
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status};
use tracing::Instrument as _;

mod boot_id;
mod cluster_reconcile_trigger;
mod dirty_state;
mod facets;
mod firewall_rules;
#[cfg(feature = "kubernetes")]
use pplx_space_node_ctl_kubernetes as kubernetes_controller;
pub mod metrics;
mod orphan_inventory;
mod outbound_retry;
#[cfg(feature = "test-hooks")]
pub mod shutdown_events;
mod twin_metadata_report;
mod util;
mod volume_ability_report;
use volume_ability_report::OutboundNodeStatus;

use cluster_reconcile_trigger::{ClusterReconcileTrigger, trigger_request_reason};
#[cfg(any(test, feature = "test-support"))]
pub use firewall_rules::serve_firewall_wake_for_test;
use outbound_retry::{OutboundOutcome, OutboundPass, OutboundRetry};

/// Advertises node-manager's sandbox vCPU and memory capacity on the Node as
/// extended resources beside `network-slots`. Off by default; read at startup.
#[cfg(feature = "kubernetes")]
const ADVERTISE_SANDBOX_RESOURCE_CAPACITY_ENV: &str =
    "SPACE_NODECTL_ADVERTISE_SANDBOX_RESOURCE_CAPACITY";

/// The group node-ctl's clients reach its production socket through.
pub const DEFAULT_NODE_CTL_SOCKET_GROUP: &str = group_names::SPACE_NODECTLCLIENTS;
const SERVICE_MUTEX_FILE_NAME: &str = "service.mutex";
const NETWORK_POLICY_RECONCILER: &str = "network-policies";
const SANDBOX_DESIRED_STATE_RECONCILER: &str = "sandbox-desired-state";
const TEMPLATE_BASE_SNAPSHOT_POLICY_RECONCILER: &str = "template-base-snapshot-policy";
const TEMPLATE_DESIRED_STATE_RECONCILER: &str = "template-desired-state";
const RUNTIME_PROVISIONING_RECONCILER: &str = "runtime-provisioning";
const NODE_STATE_OUTBOUND_RECONCILER: &str = "node-state-outbound";
const NETWORK_POLICY_OUTBOUND_RECONCILER: &str = "network-policy-outbound";
const SANDBOX_INVENTORY_OUTBOUND_RECONCILER: &str = "sandbox-inventory-outbound";
const TEMPLATE_INVENTORY_OUTBOUND_RECONCILER: &str = "template-inventory-outbound";
/// Where the binary looks for the node-ctl TOML config by default.
pub const DEFAULT_NODE_CTL_CONFIG_PATH: &str = "/space/config/nodectl.toml";
const DEFAULT_DISABLE_TTL_SECS: u64 = 10 * 60;
/// The cluster derives node-status freshness from this interval; see
/// `pplx_space_node_api_client::node_status_freshness`.
pub(crate) const DEFAULT_POLL_INTERVAL_SECS: u64 = DEFAULT_NODE_CTL_POLL_INTERVAL.as_secs();
const CLUSTER_RECONCILE_DRAIN_MAX_BATCHES: usize = 16;
const WORK_QUEUE_CAPACITY: usize = 1024;
const CLUSTER_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
// A facet run wraps more than one cluster RPC's worth of work (scope
// resolution, the RPC, and per-sandbox local applies), so its watchdog needs
// headroom above the per-RPC deadline: a single in-deadline RPC must never be
// able to exhaust the whole facet budget on its own.
const FACET_RUN_TIMEOUT_MULTIPLIER: u32 = 3;

/// Per-RPC deadline for calls to cluster-api, applied at the client channel.
const CLUSTER_RPC_TIMEOUT: Duration = Duration::from_secs(30);

/// Watchdog deadline for one whole facet reconcile job (inbound or outbound):
/// a multiple of the cluster RPC timeout so the two budgets stay consistent.
const FACET_RUN_TIMEOUT: Duration =
    Duration::from_secs(CLUSTER_RPC_TIMEOUT.as_secs() * FACET_RUN_TIMEOUT_MULTIPLIER as u64);

/// Upper bound on the number of per-item entries (currently sandbox ids in
/// network-policy state fetches) carried by a single cluster-api RPC. Bounding
/// the batch bounds both the response payload and the unit of work lost when
/// one RPC times out.
const CLUSTER_RPC_MAX_BATCH_SIZE: usize = 200;

/// Progress marker for one facet run. The facet touches it whenever it
/// completes a unit of work (e.g. one fetched-and-applied batch); the watchdog
/// treats time-since-last-touch, not total runtime, as the stall signal. A
/// multi-batch run on a large node therefore gets a budget that scales with
/// the work it is actually completing, while a wedged run (hung RPC or local
/// apply) is still detected within one quiet period.
///
/// It also keeps the elements the run has handed back unattempted, so a run
/// the watchdog or shutdown ends still hands them back.
#[derive(Clone, Debug)]
pub(crate) struct FacetProgress {
    last: Arc<Mutex<tokio::time::Instant>>,
    handed_back: Arc<Mutex<BTreeSet<String>>>,
}

impl FacetProgress {
    fn new() -> Self {
        Self {
            last: Arc::new(Mutex::new(tokio::time::Instant::now())),
            handed_back: Arc::default(),
        }
    }

    pub(crate) fn touch(&self) {
        *self.last.lock().expect("facet progress lock poisoned") = tokio::time::Instant::now();
    }

    fn last(&self) -> tokio::time::Instant {
        *self.last.lock().expect("facet progress lock poisoned")
    }

    pub(crate) fn hand_back(&self, element: &str) {
        self.handed_back
            .lock()
            .expect("facet progress lock poisoned")
            .insert(element.to_owned());
    }

    fn handed_back(&self) -> BTreeSet<String> {
        self.handed_back
            .lock()
            .expect("facet progress lock poisoned")
            .clone()
    }
}

/// Run an inbound facet pass until it ends, shutdown cancels it, or it goes
/// `quiet_period` without progress. A pass ended early still hands back the
/// elements it had handed back.
async fn watch_inbound_facet(
    facet: facets::FacetKind,
    token: &CancellationToken,
    progress: &FacetProgress,
    quiet_period: Duration,
    pass: impl std::future::Future<Output = Result<InboundFacetResult, InboundFacetFailure>>,
) -> Result<InboundFacetResult, InboundFacetFailure> {
    let message = tokio::select! {
        () = token.cancelled() => format!("inbound facet {} cancelled during shutdown", facet.name()),
        () = facet_stalled(progress.clone(), quiet_period) => format!(
            "inbound facet {} stalled: no progress for {}s",
            facet.name(),
            quiet_period.as_secs()
        ),
        result = pass => return result,
    };
    Err(InboundFacetFailure {
        message,
        unattempted: progress.handed_back(),
    })
}

/// Resolves when `progress` has gone `quiet_period` without a touch.
async fn facet_stalled(progress: FacetProgress, quiet_period: Duration) {
    loop {
        let deadline = progress.last() + quiet_period;
        if tokio::time::Instant::now() >= deadline {
            return;
        }
        tokio::time::sleep_until(deadline).await;
    }
}

// Client-side max-age for the cluster-api channel. A cached gRPC channel is a
// single HTTP/2 connection pinned to one space-cluster-api pod for its whole
// life, so scaling out replicas never rebalances established clients —
// recovering a saturated pod used to require manually recycling it. Expiring
// the cached client makes new RPCs pick up a fresh connection (and a fresh
// load-balancing decision) within one max-age window. Jitter spreads
// reconnects so the node fleet doesn't stampede the cluster API in lockstep.
//
// Rotation only happens when a caller asks for the client, and the callers are
// sync loops polling every DEFAULT_POLL_INTERVAL_SECS — so the effective
// rotation time quantizes up to the next poll tick. The jitter must therefore
// span multiple poll intervals: a narrower jitter would round every node to
// the same tick and the whole fleet would rotate simultaneously. Spanning two
// poll intervals makes the rotation tick itself random, so client phases
// decohere further on every rotation.
const CLUSTER_CLIENT_MAX_AGE: Duration = Duration::from_secs(60);
const CLUSTER_CLIENT_MAX_AGE_JITTER: Duration = Duration::from_secs(2 * DEFAULT_POLL_INTERVAL_SECS);
const SPACE_INTERNAL_API_ENDPOINT_ENV: &str = "SPACE_INTERNAL_API_ENDPOINT";
const SPACE_NODE_ID_ENV: &str = "SPACE_NODE_ID";
const SPACE_NODE_ROLE_ENV: &str = "SPACE_NODE_ROLE";
const NODE_ID_PATH: &str = "/space/etc/node-id";
static CLUSTER_NODE_API_ENDPOINT: OnceLock<Option<String>> = OnceLock::new();
const ALLOW_NODE_CTL_OBSERVER: &[UdsPeerPrincipal] = &[
    UdsPeerPrincipal::Root,
    UdsPeerPrincipal::Service(user_names::SPACE_NODEAPI),
    UdsPeerPrincipal::Service(user_names::SPACE_NODECTL),
    UdsPeerPrincipal::Role(LocalRole::Observer),
];
const ALLOW_NODE_CTL_REFRESH: &[UdsPeerPrincipal] = &[
    UdsPeerPrincipal::Root,
    UdsPeerPrincipal::Service(user_names::SPACE_NODEAPI),
    UdsPeerPrincipal::Role(LocalRole::Operator),
];
const ALLOW_NODE_CTL_MARK_DIRTY: &[UdsPeerPrincipal] = &[
    UdsPeerPrincipal::Root,
    UdsPeerPrincipal::Service(user_names::SPACE_NODEAPI),
    UdsPeerPrincipal::Service(user_names::SPACE_SBXMGR),
    UdsPeerPrincipal::Service(user_names::SPACE_TMPLMGR),
    UdsPeerPrincipal::Role(LocalRole::Operator),
];
const ALLOW_NODE_CTL_VOLUME_REPORT: &[UdsPeerPrincipal] = &[
    UdsPeerPrincipal::Root,
    UdsPeerPrincipal::Service(user_names::SPACE_NODEAPI),
];
const ALLOW_NODE_CTL_OPERATOR: &[UdsPeerPrincipal] = &[
    UdsPeerPrincipal::Root,
    UdsPeerPrincipal::Role(LocalRole::Operator),
];

fn peer_authorizer() -> UdsPeerAuthorizer {
    UdsPeerAuthorizer::new_with_default_local_roles(
        SERVICE_NAME,
        [
            UdsPeerAccount::with_fallback_uid(users::SPACE_NODEAPI.name, users::SPACE_NODEAPI.uid),
            UdsPeerAccount::with_fallback_uid(users::SPACE_SBXMGR.name, users::SPACE_SBXMGR.uid),
            UdsPeerAccount::with_fallback_uid(users::SPACE_TMPLMGR.name, users::SPACE_TMPLMGR.uid),
            UdsPeerAccount::with_fallback_uid(users::SPACE_NODECTL.name, users::SPACE_NODECTL.uid),
        ],
    )
}

fn facet_scope_span_fields(scope: &facets::FacetScope) -> (&'static str, usize) {
    match scope {
        facets::FacetScope::Full => ("full", 0),
        facets::FacetScope::Items(items) => ("items", items.len()),
    }
}

/// The service name node-ctl reports to telemetry, names its health and
/// rate-limit surfaces with, and authorizes its Unix-socket peers under.
pub const SERVICE_NAME: &str = "space-node-ctl";

/// Everything [`run`] needs from the process that hosts it: the binary's flags,
/// already parsed. Environment-driven tuning (cluster endpoints, RPC timeouts,
/// batch sizes) stays with the code that reads it.
#[derive(Debug, Clone)]
pub struct NodeCtlRunConfig {
    /// Node-ctl TOML config path. A missing file is the default config.
    pub config_path: PathBuf,
    /// Production node-ctl Unix socket, bound only after the service mutex is
    /// acquired.
    pub socket_path: PathBuf,
    /// Instance-local health Unix socket, bound from startup so readiness can
    /// pass while this instance is still passive.
    pub health_socket_path: Option<PathBuf>,
    /// How long the passive instance waits for the predecessor to release the
    /// service mutex before exiting non-zero.
    pub service_mutex_timeout: Duration,
    /// The group the production socket must be given. Production uses
    /// [`DEFAULT_NODE_CTL_SOCKET_GROUP`]; tests name a group they belong to.
    pub socket_group: &'static str,
    /// Node-ctl's SQLite database.
    pub db_path: PathBuf,
    /// Reconciliation poll interval; `None` defers to the config file, then
    /// the default.
    pub poll_interval_secs: Option<u64>,
    /// SPACE node role when the node id is a substrate-local name; `None`
    /// defers to the environment, then the config file.
    pub role: Option<String>,
}

/// Why [`run`] returned without a clean shutdown.
#[derive(Debug, thiserror::Error)]
pub enum RunNodeCtlError {
    #[error("failed to read node-ctl config {path}: {source}")]
    ReadConfig {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to parse node-ctl config {path}: {source}")]
    ParseConfig {
        path: PathBuf,
        #[source]
        source: toml::de::Error,
    },
    #[error("failed to read node id file {path}: {source}")]
    ReadNodeId {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("node id file {path} is empty")]
    EmptyNodeId { path: PathBuf },
    #[error("unsupported node role {role:?}; expected cluster, worker, or builder")]
    UnsupportedNodeRole { role: String },
    #[error("failed to start the node-ctl health server: {0}")]
    HealthSocket(#[source] pplx_space_local_health::LocalHealthServerError),
    #[error("failed to acquire the node-ctl service mutex: {0}")]
    ServiceMutex(#[source] pplx_space_service_mutex::AcquireError),
    #[error("failed to migrate node-ctl's SQLite database: {0}")]
    Migrate(#[source] pplx_space_node_ctl_store::database::SqliteError),
    #[error("failed to open node-ctl's SQLite database: {0}")]
    OpenDatabase(#[source] pplx_space_node_ctl_store::database::SqliteError),
    #[error("failed to seed reconciliation status rows: {0}")]
    InitReconciliationStatus(#[source] database::Error),
    #[error("failed to bind the node-ctl socket: {0}")]
    BindSocket(#[source] pplx_space_unix_socket_bind::BindUnixSocketError),
    /// The worker returned before shutdown was requested: a dead per-node loop.
    #[error("node-ctl worker exited unexpectedly")]
    WorkerExited,
    #[error("node-ctl worker task failed: {0}")]
    WorkerTaskFailed(#[source] tokio::task::JoinError),
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct NodeCtlConfig {
    role: Option<String>,
    cluster: NodeCtlClusterConfig,
    reconciliation: NodeCtlReconciliationConfig,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct NodeCtlClusterConfig {
    #[serde(alias = "endpoint", alias = "control_api_endpoint")]
    node_api_endpoint: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct NodeCtlReconciliationConfig {
    poll_interval_secs: Option<u64>,
}

#[derive(Clone)]
struct NodeCtlService {
    tx: mpsc::Sender<WorkItem>,
    cluster_reconcile_trigger: cluster_reconcile_trigger::ClusterReconcileTrigger,
    db: SharedConnection,
    peer_authorizer: UdsPeerAuthorizer,
    /// Firewall rule delivery, on only for a worker that enables it.
    firewall_rules: Option<firewall_rules::Wake>,
    /// Where node-api's volume report is kept for the worker to publish.
    node_api_volume_report: Arc<volume_ability_report::NodeApiReport>,
}

impl NodeCtlService {
    fn new(
        tx: mpsc::Sender<WorkItem>,
        cluster_reconcile_trigger: ClusterReconcileTrigger,
        db: SharedConnection,
        firewall_rules: Option<firewall_rules::Wake>,
    ) -> Self {
        Self {
            tx,
            cluster_reconcile_trigger,
            db,
            peer_authorizer: peer_authorizer(),
            firewall_rules,
            node_api_volume_report: Arc::default(),
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) enum WorkItem {
    TimerTick { next_due_at: i64 },
    ManualRefresh { refs: Vec<dirty_state::FacetRef> },
    DrainClusterQueue,
    SyncDirty,
}

struct ClusterReconcileClaim {
    claim_token: String,
    refs: Vec<dirty_state::FacetRef>,
    /// The saved trace context of the writers that queued the refs, in the
    /// order the claim picked the refs.
    origins: Vec<String>,
    /// The canonical ids of the sandboxes the refs name.
    sandbox_ids: BTreeSet<String>,
}

/// The most sandbox ids a pass root lists.
const PASS_SANDBOX_IDS_MAX: usize = 16;

/// A count as a span attribute. tracing-opentelemetry records an unsigned
/// value as its debug string, so counts are recorded signed to stay numeric.
fn span_count(count: usize) -> i64 {
    i64::try_from(count).unwrap_or(i64::MAX)
}

/// The root span of a node-ctl pass over one claim of cluster reconcile refs.
///
/// A claim whose refs saved the trace context of the writers that queued
/// them, a request's context included, runs under a root that links to those
/// writers, is sampled as they were, and parents the claim's facet
/// `node_ctl.reconcile` spans and its completion RPC. A claim of refs that no
/// traced writer queued is background work and runs under no root unless it
/// fails: whether it fails is known only once it has run, so its failure is
/// reported by a childless root that records the outcome. An idle trigger or
/// timer tick claims nothing and emits nothing.
struct ClusterPass;

impl ClusterPass {
    fn span(
        node_id: &str,
        cause: &'static str,
        refs: usize,
        sandbox_ids: &BTreeSet<String>,
    ) -> tracing::Span {
        let span = tracing::info_span!(
            parent: None,
            "node_ctl.pass",
            otel.kind = "internal",
            "operation.name" = "node_ctl.pass",
            cause,
            node_id = %node_id,
            refs = span_count(refs),
            failed = tracing::field::Empty,
            sandbox_id = tracing::field::Empty,
            sandbox_ids = tracing::field::Empty,
            sandbox_ids.dropped = tracing::field::Empty,
            origin_trace_id = tracing::field::Empty,
            origin_sampled = tracing::field::Empty,
            links.dropped = tracing::field::Empty,
            otel.status_code = tracing::field::Empty,
            otel.status_description = tracing::field::Empty,
        );
        // One sandbox is the common case, and `sandbox_id` is the field every
        // sandbox's telemetry query uses; the capped list serves a pass over
        // several.
        if sandbox_ids.len() == 1
            && let Some(sandbox_id) = sandbox_ids.first()
        {
            span.record("sandbox_id", sandbox_id.as_str());
        }
        if !sandbox_ids.is_empty() {
            let listed = sandbox_ids
                .iter()
                .take(PASS_SANDBOX_IDS_MAX)
                .map(String::as_str)
                .collect::<Vec<_>>();
            span.record("sandbox_ids", listed.join(",").as_str());
        }
        if sandbox_ids.len() > PASS_SANDBOX_IDS_MAX {
            span.record(
                "sandbox_ids.dropped",
                span_count(sandbox_ids.len() - PASS_SANDBOX_IDS_MAX),
            );
        }
        span
    }

    fn record_outcome(span: &tracing::Span, refs: usize, failed: usize) {
        span.record("failed", span_count(failed));
        if failed > 0 {
            span.record("otel.status_code", "ERROR");
            span.record(
                "otel.status_description",
                format!("{failed} of {refs} claimed reconcile refs did not complete").as_str(),
            );
        }
    }
}

struct SchedulingSnapshot {
    status: NodeSchedulingStatus,
    reason: String,
    ready: u32,
    min_ready: u32,
    degraded: u32,
    quarantined: u32,
    total: u32,
    leased: u32,
    max_slots: u32,
}

struct NodeCtlWorker {
    db: SharedConnection,
    node_id: String,
    node_role: Option<NodeRole>,
    /// The resolved reconciliation poll, as `spawn_poll_loop` runs it.
    poll_interval: Duration,
    cluster_reconcile_trigger: ClusterReconcileTrigger,
    resource_status_reader: NodeResourceStatusReader,
    network_pool_status_reader: NetworkPoolStatusReader,
    /// The node-manager client the readers above call: the process-wide lazy
    /// client in production. A test gives its worker a client of its own,
    /// whose connection task runs on the test's runtime.
    node_manager: NodeManagerGrpcClient,
    /// What a published status asks for `reads_twin_metadata`: the
    /// process-wide lazy client in production, one of its own in a test.
    template_manager: TemplateManagerGrpcClient,
    orphan_inventory: Box<dyn OrphanInventoryObserver>,
    /// The boot this node is in ([`boot_id::read`]), as each published status
    /// carries it.
    boot_id: Option<String>,
    /// What each published status says about S3-backed volumes comes from.
    volume_parts: Arc<dyn volume_ability_report::VolumePartSources>,
    volume_answer: volume_ability_report::VolumeAnswer,
    runtime_provisioning: Arc<facets::Provisioning>,
    /// The Kubernetes node-local controller when this node runs one.
    node_objects: Option<Box<dyn NodeObjectReconciles>>,
    /// Where outbound facets publish to.
    publisher: Arc<dyn OutboundPublisher>,
    /// The pending retry of a failed node-state publication.
    outbound_retry: OutboundRetry,
    rx: mpsc::Receiver<WorkItem>,
}

/// Where outbound facets publish: ClusterApi, through
/// [`facets::FacetKind::run_outbound`]. A trait so a test can script publish
/// results.
#[tonic::async_trait]
trait OutboundPublisher: Send + Sync {
    /// Whether node-ctl has a cluster endpoint to publish to.
    fn cluster_configured(&self) -> bool;

    async fn publish(
        &self,
        facet: facets::FacetKind,
        node_id: &str,
        node_role: Option<NodeRole>,
        scope: facets::FacetScope,
        node_status: Option<OutboundNodeStatus>,
    ) -> Result<ReconcileStats, facets::OutboundError>;
}

struct ClusterApiPublisher;

#[tonic::async_trait]
impl OutboundPublisher for ClusterApiPublisher {
    fn cluster_configured(&self) -> bool {
        cluster_sync_configured()
    }

    async fn publish(
        &self,
        facet: facets::FacetKind,
        node_id: &str,
        node_role: Option<NodeRole>,
        scope: facets::FacetScope,
        node_status: Option<OutboundNodeStatus>,
    ) -> Result<ReconcileStats, facets::OutboundError> {
        facet
            .run_outbound(node_id, node_role, scope, node_status)
            .await
    }
}

/// The node's Kubernetes object reconciles: template-presence node metadata,
/// network-slot status capacity, the SSD placement labels, the host-CPU
/// label, the S3 volume label and the environment labels. They ride the template-inventory publication (see
/// `NodeCtlWorker::run_outbound_sync`). A trait so a test can stand in for the
/// Kubernetes controller.
#[tonic::async_trait]
trait NodeObjectReconciles: Send + Sync {
    /// Run each reconcile once; a failure is logged and the rest still run.
    async fn reconcile_node_objects(&mut self);

    /// The S3 volume label, apart from the rest: it follows them, which gives
    /// the pass's read of the volume parts that long to finish.
    async fn reconcile_s3_volume_ability(&mut self, serves_s3_volumes: bool);
}

/// Each tick's read-only orphan-inventory page from node-manager. A trait so
/// a test can stand in for node-manager.
#[tonic::async_trait]
trait OrphanInventoryObserver: Send + Sync {
    async fn observe(&mut self);
}

#[tonic::async_trait]
impl OrphanInventoryObserver for orphan_inventory::Observer {
    async fn observe(&mut self) {
        orphan_inventory::Observer::observe(self).await;
    }
}

#[cfg(feature = "kubernetes")]
#[tonic::async_trait]
impl NodeObjectReconciles for kubernetes_controller::Controller {
    async fn reconcile_node_objects(&mut self) {
        if let Err(error) = self.reconcile_template_inventory().await {
            tracing::warn!(%error, "local Kubernetes template-inventory facet failed");
        }
        if let Err(error) = self.reconcile_network_slot_capacity().await {
            tracing::warn!(%error, "local Kubernetes network-slot capacity reconcile failed");
        }
        if let Err(error) = self.reconcile_ssd_headroom_tier().await {
            tracing::warn!(%error, "local Kubernetes ssd-headroom-tier reconcile failed");
        }
        if let Err(error) = self.reconcile_host_cpu().await {
            tracing::warn!(%error, "local Kubernetes host-cpu reconcile failed");
        }
        if let Err(error) = self.reconcile_environment_labels().await {
            tracing::warn!(%error, "local Kubernetes environment-label reconcile failed");
        }
    }

    async fn reconcile_s3_volume_ability(&mut self, serves_s3_volumes: bool) {
        if let Err(error) = self.reconcile_s3_volumes_label(serves_s3_volumes).await {
            tracing::warn!(%error, "local Kubernetes S3 volume label reconcile failed");
        }
    }
}

/// The node-status facet's bounded read
/// (`facets::execution_inventory::collect`): `None` when it's unavailable.
#[cfg(feature = "kubernetes")]
fn read_execution_inventory() -> futures_util::future::BoxFuture<
    'static,
    Option<pplx_space_execution_common::proto::NodeExecutionInventory>,
> {
    Box::pin(async {
        match facets::execution_inventory::collect(None).await {
            Some(facets::execution_inventory::CollectedExecutionInventory::Complete(inventory)) => {
                Some(inventory)
            }
            Some(facets::execution_inventory::CollectedExecutionInventory::Unavailable) | None => {
                None
            }
        }
    })
}

#[derive(Debug, Default)]
struct ReconcileStats {
    templates_seen: u64,
    sandboxes_seen: u64,
    templates_applied: u64,
    sandboxes_applied: u64,
}

#[derive(Debug, Default)]
struct InboundFacetResult {
    stats: ReconcileStats,
    element_errors: BTreeMap<String, String>,
    /// Elements the pass didn't get to, such as inheriting sandboxes it
    /// deferred once its time budget ran out. Their element refs go back
    /// released, counting no attempt.
    unattempted: BTreeSet<String>,
}

/// How a claim's refs were completed. `not_completed` counts those that failed
/// or went back released, or every ref when the completion could not be sent
/// and the claim is left to expire; `released` counts those sent back
/// released, which the cluster can hand out again at once.
#[derive(Debug, Default, Clone, Copy)]
struct ClaimCompletion {
    not_completed: usize,
    released: usize,
}

/// A facet pass that failed. `unattempted` keeps the elements it handed back
/// before failing, whose refs still go back released.
#[derive(Debug, Default)]
struct InboundFacetFailure {
    message: String,
    unattempted: BTreeSet<String>,
}

impl From<String> for InboundFacetFailure {
    fn from(message: String) -> Self {
        Self {
            message,
            unattempted: BTreeSet::new(),
        }
    }
}

impl std::fmt::Display for InboundFacetFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl InboundFacetResult {
    fn from_stats(stats: ReconcileStats) -> Self {
        Self {
            stats,
            ..Self::default()
        }
    }
}

/// Run node-ctl until `shutdown_token` fires or a fatal condition ends it.
/// Telemetry must already be initialized by the caller.
pub async fn run(
    cli: NodeCtlRunConfig,
    shutdown_token: CancellationToken,
) -> Result<(), RunNodeCtlError> {
    let config = read_node_ctl_config(&cli.config_path)?;
    let poll_interval_secs = resolve_poll_interval(&cli, &config);
    let cluster_endpoint = resolve_cluster_node_api_endpoint(&config);
    CLUSTER_NODE_API_ENDPOINT
        .set(cluster_endpoint.clone())
        .expect("cluster endpoint configured once at startup");
    let node_id = resolve_node_id(Path::new(NODE_ID_PATH))?;
    let node_role = resolve_node_role(&cli, &config)?;

    let health_server = LocalHealthServer::spawn_optional(
        cli.health_socket_path.as_deref(),
        pplx_space_unix_socket_bind::UnixSocketOptions::new(0o660),
        SERVICE_NAME,
        shutdown_token.clone(),
    )
    .map_err(RunNodeCtlError::HealthSocket)?;
    let service_mutex_path = service_mutex_path(&cli.socket_path);
    let health_socket = cli
        .health_socket_path
        .as_ref()
        .map_or_else(|| "disabled".to_string(), |path| path.display().to_string());

    tracing::info!(
        health_socket = %health_socket,
        service_mutex = %service_mutex_path.display(),
        "space-node-ctl passive; waiting for service mutex"
    );

    let service_mutex = match ServiceMutex::acquire_with_timeout(
        &service_mutex_path,
        &shutdown_token,
        cli.service_mutex_timeout,
    )
    .await
    .map_err(RunNodeCtlError::ServiceMutex)?
    {
        AcquireOutcome::Acquired(mutex) => mutex,
        AcquireOutcome::PassiveExit => {
            tracing::warn!("terminated while passive; exiting cleanly");
            health_server.join().await;
            return Ok(());
        }
    };

    tracing::info!(
        service_mutex = %service_mutex.path().display(),
        "acquired service mutex; transitioning to active"
    );
    health_server.mark_starting();

    pplx_space_node_ctl_store::database::migrate(&cli.db_path)
        .await
        .map_err(RunNodeCtlError::Migrate)?;
    let db = pplx_space_node_ctl_store::database::open(&cli.db_path)
        .map_err(RunNodeCtlError::OpenDatabase)?;
    init_reconciliation_status(&db, poll_interval_secs)
        .map_err(RunNodeCtlError::InitReconciliationStatus)?;
    let db = SharedConnection::new(db);

    let (tx, rx) = mpsc::channel(WORK_QUEUE_CAPACITY);
    let cluster_reconcile_trigger = ClusterReconcileTrigger::new(tx.clone(), &node_id);
    let worker_shutdown_token = shutdown_token.child_token();
    let resource_status_reader = NodeResourceStatusReader::new();
    let network_pool_status_reader = NetworkPoolStatusReader::new();
    #[cfg(feature = "kubernetes")]
    let kubernetes_controller = match kubernetes_controller::Controller::from_env(
        shutdown_token.child_token(),
        resource_status_reader.clone(),
        read_execution_inventory,
        pplx_space_env_vars::env_flag(
            std::env::var(ADVERTISE_SANDBOX_RESOURCE_CAPACITY_ENV)
                .ok()
                .as_deref(),
            false,
        ),
    )
    .await
    {
        Ok(controller) => controller,
        Err(error) => {
            tracing::warn!(%error, "failed to initialize Kubernetes node controller; continuing without it");
            None
        }
    };
    let node_manager = pplx_space_node_mgr_client::lazy();
    let node_api_volume_report = Arc::<volume_ability_report::NodeApiReport>::default();
    let worker = NodeCtlWorker {
        db: db.clone(),
        node_id: node_id.clone(),
        node_role,
        poll_interval: poll_interval(poll_interval_secs),
        cluster_reconcile_trigger: cluster_reconcile_trigger.clone(),
        resource_status_reader,
        network_pool_status_reader,
        node_manager: node_manager.clone(),
        template_manager: pplx_space_template_mgr_client::lazy(),
        orphan_inventory: Box::new(orphan_inventory::Observer::default()),
        boot_id: boot_id::read(&boot_id::KernelBootId),
        volume_parts: Arc::new(volume_ability_report::NodeProcessVolumeParts {
            calls: volume_ability_report::LocalVolumeCalls {
                sandbox_manager: pplx_space_sbx_mgr_client::lazy(),
                node_manager: node_manager.clone(),
            },
            node_api: Arc::clone(&node_api_volume_report),
        }),
        volume_answer: Default::default(),
        runtime_provisioning: Arc::default(),
        #[cfg(feature = "kubernetes")]
        node_objects: kubernetes_controller
            .map(|controller| Box::new(controller) as Box<dyn NodeObjectReconciles>),
        #[cfg(not(feature = "kubernetes"))]
        node_objects: None,
        publisher: Arc::new(ClusterApiPublisher),
        outbound_retry: OutboundRetry::default(),
        rx,
    };
    let mut worker_task = tokio::spawn(worker.run(worker_shutdown_token));

    spawn_poll_loop(tx.clone(), poll_interval_secs, shutdown_token.child_token());

    let listener = pplx_space_unix_socket_bind::bind_unix_socket(
        &cli.socket_path,
        pplx_space_unix_socket_bind::UnixSocketOptions::new(0o660).with_group(
            pplx_space_unix_socket_bind::SocketGroup::Required(cli.socket_group),
        ),
    )
    .map_err(RunNodeCtlError::BindSocket)?;
    // Started after the last early return, so `stop` below always runs.
    let mut firewall_rules = firewall_rules::Delivery::start(
        &pplx_space_env_vars::ProcessEnvironment,
        node_role,
        &node_id,
        node_manager,
    );
    tracing::info!(
        socket_path = %cli.socket_path.display(),
        db_path = %cli.db_path.display(),
        config_path = %cli.config_path.display(),
        poll_interval_secs,
        cluster_node_api_endpoint = cluster_endpoint.as_deref().unwrap_or("-"),
        node_id = %node_id,
        node_role = node_role_label(node_role),
        "space-nodectl listening"
    );
    health_server.activate(cli.socket_path.clone());

    let server_shutdown_token = shutdown_token.clone();
    let shutdown = async move {
        server_shutdown_token.cancelled().await;
    };

    let (_, health_service) = pplx_space_grpc_server::grpc_health_service();
    let node_ctl_service = NodeCtlService {
        node_api_volume_report,
        ..NodeCtlService::new(tx, cluster_reconcile_trigger, db, firewall_rules.wake())
    };
    let server = pplx_space_grpc_server::grpc_server_builder()
        .layer(pplx_space_grpc_rate_limiter::conservative_uds_grpc_rate_limiter_layer(SERVICE_NAME))
        .layer(pplx_space_grpc_server::grpc_trace_layer())
        .add_service(health_service)
        .add_service(NodeCtlServer::new(node_ctl_service))
        .serve_with_incoming_shutdown(UnixListenerStream::new(listener), shutdown);

    // Records when the flock is released, for the handoff test.
    #[cfg(feature = "test-hooks")]
    let service_mutex = shutdown_events::ObservedServiceMutex::new(service_mutex);
    let mut service_mutex = Some(service_mutex);
    let outcome = tokio::select! {
        result = server => {
            shutdown_token.cancel();
            if let Err(error) = result {
                // The worker may still be mutating node-ctl's SQLite; a
                // normal unwind would release the flock before it stops.
                tracing::error!(%error, "node-ctl gRPC server failed");
                service_mutex
                    .take()
                    .expect("service mutex held until shutdown")
                    .hard_exit(1, "node-ctl gRPC server failed unexpectedly");
            }
            // Facet runs mutate node-ctl's SQLite from the worker task, so
            // ownership is released only after the worker provably stopped —
            // or at a hard process boundary when it exceeds the drain budget.
            match tokio::time::timeout(DEFAULT_DRAIN_TIMEOUT, &mut worker_task).await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    tracing::warn!(%error, "node-ctl worker task ended unexpectedly during shutdown");
                }
                Err(_) => {
                    tracing::error!(
                        drain_timeout_secs = DEFAULT_DRAIN_TIMEOUT.as_secs(),
                        "node-ctl worker exceeded the drain budget; exiting while holding ownership"
                    );
                    service_mutex
                        .take()
                        .expect("service mutex held until worker stops")
                        .hard_exit(1, "node-ctl worker did not stop within the drain budget");
                }
            }
            Ok(())
        }
        // Only a panic ends it: fail as a server error does, for the same reason.
        ended = firewall_rules.ended() => {
            shutdown_token.cancel();
            tracing::error!(?ended, "node-ctl firewall rules delivery ended");
            service_mutex
                .take()
                .expect("service mutex held until shutdown")
                .hard_exit(1, "node-ctl firewall rules delivery ended unexpectedly");
        }
        result = &mut worker_task => {
            let shutting_down = shutdown_token.is_cancelled();
            shutdown_token.cancel();
            match result {
                Ok(()) if shutting_down => Ok(()),
                Ok(()) => Err(RunNodeCtlError::WorkerExited),
                Err(error) => Err(RunNodeCtlError::WorkerTaskFailed(error)),
            }
        }
    };
    // Stopped before ownership is released, so no hop runs beside a successor.
    firewall_rules.stop().await;
    outcome?;

    health_server.join().await;
    drop(service_mutex.take());
    Ok(())
}

/// The service mutex of the instances that publish `socket_path`: a file
/// beside the socket. Instances that would publish the same socket therefore
/// contend on the same mutex, so at most one of them serves it.
///
/// Every release must derive the same mutex path for the production socket,
/// `/space/run/node-ctl/service.mutex`. A release that derived another would
/// not contend with an older node-ctl during a rolling upgrade, and both
/// would be active.
fn service_mutex_path(socket_path: &Path) -> PathBuf {
    socket_path.with_file_name(SERVICE_MUTEX_FILE_NAME)
}

fn read_node_ctl_config(path: &Path) -> Result<NodeCtlConfig, RunNodeCtlError> {
    if !path.exists() {
        return Ok(NodeCtlConfig::default());
    }

    let contents = std::fs::read_to_string(path).map_err(|source| RunNodeCtlError::ReadConfig {
        path: path.to_path_buf(),
        source,
    })?;
    toml::from_str(&contents).map_err(|source| RunNodeCtlError::ParseConfig {
        path: path.to_path_buf(),
        source,
    })
}

fn resolve_poll_interval(cli: &NodeCtlRunConfig, config: &NodeCtlConfig) -> u64 {
    let requested = cli
        .poll_interval_secs
        .or(config.reconciliation.poll_interval_secs)
        .unwrap_or(DEFAULT_POLL_INTERVAL_SECS);
    bound_poll_interval(Duration::from_secs(requested)).as_secs()
}

/// At least a second, and no longer than the cluster's node-status freshness
/// window fully covers: a longer interval would leave a healthy idle node
/// reading stale between its ticks.
fn bound_poll_interval(requested: Duration) -> Duration {
    if requested > MAX_NODE_CTL_POLL_INTERVAL {
        tracing::warn!(
            requested_secs = requested.as_secs(),
            max_secs = MAX_NODE_CTL_POLL_INTERVAL.as_secs(),
            "poll interval exceeds what the cluster's node-status freshness window covers; using the maximum"
        );
    }
    requested.clamp(Duration::from_secs(1), MAX_NODE_CTL_POLL_INTERVAL)
}

fn resolve_cluster_node_api_endpoint(config: &NodeCtlConfig) -> Option<String> {
    std::env::var(SPACE_INTERNAL_API_ENDPOINT_ENV)
        .ok()
        .and_then(|value| non_empty(value.as_str()))
        .or_else(|| {
            config
                .cluster
                .node_api_endpoint
                .as_deref()
                .and_then(non_empty)
        })
}

fn non_empty(value: &str) -> Option<String> {
    let value = value.trim();
    (!value.is_empty()).then(|| value.to_string())
}

fn init_reconciliation_status(conn: &Connection, poll_interval_secs: u64) -> database::Result<()> {
    let now = now_secs();
    for name in [
        NETWORK_POLICY_RECONCILER,
        SANDBOX_DESIRED_STATE_RECONCILER,
        TEMPLATE_BASE_SNAPSHOT_POLICY_RECONCILER,
        TEMPLATE_DESIRED_STATE_RECONCILER,
        RUNTIME_PROVISIONING_RECONCILER,
        NODE_STATE_OUTBOUND_RECONCILER,
        NETWORK_POLICY_OUTBOUND_RECONCILER,
        SANDBOX_INVENTORY_OUTBOUND_RECONCILER,
        TEMPLATE_INVENTORY_OUTBOUND_RECONCILER,
        NODE_STATUS_OUTBOUND_RECONCILER,
    ] {
        reconciliation_status::register(conn, name, poll_interval_secs.cast_signed(), now)?;
    }
    Ok(())
}

fn now_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
        .cast_signed()
}

fn resolve_node_id(path: &Path) -> Result<String, RunNodeCtlError> {
    if let Ok(value) = std::env::var(SPACE_NODE_ID_ENV)
        && !value.trim().is_empty()
    {
        return Ok(value.trim().to_string());
    }
    let content = std::fs::read_to_string(path).map_err(|source| RunNodeCtlError::ReadNodeId {
        path: path.to_path_buf(),
        source,
    })?;
    let content = content.trim();
    if content.is_empty() {
        return Err(RunNodeCtlError::EmptyNodeId {
            path: path.to_path_buf(),
        });
    }
    Ok(content.to_string())
}

fn resolve_node_role(
    cli: &NodeCtlRunConfig,
    config: &NodeCtlConfig,
) -> Result<Option<NodeRole>, RunNodeCtlError> {
    if let Some(role) = cli.role.as_deref().and_then(non_empty) {
        return parse_node_role(&role).map(Some);
    }
    if let Ok(role) = std::env::var(SPACE_NODE_ROLE_ENV)
        && let Some(role) = non_empty(&role)
    {
        return parse_node_role(&role).map(Some);
    }
    if let Some(role) = config.role.as_deref().and_then(non_empty) {
        return parse_node_role(&role).map(Some);
    }
    Ok(None)
}

fn parse_node_role(value: &str) -> Result<NodeRole, RunNodeCtlError> {
    match value.trim().to_ascii_lowercase().as_str() {
        "cluster" => Ok(NodeRole::Cluster),
        "worker" => Ok(NodeRole::Worker),
        "builder" => Ok(NodeRole::Builder),
        other => Err(RunNodeCtlError::UnsupportedNodeRole {
            role: other.to_string(),
        }),
    }
}

fn proto_node_role(role: Option<NodeRole>) -> Option<i32> {
    role.map(|role| role as i32)
}

fn node_role_label(role: Option<NodeRole>) -> &'static str {
    match role {
        Some(NodeRole::Cluster) => "cluster",
        Some(NodeRole::Worker) => "worker",
        Some(NodeRole::Builder) => "builder",
        None => "-",
    }
}

/// The poll period for a configured interval; a zero interval polls every
/// second rather than spinning.
fn poll_interval(interval_secs: u64) -> Duration {
    Duration::from_secs(interval_secs.max(1))
}

fn spawn_poll_loop(
    tx: mpsc::Sender<WorkItem>,
    interval_secs: u64,
    shutdown_token: CancellationToken,
) {
    tokio::spawn(async move {
        let period = poll_interval(interval_secs);
        let interval_secs = period.as_secs();
        let mut interval = tokio::time::interval(period);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                () = shutdown_token.cancelled() => break,
                _ = interval.tick() => {}
            }
            let next_due_at = now_secs().saturating_add(interval_secs.cast_signed());
            if tx.send(WorkItem::TimerTick { next_due_at }).await.is_err() {
                break;
            }
        }
    });
}

#[tonic::async_trait]
impl NodeCtl for NodeCtlService {
    async fn get_reconciliation_status(
        &self,
        request: Request<GetReconciliationStatusRequest>,
    ) -> Result<Response<GetReconciliationStatusResponse>, Status> {
        self.peer_authorizer.authorize_request(
            &request,
            "GetReconciliationStatus",
            ALLOW_NODE_CTL_OBSERVER,
        )?;
        let reconciliations = read_reconciliation_statuses(&self.db)
            .map_err(|error| Status::internal(format!("read reconciliation status: {error}")))?;
        let sync_overrides = dirty_state::list_overrides(&self.db)
            .map_err(|error| Status::internal(format!("read facet sync overrides: {error}")))?;
        Ok(Response::new(GetReconciliationStatusResponse {
            reconciliations,
            sync_overrides,
        }))
    }

    async fn report_volume_capability(
        &self,
        request: Request<ReportVolumeCapabilityRequest>,
    ) -> Result<Response<ReportVolumeCapabilityResponse>, Status> {
        self.peer_authorizer.authorize_request(
            &request,
            "ReportVolumeCapability",
            ALLOW_NODE_CTL_VOLUME_REPORT,
        )?;
        self.node_api_volume_report
            .record(request.into_inner().serves_s3_volumes);
        Ok(Response::new(ReportVolumeCapabilityResponse {}))
    }

    async fn get_controller_state(
        &self,
        request: Request<GetControllerStateRequest>,
    ) -> Result<Response<GetControllerStateResponse>, Status> {
        self.peer_authorizer.authorize_request(
            &request,
            "GetControllerState",
            ALLOW_NODE_CTL_OBSERVER,
        )?;
        let request = request.into_inner();
        let facet_filter = request
            .facet
            .as_deref()
            .map(str::trim)
            .filter(|facet| !facet.is_empty());
        if let Some(facet) = facet_filter
            && facets::FacetKind::parse(facet).is_none()
        {
            return Err(Status::invalid_argument(format!("unknown facet {facet:?}")));
        }

        let reconciliations = read_reconciliation_statuses(&self.db)
            .map_err(|error| Status::internal(format!("read reconciliation status: {error}")))?;
        let sync_overrides = dirty_state::list_overrides(&self.db)
            .map_err(|error| Status::internal(format!("read facet sync overrides: {error}")))?;
        let outbound_queue = if request.include_queue {
            dirty_state::list_queue(&self.db, facet_filter)
                .map_err(|error| Status::internal(format!("read outbound queue: {error}")))?
        } else {
            Vec::new()
        };
        let facets = build_controller_facets(&reconciliations, &sync_overrides, facet_filter);

        Ok(Response::new(GetControllerStateResponse {
            facets,
            outbound_queue,
            sync_overrides,
            cluster_sync_configured: cluster_sync_configured(),
        }))
    }

    async fn refresh_facet_state(
        &self,
        request: Request<RefreshFacetStateRequest>,
    ) -> Result<Response<RefreshFacetStateResponse>, Status> {
        self.peer_authorizer.authorize_request(
            &request,
            "RefreshFacetState",
            ALLOW_NODE_CTL_REFRESH,
        )?;
        let refs = request
            .into_inner()
            .refs
            .into_iter()
            .map(dirty_state::FacetRef::from_proto)
            .collect::<Result<Vec<_>, _>>()
            .map_err(Status::invalid_argument)?;
        let refs = if refs.is_empty() {
            facets::default_inbound_refs()
        } else {
            refs
        };
        facets::validate_refs(&refs).map_err(Status::invalid_argument)?;
        for reference in &refs {
            let facet = facets::FacetKind::parse(&reference.facet)
                .ok_or_else(|| Status::invalid_argument("unknown facet"))?;
            if !facet.supports_inbound() {
                return Err(Status::invalid_argument(format!(
                    "facet {} does not support inbound reconciliation",
                    reference.facet
                )));
            }
        }
        self.tx
            .send(WorkItem::ManualRefresh { refs })
            .await
            .map_err(|_closed| Status::unavailable("node-ctl worker stopped"))?;
        Ok(Response::new(RefreshFacetStateResponse {}))
    }

    async fn trigger_state_reconciliation(
        &self,
        request: Request<TriggerStateReconciliationRequest>,
    ) -> Result<Response<TriggerStateReconciliationResponse>, Status> {
        self.peer_authorizer.authorize_request(
            &request,
            "TriggerStateReconciliation",
            ALLOW_NODE_CTL_REFRESH,
        )?;
        let reason = trigger_request_reason(request.into_inner());
        if let Some(firewall_rules) = &self.firewall_rules
            && reason.includes(ReconcileReason::FirewallRulesChanged)
        {
            firewall_rules.wake();
        }
        self.cluster_reconcile_trigger.trigger(reason).await?;
        Ok(Response::new(TriggerStateReconciliationResponse {}))
    }

    async fn mark_facet_dirty(
        &self,
        request: Request<MarkFacetDirtyRequest>,
    ) -> Result<Response<MarkFacetDirtyResponse>, Status> {
        self.peer_authorizer.authorize_request(
            &request,
            "MarkFacetDirty",
            ALLOW_NODE_CTL_MARK_DIRTY,
        )?;
        let refs = request
            .into_inner()
            .refs
            .into_iter()
            .map(dirty_state::FacetRef::from_proto)
            .collect::<Result<Vec<_>, _>>()
            .map_err(Status::invalid_argument)?;
        if refs.is_empty() {
            return Ok(Response::new(MarkFacetDirtyResponse {}));
        }
        facets::validate_refs(&refs).map_err(Status::invalid_argument)?;
        {
            let db = self
                .db
                .lock()
                .map_err(|_poisoned| Status::internal("node-ctl database lock poisoned"))?;
            dirty_state::mark_refs(&db, &refs)
                .map_err(|error| Status::internal(format!("mark facet dirty: {error}")))?;
        }
        match self.tx.try_send(WorkItem::SyncDirty) {
            Ok(()) => {}
            Err(tokio::sync::mpsc::error::TrySendError::Full(item)) => {
                tracing::warn!("node-ctl work queue full while scheduling dirty sync; waiting");
                self.tx
                    .send(item)
                    .await
                    .map_err(|_closed| Status::unavailable("node-ctl worker stopped"))?;
            }
            Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {
                return Err(Status::unavailable("node-ctl worker stopped"));
            }
        }
        Ok(Response::new(MarkFacetDirtyResponse {}))
    }

    async fn set_facet_sync_disabled(
        &self,
        request: Request<SetFacetSyncDisabledRequest>,
    ) -> Result<Response<SetFacetSyncDisabledResponse>, Status> {
        self.peer_authorizer.authorize_request(
            &request,
            "SetFacetSyncDisabled",
            ALLOW_NODE_CTL_OPERATOR,
        )?;
        let request = request.into_inner();
        let facet = facets::FacetKind::parse(&request.facet).ok_or_else(|| {
            Status::invalid_argument(format!("unknown facet {:?}", request.facet))
        })?;
        let direction = dirty_state::SyncDirection::try_from(
            FacetDirection::try_from(request.direction).unwrap_or(FacetDirection::Unspecified),
        )
        .map_err(Status::invalid_argument)?;
        if direction == dirty_state::SyncDirection::Inbound && !facet.supports_inbound() {
            return Err(Status::invalid_argument(format!(
                "facet {} does not support inbound reconciliation",
                facet.name()
            )));
        }
        if direction == dirty_state::SyncDirection::Outbound && !facet.supports_outbound() {
            return Err(Status::invalid_argument(format!(
                "facet {} does not support outbound reconciliation",
                facet.name()
            )));
        }
        if request.disabled {
            let disabled_until = if request.no_expiry {
                None
            } else {
                let ttl = request.ttl_secs.unwrap_or(DEFAULT_DISABLE_TTL_SECS);
                if ttl == 0 {
                    return Err(Status::invalid_argument("ttl_secs must be greater than 0"));
                }
                Some(now_secs().saturating_add(i64::try_from(ttl).unwrap_or(i64::MAX)))
            };
            dirty_state::set_disabled(
                &self.db,
                facet.name(),
                direction,
                disabled_until,
                request.reason.trim(),
            )
            .map_err(|error| Status::internal(format!("set facet sync override: {error}")))?;
        } else {
            dirty_state::clear_disabled(&self.db, facet.name(), direction)
                .map_err(|error| Status::internal(format!("clear facet sync override: {error}")))?;
        }
        Ok(Response::new(SetFacetSyncDisabledResponse {}))
    }
}

impl NodeCtlWorker {
    async fn run(mut self, shutdown_token: CancellationToken) {
        loop {
            let work = tokio::select! {
                // Queued work before a due retry: a tick waiting behind the
                // retry would publish the same facets straight after it.
                biased;
                () = shutdown_token.cancelled() => break,
                work = self.rx.recv() => work,
                () = self.outbound_retry.until_due() => {
                    let refs = self.outbound_retry.take();
                    self.run_outbound_sync(refs, OutboundPass::Retry, shutdown_token.child_token())
                        .await;
                    continue;
                }
            };
            let Some(work) = work else {
                break;
            };
            match work {
                WorkItem::TimerTick { next_due_at } => {
                    if let Err(error) = self.mark_next_due(next_due_at) {
                        tracing::warn!(%error, "failed to persist next node-ctl reconciliation time");
                    }
                    self.run_inbound_reconcile(
                        facets::periodic_inbound_refs(),
                        shutdown_token.child_token(),
                    )
                    .await;
                    // The timer is the backstop for refs no trigger delivered.
                    if let Some(claim) = self.claim_cluster_reconcile_refs().await {
                        self.apply_cluster_claim("timer", claim, shutdown_token.child_token())
                            .await;
                    }
                    self.run_outbound_sync(
                        facets::periodic_outbound_refs(),
                        OutboundPass::Scheduled,
                        shutdown_token.child_token(),
                    )
                    .await;
                    tokio::select! {
                        () = shutdown_token.cancelled() => break,
                        () = self.orphan_inventory.observe() => {}
                    }
                }
                WorkItem::ManualRefresh { refs } => {
                    self.run_inbound_reconcile(refs, shutdown_token.child_token())
                        .await;
                    self.run_outbound_sync(
                        Vec::new(),
                        OutboundPass::Scheduled,
                        shutdown_token.child_token(),
                    )
                    .await;
                }
                WorkItem::DrainClusterQueue => {
                    self.run_cluster_queue_drain(shutdown_token.child_token())
                        .await;
                }
                WorkItem::SyncDirty => {
                    self.run_outbound_sync(
                        Vec::new(),
                        OutboundPass::Scheduled,
                        shutdown_token.child_token(),
                    )
                    .await;
                }
            }
        }
    }

    async fn run_cluster_queue_drain(&self, shutdown_token: CancellationToken) {
        let start = self.cluster_reconcile_trigger.mark_started().await;
        tracing::debug!(
            reason = %start.reason,
            "starting triggered cluster reconcile queue drain"
        );
        let force_follow_up = drain_cluster_batches(&shutdown_token, || async {
            let claim = self.claim_cluster_reconcile_refs().await?;
            Some(
                self.apply_cluster_claim("trigger", claim, shutdown_token.child_token())
                    .await,
            )
        })
        .await;
        self.cluster_reconcile_trigger
            .mark_finished(start.epoch, force_follow_up)
            .await;
    }

    async fn run_inbound_reconcile(
        &self,
        refs: Vec<dirty_state::FacetRef>,
        shutdown_token: CancellationToken,
    ) -> BTreeMap<facets::FacetKind, Result<InboundFacetResult, InboundFacetFailure>> {
        let mut report = BTreeMap::new();
        let scopes = group_refs(refs);
        if !cluster_sync_configured() {
            for facet in scopes.keys().copied() {
                if !facet.supports_inbound() {
                    report.insert(facet, Ok(InboundFacetResult::default()));
                    continue;
                }
                let status_name = inbound_reconciler_name(facet);
                if let Err(error) = self.mark_reconcile_started_for(status_name) {
                    tracing::warn!(%error, "failed to persist skipped inbound reconciliation start");
                }
                if let Err(error) =
                    self.mark_reconcile_finished_for(status_name, &ReconcileStats::default(), None)
                {
                    tracing::warn!(%error, "failed to persist skipped inbound reconciliation result");
                }
                report.insert(facet, Ok(InboundFacetResult::default()));
            }
            return report;
        }

        let mut jobs = Vec::new();
        let sandbox_listing = facets::InboundSandboxListing::default();
        for (facet, scope) in scopes {
            if !facet.supports_inbound() {
                report.insert(facet, Ok(InboundFacetResult::default()));
                continue;
            }

            let status_name = inbound_reconciler_name(facet);
            if let Err(error) = self.mark_reconcile_started_for(status_name) {
                tracing::warn!(%error, "failed to persist inbound reconciliation start");
            }

            match dirty_state::is_disabled(
                &self.db,
                facet.name(),
                dirty_state::SyncDirection::Inbound,
            ) {
                Ok(true) => {
                    if let Err(error) = self.mark_reconcile_finished_for(
                        status_name,
                        &ReconcileStats::default(),
                        None,
                    ) {
                        tracing::warn!(%error, "failed to persist disabled inbound reconciliation result");
                    }
                    report.insert(facet, Ok(InboundFacetResult::default()));
                }
                Ok(false) => {
                    let node_id = self.node_id.clone();
                    let node_role = self.node_role;
                    let poll_interval = self.poll_interval;
                    let provisioning = self.runtime_provisioning.clone();
                    let sandbox_listing = sandbox_listing.clone();
                    let facet_token = shutdown_token.child_token();
                    let (scope_kind, scope_items) = facet_scope_span_fields(&scope);
                    let span = tracing::info_span!(
                        "node_ctl.reconcile",
                        direction = "inbound",
                        facet = facet.name(),
                        node_id = %node_id,
                        scope = scope_kind,
                        scope_items,
                    );
                    jobs.push(
                        async move {
                            let started_at = Instant::now();
                            let progress = FacetProgress::new();
                            let pass = facet.run_inbound(
                                &node_id,
                                node_role,
                                scope,
                                progress.clone(),
                                poll_interval,
                                facets::InboundPass {
                                    provisioning: &provisioning,
                                    sandbox_listing: &sandbox_listing,
                                },
                            );
                            let result = watch_inbound_facet(
                                facet,
                                &facet_token,
                                &progress,
                                FACET_RUN_TIMEOUT,
                                pass,
                            )
                            .await;
                            (facet, status_name, started_at, result)
                        }
                        .instrument(span),
                    );
                }
                Err(error) => {
                    let error = format!("read inbound sync override: {error}");
                    if let Err(db_error) = self.mark_reconcile_finished_for(
                        status_name,
                        &ReconcileStats::default(),
                        Some(&error),
                    ) {
                        tracing::warn!(%db_error, "failed to persist inbound reconciliation result");
                    }
                    report.insert(facet, Err(error.into()));
                }
            }
        }

        for (facet, status_name, started_at, result) in join_all(jobs).await {
            let empty_stats = ReconcileStats::default();
            let (stats, error) = match &result {
                Ok(result) if result.element_errors.is_empty() => (&result.stats, None),
                Ok(result) => (
                    &result.stats,
                    Some(format!(
                        "failed to reconcile {} {} item(s)",
                        result.element_errors.len(),
                        facet.name()
                    )),
                ),
                Err(error) => {
                    tracing::warn!(facet = facet.name(), %error, "inbound facet reconciliation failed");
                    (&empty_stats, Some(error.message.clone()))
                }
            };
            let result_label = if error.is_some() { "error" } else { "ok" };
            pplx_space_reconcile_metrics::run_duration(
                facet.name(),
                "inbound",
                result_label,
                "node_ctl",
                started_at,
            );
            pplx_space_reconcile_metrics::run_items(
                facet.name(),
                "inbound",
                result_label,
                stats
                    .templates_applied
                    .saturating_add(stats.sandboxes_applied),
            );
            if let Err(error) =
                self.mark_reconcile_finished_for(status_name, stats, error.as_deref())
            {
                tracing::warn!(%error, "failed to persist inbound reconciliation result");
            }
            report.insert(facet, result);
        }
        report
    }

    /// Publish the dirty outbound facets plus `periodic_refs`, then schedule
    /// a retry of any full publish that failed (see `outbound_retry`).
    async fn run_outbound_sync(
        &mut self,
        periodic_refs: Vec<dirty_state::FacetRef>,
        pass: OutboundPass,
        shutdown_token: CancellationToken,
    ) {
        let outcome = self
            .publish_outbound(periodic_refs, pass, shutdown_token.clone())
            .await;
        // A pass cut short by shutdown says nothing about the cluster.
        if shutdown_token.is_cancelled() {
            return;
        }
        if let Some(end) = self
            .outbound_retry
            .record(pass, outcome, tokio::time::Instant::now())
        {
            end.log(pass);
        }
    }

    async fn publish_outbound(
        &mut self,
        periodic_refs: Vec<dirty_state::FacetRef>,
        pass: OutboundPass,
        shutdown_token: CancellationToken,
    ) -> OutboundOutcome {
        let mut outcome = OutboundOutcome::default();
        let mut batch = match dirty_state::read(&self.db) {
            Ok(batch) => batch,
            Err(error) => {
                tracing::warn!(%error, "failed to read dirty node state");
                return OutboundOutcome::none_published(&periodic_refs);
            }
        };
        // The node-local Kubernetes object reconciles (template-presence node
        // metadata, network-slot status capacity, the SSD placement labels, and
        // the host-CPU label) share this cadence: the template-inventory facet
        // is pushed on every periodic outbound tick, so gating on it runs each
        // of these reconciles every tick and self-heals drift. A retry's own
        // template-inventory ref does not run them: they do not go through
        // the cluster, and the pass it retries already ran them. Dirty
        // template-inventory work the retry pass picks up still does.
        let carries_template_inventory = |batch: &dirty_state::DirtyFacetBatch| {
            batch.facets().any(|(facet_name, _)| {
                facets::FacetKind::parse(facet_name) == Some(facets::FacetKind::TemplateInventory)
            })
        };
        let dirty_template_inventory = carries_template_inventory(&batch);
        for reference in periodic_refs {
            batch.push_ref(reference);
        }
        if batch.is_empty() {
            return outcome;
        }
        let reconcile_node_objects = match pass {
            OutboundPass::Scheduled => carries_template_inventory(&batch),
            OutboundPass::Retry => dirty_template_inventory,
        };
        // The Node label and the published status must agree within a pass, so
        // the status starts from what the label was given.
        let mut label_given = None;
        if reconcile_node_objects && let Some(node_objects) = &mut self.node_objects {
            self.volume_answer.start(&self.volume_parts).await;
            node_objects.reconcile_node_objects().await;
            let answer = self
                .volume_answer
                .current(&*self.volume_parts, self.poll_interval)
                .await;
            // Before the first answer the label stays as it is.
            if let Some(ability) = answer {
                node_objects
                    .reconcile_s3_volume_ability(ability.was_true())
                    .await;
            }
            label_given = Some(answer.unwrap_or_default());
        }

        if !self.publisher.cluster_configured() {
            for (facet_name, items) in batch.facets() {
                let Some(facet) = facets::FacetKind::parse(facet_name) else {
                    continue;
                };
                if !facet.supports_outbound() {
                    continue;
                }
                if items.is_none() {
                    outcome.settled(facet);
                }
                let status_name = outbound_reconciler_name(facet);
                if let Err(error) = self.mark_reconcile_started_for(status_name) {
                    tracing::warn!(%error, "failed to persist skipped outbound sync start");
                }
                if let Err(error) =
                    self.mark_reconcile_finished_for(status_name, &ReconcileStats::default(), None)
                {
                    tracing::warn!(%error, "failed to persist skipped outbound sync result");
                }
            }
            return outcome;
        }

        let mut succeeded = batch.empty_with_claim();
        let scopes = batch
            .facets()
            .map(|(facet_name, items)| (facet_name.to_string(), items))
            .collect::<Vec<_>>();
        let mut jobs = Vec::new();
        let mut node_status_for_batch: Option<Option<OutboundNodeStatus>> = None;
        for (facet_name, items) in scopes {
            let Some(facet) = facets::FacetKind::parse(&facet_name) else {
                succeeded.copy_scope_from(&batch, &facet_name);
                continue;
            };
            if !facet.supports_outbound() {
                succeeded.copy_scope_from(&batch, facet.name());
                continue;
            }
            let status_name = outbound_reconciler_name(facet);
            if let Err(error) = self.mark_reconcile_started_for(status_name) {
                tracing::warn!(%error, "failed to persist outbound sync start");
            }
            let scope = facets::FacetScope::from_optional_items(items);
            match dirty_state::is_disabled(
                &self.db,
                facet.name(),
                dirty_state::SyncDirection::Outbound,
            ) {
                Ok(true) => {
                    if scope == facets::FacetScope::Full {
                        outcome.settled(facet);
                    }
                    if let Err(db_error) = self.mark_reconcile_finished_for(
                        status_name,
                        &ReconcileStats::default(),
                        None,
                    ) {
                        tracing::warn!(%db_error, "failed to persist disabled outbound sync result");
                    }
                    continue;
                }
                Ok(false) => {}
                Err(error) => {
                    let error = format!("read outbound sync override: {error}");
                    if scope == facets::FacetScope::Full {
                        outcome.failed(facet, &facets::OutboundError::Other(error.clone()));
                    }
                    let mut failed = batch.empty_with_claim();
                    failed.copy_scope_from(&batch, facet.name());
                    if let Err(db_error) = dirty_state::mark_error(&self.db, &failed, &error) {
                        tracing::warn!(%db_error, "failed to persist dirty node state sync error");
                    }
                    if let Err(db_error) = self.mark_reconcile_finished_for(
                        status_name,
                        &ReconcileStats::default(),
                        Some(&error),
                    ) {
                        tracing::warn!(%db_error, "failed to persist outbound sync result");
                    }
                    continue;
                }
            }

            let node_id = self.node_id.clone();
            let node_role = self.node_role;
            let node_status = if let Some(node_status) = &node_status_for_batch {
                node_status.clone()
            } else {
                let node_status = self.node_status_for_publish(label_given).await;
                node_status_for_batch = Some(node_status.clone());
                node_status
            };
            let facet_token = shutdown_token.child_token();
            let (scope_kind, scope_items) = facet_scope_span_fields(&scope);
            let span = tracing::info_span!(
                "node_ctl.reconcile",
                direction = "outbound",
                facet = facet.name(),
                node_id = %node_id,
                scope = scope_kind,
                scope_items,
                pass = pass.as_str(),
            );
            let publisher = self.publisher.clone();
            jobs.push(
                async move {
                    let full = scope == facets::FacetScope::Full;
                    let started_at = Instant::now();
                    let timeout = tokio::time::sleep(FACET_RUN_TIMEOUT);
                    tokio::pin!(timeout);
                    let result = tokio::select! {
                        () = facet_token.cancelled() => Err(facets::OutboundError::Other(format!(
                            "outbound facet {} cancelled during shutdown",
                            facet.name(),
                        ))),
                        () = &mut timeout => Err(facets::OutboundError::Other(format!(
                            "outbound facet {} timed out after {}s",
                            facet.name(),
                            FACET_RUN_TIMEOUT.as_secs()
                        ))),
                        result = publisher.publish(facet, &node_id, node_role, scope, node_status) => result,
                    };
                    (facet, full, status_name, started_at, result)
                }
                .instrument(span),
            );
        }

        for (facet, full, status_name, started_at, result) in join_all(jobs).await {
            if full {
                match &result {
                    Ok(_) => outcome.settled(facet),
                    Err(error) => outcome.failed(facet, error),
                }
            }
            match result {
                Err(error) => {
                    let error = error.to_string();
                    pplx_space_reconcile_metrics::run_duration(
                        facet.name(),
                        "outbound",
                        "error",
                        pass.metric_trigger(),
                        started_at,
                    );
                    tracing::warn!(
                        facet = facet.name(),
                        pass = pass.as_str(),
                        %error,
                        "outbound facet sync failed"
                    );
                    let mut failed = batch.empty_with_claim();
                    failed.copy_scope_from(&batch, facet.name());
                    if let Err(db_error) = dirty_state::mark_error(&self.db, &failed, &error) {
                        tracing::warn!(%db_error, "failed to persist dirty node state sync error");
                    }
                    if let Err(db_error) = self.mark_reconcile_finished_for(
                        status_name,
                        &ReconcileStats::default(),
                        Some(&error),
                    ) {
                        tracing::warn!(%db_error, "failed to persist outbound sync result");
                    }
                }
                Ok(stats) => {
                    pplx_space_reconcile_metrics::run_duration(
                        facet.name(),
                        "outbound",
                        "ok",
                        pass.metric_trigger(),
                        started_at,
                    );
                    pplx_space_reconcile_metrics::run_items(
                        facet.name(),
                        "outbound",
                        "ok",
                        stats
                            .templates_applied
                            .saturating_add(stats.sandboxes_applied),
                    );
                    if let Err(db_error) =
                        self.mark_reconcile_finished_for(status_name, &stats, None)
                    {
                        tracing::warn!(%db_error, "failed to persist outbound sync result");
                    }
                    succeeded.copy_scope_from(&batch, facet.name());
                }
            }
        }

        if !succeeded.is_empty()
            && let Err(db_error) = dirty_state::clear(&self.db, &succeeded)
        {
            tracing::warn!(%db_error, "failed to clear dirty node state");
        }
        outcome
    }

    fn mark_next_due(&self, next_due_at: i64) -> database::Result<()> {
        let db = self
            .db
            .lock()
            .map_err(|_poisoned| database::Error::invalid_query())?;
        let tx = Transaction::deferred(&db)?;
        for name in [
            NETWORK_POLICY_RECONCILER,
            SANDBOX_DESIRED_STATE_RECONCILER,
            TEMPLATE_BASE_SNAPSHOT_POLICY_RECONCILER,
            TEMPLATE_DESIRED_STATE_RECONCILER,
            RUNTIME_PROVISIONING_RECONCILER,
            NODE_STATE_OUTBOUND_RECONCILER,
            NETWORK_POLICY_OUTBOUND_RECONCILER,
            SANDBOX_INVENTORY_OUTBOUND_RECONCILER,
            TEMPLATE_INVENTORY_OUTBOUND_RECONCILER,
            NODE_STATUS_OUTBOUND_RECONCILER,
        ] {
            reconciliation_status::set_next_due(&tx, name, next_due_at, now_secs())?;
        }
        tx.commit()
    }

    async fn node_status_for_publish(
        &mut self,
        label_given: Option<volume_ability_report::VolumeAbility>,
    ) -> Option<OutboundNodeStatus> {
        if label_given.is_none() {
            self.volume_answer.start(&self.volume_parts).await;
        }
        let scheduling = self.scheduling_status_for_publish().await;
        let reads_twin_metadata = twin_metadata_report::read(self.template_manager.clone()).await;
        let ability = match label_given {
            Some(given) => {
                let holds = given.holds(&*self.volume_parts);
                // It can run out while the label is written or the status is
                // read. The label then goes too.
                if given.was_true()
                    && !holds
                    && let Some(node_objects) = &mut self.node_objects
                {
                    node_objects.reconcile_s3_volume_ability(false).await;
                }
                if holds { given } else { Default::default() }
            }
            None => self
                .volume_answer
                .current(&*self.volume_parts, self.poll_interval)
                .await
                .unwrap_or_default(),
        };
        let status = PublishedNodeStatus {
            scheduling_status: scheduling.status as i32,
            scheduling_reason: scheduling.reason,
            network_slots_ready: scheduling.ready,
            network_pool_min_ready: scheduling.min_ready,
            network_slots_degraded: scheduling.degraded,
            network_slots_quarantined: scheduling.quarantined,
            network_slots_total: scheduling.total,
            network_slots_leased: scheduling.leased,
            network_pool_max_slots: scheduling.max_slots,
            node_ctl: Some(
                self.node_ctl_status_for_publish(reads_twin_metadata, ability.was_true()),
            ),
        };
        Some(OutboundNodeStatus {
            status,
            ability,
            sources: Arc::clone(&self.volume_parts),
        })
    }

    async fn scheduling_status_for_publish(&self) -> SchedulingSnapshot {
        let response = match self
            .network_pool_status_reader
            .read(
                self.node_manager.clone(),
                local_manager_request(
                    pplx_space_node_mgr_client::proto::NetworkPoolStatusRequest::default(),
                    false,
                ),
            )
            .await
        {
            Ok(status) => {
                if let Some(error) = status.fallback_error() {
                    tracing::warn!(
                        %error,
                        "node-manager network pool status unavailable; reusing recent status for node scheduling publish"
                    );
                }
                status.response
            }
            Err(error) => {
                return SchedulingSnapshot {
                    status: NodeSchedulingStatus::Unavailable,
                    reason: format!("node-manager status failed: {error}"),
                    ready: 0,
                    min_ready: 0,
                    degraded: 0,
                    quarantined: 0,
                    total: 0,
                    leased: 0,
                    max_slots: 0,
                };
            }
        };

        use pplx_space_node_mgr_client::proto::NetworkPoolStatus;
        let pool_status =
            NetworkPoolStatus::try_from(response.network_pool_status).unwrap_or_default();
        let status = match pool_status {
            NetworkPoolStatus::Healthy => {
                if response.network_pool_max_slots > 0
                    && response.network_slots_leased >= response.network_pool_max_slots
                {
                    NodeSchedulingStatus::Full
                } else if response.network_slots_ready >= response.network_pool_min_ready {
                    NodeSchedulingStatus::Ready
                } else {
                    NodeSchedulingStatus::Warming
                }
            }
            NetworkPoolStatus::Warming => NodeSchedulingStatus::Warming,
            NetworkPoolStatus::Draining => NodeSchedulingStatus::Draining,
            NetworkPoolStatus::Degraded => NodeSchedulingStatus::Degraded,
            NetworkPoolStatus::Empty => NodeSchedulingStatus::Empty,
            NetworkPoolStatus::Unspecified => NodeSchedulingStatus::Unavailable,
        };
        let reason = match status {
            NodeSchedulingStatus::Ready => format!(
                "ready slots {} >= min_ready {}",
                response.network_slots_ready, response.network_pool_min_ready
            ),
            NodeSchedulingStatus::Warming => format!(
                "warming network pool: ready slots {} < min_ready {}",
                response.network_slots_ready, response.network_pool_min_ready
            ),
            NodeSchedulingStatus::Full => format!(
                "network pool full: leased slots {} >= max_slots {}",
                response.network_slots_leased, response.network_pool_max_slots
            ),
            NodeSchedulingStatus::Draining => "network pool is draining".to_string(),
            NodeSchedulingStatus::Degraded => format!(
                "network pool degraded: degraded={} quarantined={}",
                response.network_slots_degraded, response.network_slots_quarantined
            ),
            NodeSchedulingStatus::Empty => "network pool has no ready slots".to_string(),
            NodeSchedulingStatus::Unavailable | NodeSchedulingStatus::Unspecified => {
                "network pool status unavailable".to_string()
            }
        };

        let mut snapshot = SchedulingSnapshot {
            status,
            reason,
            ready: response.network_slots_ready,
            min_ready: response.network_pool_min_ready,
            degraded: response.network_slots_degraded,
            quarantined: response.network_slots_quarantined,
            total: response.network_slots_total,
            leased: response.network_slots_leased,
            max_slots: response.network_pool_max_slots,
        };
        self.apply_node_resource_status(&mut snapshot).await;
        snapshot
    }

    async fn apply_node_resource_status(&self, snapshot: &mut SchedulingSnapshot) {
        let status = self
            .resource_status_reader
            .read(
                self.node_manager.clone(),
                local_manager_request(
                    pplx_space_node_mgr_client::proto::NodeResourceStatusRequest {},
                    false,
                ),
            )
            .await;
        let status = match status {
            Ok(status) => status,
            Err(error) => {
                snapshot.status = NodeSchedulingStatus::Unavailable;
                snapshot.reason = format!("node-manager resource status failed: {error}");
                return;
            }
        };
        if let Some(error) = status.fallback_error() {
            tracing::warn!(
                %error,
                "node-manager resource status unavailable; reusing recent status for node scheduling publish"
            );
        }
        let cache_disk = match pplx_space_node_mgr_client::cache_disk_status(&status.response) {
            Ok(cache_disk) => cache_disk,
            Err(error) => {
                snapshot.status = NodeSchedulingStatus::Unavailable;
                snapshot.reason = format!("node-manager resource status failed: {error}");
                return;
            }
        };

        Self::apply_cache_disk_scheduling_effect(snapshot, cache_disk);
    }

    fn apply_cache_disk_scheduling_effect(
        snapshot: &mut SchedulingSnapshot,
        cache_disk: &pplx_space_node_mgr_client::proto::CacheDiskStatus,
    ) {
        match cache_disk.scheduling_effect() {
            CacheDiskSchedulingEffect::Open => {}
            CacheDiskSchedulingEffect::WarnOnly => {
                tracing::warn!(
                    reason = %cache_disk.admission_reason,
                    detail = %cache_disk.admission_detail,
                    "node disk admission warning threshold crossed"
                );
                snapshot.status = NodeSchedulingStatus::Full;
                snapshot.reason = format!(
                    "{}: {}",
                    cache_disk.admission_reason, cache_disk.admission_detail
                );
            }
            CacheDiskSchedulingEffect::Full => {
                snapshot.status = NodeSchedulingStatus::Full;
                snapshot.reason = format!(
                    "{}: {}",
                    cache_disk.admission_reason, cache_disk.admission_detail
                );
            }
            CacheDiskSchedulingEffect::Unavailable => {
                snapshot.status = NodeSchedulingStatus::Unavailable;
                snapshot.reason = format!(
                    "{}: {}",
                    cache_disk.admission_reason, cache_disk.admission_detail
                );
            }
        }
    }

    /// `reads_twin_metadata` is this node's template-manager's own report
    /// ([`twin_metadata_report::read`]), and `serves_s3_volumes` is
    /// [`volume_ability_report`]'s answer; both are carried in every outcome.
    fn node_ctl_status_for_publish(
        &self,
        reads_twin_metadata: Option<bool>,
        serves_s3_volumes: bool,
    ) -> NodeCtlStatus {
        let reconciliations = match read_reconciliation_statuses(&self.db) {
            Ok(reconciliations) => reconciliations,
            Err(error) => {
                tracing::warn!(%error, "failed to read reconciliation status for node state publish");
                return NodeCtlStatus {
                    reachable: false,
                    error: Some(format!("read reconciliation status failed: {error}")),
                    reconciliations: Vec::new(),
                    sync_overrides: Vec::new(),
                    reads_twin_metadata,
                    serves_s3_volumes: Some(serves_s3_volumes),
                    boot_id: self.boot_id.clone(),
                };
            }
        };
        let sync_overrides = match dirty_state::list_overrides(&self.db) {
            Ok(sync_overrides) => sync_overrides,
            Err(error) => {
                tracing::warn!(%error, "failed to read sync overrides for node state publish");
                return NodeCtlStatus {
                    reachable: false,
                    error: Some(format!("read sync overrides failed: {error}")),
                    reconciliations: Vec::new(),
                    sync_overrides: Vec::new(),
                    reads_twin_metadata,
                    serves_s3_volumes: Some(serves_s3_volumes),
                    boot_id: self.boot_id.clone(),
                };
            }
        };
        NodeCtlStatus {
            reachable: true,
            error: None,
            reconciliations,
            sync_overrides,
            reads_twin_metadata,
            serves_s3_volumes: Some(serves_s3_volumes),
            boot_id: self.boot_id.clone(),
        }
    }

    fn mark_reconcile_started_for(&self, name: &str) -> database::Result<()> {
        let now = now_secs();
        let db = self
            .db
            .lock()
            .map_err(|_poisoned| database::Error::invalid_query())?;
        reconciliation_status::mark_started(&db, name, now)
    }

    async fn claim_cluster_reconcile_refs(&self) -> Option<ClusterReconcileClaim> {
        if !cluster_sync_configured() {
            return None;
        }
        let mut client = match connect_cluster_api().await {
            Ok(client) => client,
            Err(error) => {
                tracing::warn!(%error, "failed to connect to cluster API for queued reconcile claim");
                return None;
            }
        };
        match client
            .claim_node_reconcile_refs(ClaimNodeReconcileRefsRequest {
                node_id: self.node_id.clone(),
                limit: 256,
                role: proto_node_role(self.node_role),
            })
            .await
        {
            Ok(response) => {
                let response = response.into_inner();
                let sandbox_ids = response
                    .refs
                    .iter()
                    .filter_map(claimed_ref_sandbox_id)
                    .collect::<BTreeSet<_>>();
                let refs = response
                    .refs
                    .into_iter()
                    .map(dirty_state::FacetRef::from_proto)
                    .collect::<Result<Vec<_>, _>>();
                let refs = match refs {
                    Ok(refs) => refs,
                    Err(error) => {
                        tracing::warn!(%error, "cluster returned invalid queued reconcile ref");
                        return None;
                    }
                };
                crate::metrics::reconcile::claimed(refs.len() as u64);
                if refs.is_empty() {
                    None
                } else {
                    Some(ClusterReconcileClaim {
                        claim_token: response.claim_token,
                        refs,
                        origins: response.origin_traceparents,
                        sandbox_ids,
                    })
                }
            }
            Err(error) => {
                tracing::warn!(%error, "failed to claim queued reconcile refs");
                None
            }
        }
    }

    /// Apply one claim of cluster refs and complete it, under the pass root
    /// [`ClusterPass`] describes.
    /// Returns how many of the claim's refs went back released.
    async fn apply_cluster_claim(
        &self,
        cause: &'static str,
        mut claim: ClusterReconcileClaim,
        shutdown_token: CancellationToken,
    ) -> usize {
        let refs = claim.refs.len();
        let sandbox_ids = std::mem::take(&mut claim.sandbox_ids);
        let origins = std::mem::take(&mut claim.origins);
        let span = (!origins.is_empty()).then(|| {
            let span = ClusterPass::span(&self.node_id, cause, refs, &sandbox_ids);
            pplx_space_observability::trace_propagation::link_root_to_origins(
                &span,
                origins.iter().map(String::as_str),
            );
            span
        });
        match span {
            Some(span) => {
                let completion = self
                    .run_and_complete_cluster_claim(claim, shutdown_token)
                    .instrument(span.clone())
                    .await;
                ClusterPass::record_outcome(&span, refs, completion.not_completed);
                completion.released
            }
            None => {
                let completion = self
                    .run_and_complete_cluster_claim(claim, shutdown_token)
                    .await;
                if completion.not_completed > 0 {
                    let span = ClusterPass::span(&self.node_id, cause, refs, &sandbox_ids);
                    ClusterPass::record_outcome(&span, refs, completion.not_completed);
                }
                completion.released
            }
        }
    }

    async fn run_and_complete_cluster_claim(
        &self,
        claim: ClusterReconcileClaim,
        shutdown_token: CancellationToken,
    ) -> ClaimCompletion {
        let report = self
            .run_inbound_reconcile(claim.refs.clone(), shutdown_token)
            .await;
        self.complete_cluster_reconcile_refs(claim, report).await
    }

    /// Report each claimed ref's outcome.
    async fn complete_cluster_reconcile_refs(
        &self,
        claim: ClusterReconcileClaim,
        report: BTreeMap<facets::FacetKind, Result<InboundFacetResult, InboundFacetFailure>>,
    ) -> ClaimCompletion {
        if claim.claim_token.is_empty() || claim.refs.is_empty() {
            return ClaimCompletion::default();
        }

        let refs = claim.refs.len();
        let (succeeded, failed, released) = partition_completed_refs(claim.refs, &report);
        let completion = ClaimCompletion {
            not_completed: refs.saturating_sub(succeeded.len()),
            released: released.len(),
        };
        let unsent = ClaimCompletion {
            not_completed: refs,
            released: 0,
        };

        let mut client = match connect_cluster_api().await {
            Ok(client) => client,
            Err(error) => {
                tracing::warn!(%error, "failed to connect to cluster API for queued reconcile completion");
                return unsent;
            }
        };
        if let Err(error) = client
            .complete_node_reconcile_refs(CompleteNodeReconcileRefsRequest {
                node_id: self.node_id.clone(),
                claim_token: claim.claim_token,
                succeeded,
                failed,
                released,
                role: proto_node_role(self.node_role),
            })
            .await
        {
            tracing::warn!(%error, "failed to complete queued reconcile refs");
            return unsent;
        }
        completion
    }

    fn mark_reconcile_finished_for(
        &self,
        name: &str,
        stats: &ReconcileStats,
        error: Option<&str>,
    ) -> database::Result<()> {
        let now = now_secs();
        let success = error.is_none();
        let db = self
            .db
            .lock()
            .map_err(|_poisoned| database::Error::invalid_query())?;
        reconciliation_status::mark_finished(
            &db,
            name,
            &reconciliation_status::FinishedRun {
                completed_at: now,
                success,
                templates_seen: stats.templates_seen.cast_signed(),
                sandboxes_seen: stats.sandboxes_seen.cast_signed(),
                templates_applied: stats.templates_applied.cast_signed(),
                sandboxes_applied: stats.sandboxes_applied.cast_signed(),
                last_error: error.unwrap_or(""),
            },
        )
    }
}

fn read_reconciliation_statuses(
    db: &SharedConnection,
) -> database::Result<Vec<ReconciliationStatus>> {
    let db = db
        .lock()
        .map_err(|_poisoned| database::Error::invalid_query())?;
    let rows = reconciliation_status::list(&db)?;
    Ok(rows
        .into_iter()
        .map(|row| ReconciliationStatus {
            name: row.name,
            poll_interval_secs: i64_to_u64(row.poll_interval_secs),
            last_started_at_unix_secs: i64_to_u64(row.last_started_at),
            last_completed_at_unix_secs: i64_to_u64(row.last_completed_at),
            last_success_at_unix_secs: i64_to_u64(row.last_success_at),
            next_due_at_unix_secs: i64_to_u64(row.next_due_at),
            running: row.running,
            templates_seen: i64_to_u64(row.templates_seen),
            sandboxes_seen: i64_to_u64(row.sandboxes_seen),
            templates_applied: i64_to_u64(row.templates_applied),
            sandboxes_applied: i64_to_u64(row.sandboxes_applied),
            last_error: row.last_error,
        })
        .collect())
}

fn group_refs(refs: Vec<dirty_state::FacetRef>) -> BTreeMap<facets::FacetKind, facets::FacetScope> {
    let mut grouped: BTreeMap<facets::FacetKind, Option<BTreeSet<String>>> = BTreeMap::new();
    for reference in refs {
        let Some(facet) = facets::FacetKind::parse(&reference.facet) else {
            continue;
        };
        match reference.element {
            Some(element) => {
                if let Some(Some(elements)) = grouped.get_mut(&facet) {
                    elements.insert(element);
                } else {
                    grouped.entry(facet).or_insert_with(|| {
                        let mut elements = BTreeSet::new();
                        elements.insert(element);
                        Some(elements)
                    });
                }
            }
            None => {
                grouped.insert(facet, None);
            }
        }
    }
    grouped
        .into_iter()
        .map(|(facet, items)| {
            (
                facet,
                items.map_or(facets::FacetScope::Full, |items| {
                    facets::FacetScope::Items(items.into_iter().collect::<Vec<_>>())
                }),
            )
        })
        .collect()
}

/// Claim and apply batches of the cluster's reconcile queue until it is empty,
/// shutdown, the batch limit, or a batch that sends refs back released.
/// `next_batch` claims and applies one batch and returns how many of its refs
/// went back released, or `None` when nothing was claimed. Returns whether the
/// drain should be followed up. Released refs can be claimed again at once,
/// so the drain stops there and its follow-up runs behind work already queued.
async fn drain_cluster_batches<F, Fut>(
    shutdown_token: &CancellationToken,
    mut next_batch: F,
) -> bool
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Option<usize>>,
{
    for batch_index in 0..CLUSTER_RECONCILE_DRAIN_MAX_BATCHES {
        if shutdown_token.is_cancelled() {
            return false;
        }
        let Some(released) = next_batch().await else {
            return false;
        };
        if released > 0 || batch_index + 1 == CLUSTER_RECONCILE_DRAIN_MAX_BATCHES {
            return true;
        }
    }
    false
}

fn proto_facet_ref(reference: &dirty_state::FacetRef) -> Result<ProtoFacetRef, String> {
    reference.to_proto()
}

/// The canonical id of the sandbox a claimed ref names, if it names one.
fn claimed_ref_sandbox_id(reference: &ProtoFacetRef) -> Option<String> {
    use pplx_space_node_api_client::proto::{facet_ref, network_policy_target_ref};
    let sandbox_id = match reference.element.as_ref()? {
        facet_ref::Element::SandboxId(sandbox_id) => sandbox_id,
        facet_ref::Element::NetworkPolicyTarget(target) => match target.target.as_ref()? {
            network_policy_target_ref::Target::SandboxId(sandbox_id) => sandbox_id,
            network_policy_target_ref::Target::Template(_) => return None,
        },
        facet_ref::Element::Template(_) => return None,
    };
    sandbox_id
        .parse::<pplx_space_sandbox_model::SandboxId>()
        .ok()
        .map(|sandbox_id| sandbox_id.to_string())
}

/// Sort claimed refs into succeeded, failed and released: a ref whose element
/// the pass didn't get to goes back released, even when the pass then failed.
/// A whole-facet ref whose pass failed nothing completes even if the pass
/// deferred elements: a released one could come straight back to defer some
/// again, and every full pass revisits the deferred ones first.
fn partition_completed_refs(
    refs: Vec<dirty_state::FacetRef>,
    report: &BTreeMap<facets::FacetKind, Result<InboundFacetResult, InboundFacetFailure>>,
) -> (
    Vec<ProtoFacetRef>,
    Vec<FailedNodeReconcileRef>,
    Vec<ProtoFacetRef>,
) {
    let mut succeeded = Vec::new();
    let mut failed = Vec::new();
    let mut released = Vec::new();
    for reference in refs {
        let proto_ref = match proto_facet_ref(&reference) {
            Ok(proto_ref) => proto_ref,
            Err(error) => {
                tracing::warn!(%error, "failed to encode claimed reconcile ref");
                continue;
            }
        };
        let error =
            match facets::FacetKind::parse(&reference.facet).and_then(|facet| report.get(&facet)) {
                Some(Err(failure)) => match reference.element.as_deref() {
                    Some(element) if failure.unattempted.contains(element) => {
                        released.push(proto_ref);
                        continue;
                    }
                    _ => Some(failure.message.clone()),
                },
                Some(Ok(result)) => match reference.element.as_deref() {
                    Some(element) if result.unattempted.contains(element) => {
                        released.push(proto_ref);
                        continue;
                    }
                    Some(element) => result.element_errors.get(element).cloned(),
                    None if !result.element_errors.is_empty() => Some(format!(
                        "failed to reconcile {} {} item(s)",
                        result.element_errors.len(),
                        reference.facet
                    )),
                    None => None,
                },
                None => Some("node-ctl did not run claimed reconcile ref".to_string()),
            };
        if let Some(error) = error {
            failed.push(FailedNodeReconcileRef {
                r#ref: Some(proto_ref),
                error,
            });
        } else {
            succeeded.push(proto_ref);
        }
    }
    (succeeded, failed, released)
}

fn inbound_reconciler_name(facet: facets::FacetKind) -> &'static str {
    match facet {
        facets::FacetKind::NetworkPolicy => NETWORK_POLICY_RECONCILER,
        facets::FacetKind::SandboxDesiredState => SANDBOX_DESIRED_STATE_RECONCILER,
        facets::FacetKind::TemplateBaseSnapshotPolicy => TEMPLATE_BASE_SNAPSHOT_POLICY_RECONCILER,
        facets::FacetKind::TemplateDesiredState => TEMPLATE_DESIRED_STATE_RECONCILER,
        facets::FacetKind::RuntimeProvisioning => RUNTIME_PROVISIONING_RECONCILER,
        facets::FacetKind::SandboxInventory
        | facets::FacetKind::TemplateInventory
        | facets::FacetKind::NodeStatus => NODE_STATE_OUTBOUND_RECONCILER,
    }
}

fn outbound_reconciler_name(facet: facets::FacetKind) -> &'static str {
    match facet {
        facets::FacetKind::NetworkPolicy => NETWORK_POLICY_OUTBOUND_RECONCILER,
        facets::FacetKind::SandboxInventory => SANDBOX_INVENTORY_OUTBOUND_RECONCILER,
        facets::FacetKind::TemplateInventory => TEMPLATE_INVENTORY_OUTBOUND_RECONCILER,
        facets::FacetKind::NodeStatus => NODE_STATUS_OUTBOUND_RECONCILER,
        facets::FacetKind::SandboxDesiredState
        | facets::FacetKind::TemplateBaseSnapshotPolicy
        | facets::FacetKind::TemplateDesiredState
        | facets::FacetKind::RuntimeProvisioning => NODE_STATE_OUTBOUND_RECONCILER,
    }
}

fn build_controller_facets(
    reconciliations: &[ReconciliationStatus],
    sync_overrides: &[FacetSyncOverride],
    facet_filter: Option<&str>,
) -> Vec<FacetControllerState> {
    let status_by_name = reconciliations
        .iter()
        .map(|status| (status.name.as_str(), status))
        .collect::<BTreeMap<_, _>>();

    facets::FACETS
        .iter()
        .copied()
        .filter(|facet| facet_filter.is_none_or(|filter| filter == facet.name()))
        .map(|facet| {
            let inbound = facet
                .supports_inbound()
                .then(|| {
                    status_by_name
                        .get(inbound_reconciler_name(facet))
                        .copied()
                        .cloned()
                })
                .flatten();
            let outbound = facet
                .supports_outbound()
                .then(|| {
                    status_by_name
                        .get(outbound_reconciler_name(facet))
                        .copied()
                        .cloned()
                })
                .flatten();
            FacetControllerState {
                facet: facet.name().to_string(),
                supports_inbound: facet.supports_inbound(),
                supports_outbound: facet.supports_outbound(),
                inbound,
                outbound,
                inbound_pause: find_pause(
                    sync_overrides,
                    facet.name(),
                    dirty_state::SyncDirection::Inbound,
                ),
                outbound_pause: find_pause(
                    sync_overrides,
                    facet.name(),
                    dirty_state::SyncDirection::Outbound,
                ),
            }
        })
        .collect()
}

fn find_pause(
    sync_overrides: &[FacetSyncOverride],
    facet: &str,
    direction: dirty_state::SyncDirection,
) -> Option<FacetSyncOverride> {
    let direction = FacetDirection::from(direction) as i32;
    sync_overrides
        .iter()
        .find(|pause| pause.facet == facet && pause.direction == direction)
        .cloned()
}

fn cluster_sync_configured() -> bool {
    CLUSTER_NODE_API_ENDPOINT
        .get()
        .and_then(|endpoint| endpoint.as_deref())
        .is_some()
}

fn i64_to_u64(value: i64) -> u64 {
    u64::try_from(value).unwrap_or(0)
}

type TracedClusterApiClient = ClusterApiClient<
    pplx_space_common_grpc::GrpcClientTrace<
        tonic::service::interceptor::InterceptedService<
            tonic::transport::Channel,
            pplx_space_bearer_token::SpaceBearerInterceptor,
        >,
    >,
>;

/// A cached cluster-api client plus the instant after which `get` stops
/// handing it out. Expiry only affects *new* requests: RPCs already running on
/// a clone of the expired client keep their channel alive until they finish.
struct ExpiringClient<T> {
    client: T,
    expires_at: Instant,
}

impl<T: Clone> ExpiringClient<T> {
    fn new(client: T, now: Instant, max_age: Duration) -> Self {
        Self {
            client,
            expires_at: now + max_age,
        }
    }

    fn get(&self, now: Instant) -> Option<T> {
        (now < self.expires_at).then(|| self.client.clone())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ClientCacheOutcome {
    Hit,
    Rotated,
}

impl ClientCacheOutcome {
    fn as_str(self) -> &'static str {
        match self {
            Self::Hit => "hit",
            Self::Rotated => "rotated",
        }
    }
}

impl std::fmt::Display for ClientCacheOutcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

struct ExpiringClientCache<T> {
    cached: tokio::sync::Mutex<Option<ExpiringClient<T>>>,
}

impl<T: Clone> ExpiringClientCache<T> {
    const fn new() -> Self {
        Self {
            cached: tokio::sync::Mutex::const_new(None),
        }
    }

    /// Single-flight get-or-rotate: the lock is held across the expiry check,
    /// `build`, and the store, so concurrent callers that observe an expired
    /// client build exactly one replacement instead of one channel each.
    /// TLS trust is read asynchronously once per replacement. Holding an async
    /// lock keeps concurrent rotations single-flight without blocking an executor.
    async fn get_or_rotate<E, F: std::future::Future<Output = Result<T, E>>>(
        &self,
        now: Instant,
        max_age: impl FnOnce() -> Duration,
        build: impl FnOnce() -> F,
    ) -> Result<(T, ClientCacheOutcome), E> {
        let mut cached = self.cached.lock().await;
        if let Some(client) = cached.as_ref().and_then(|cached| cached.get(now)) {
            return Ok((client, ClientCacheOutcome::Hit));
        }
        let client = build().await?;
        *cached = Some(ExpiringClient::new(client.clone(), now, max_age()));
        Ok((client, ClientCacheOutcome::Rotated))
    }
}

/// Uniformly jittered client max-age in `[max_age, max_age + jitter]`.
fn jittered_max_age(max_age: Duration, jitter: Duration) -> Duration {
    max_age + jitter.mul_f64(rand::random::<f64>())
}

#[derive(Debug, thiserror::Error)]
enum ClusterApiConnectError {
    #[error("{SPACE_INTERNAL_API_ENDPOINT_ENV} or /space/config/nodectl.toml is not configured")]
    MissingEndpoint,
    #[error("invalid cluster API endpoint: {0}")]
    InvalidEndpoint(#[source] tonic::transport::Error),
    #[error("cluster API transport configuration: {0}")]
    Transport(#[source] pplx_space_common_grpc::internal_transport::TransportError),
}

async fn connect_cluster_api() -> Result<TracedClusterApiClient, ClusterApiConnectError> {
    let endpoint = CLUSTER_NODE_API_ENDPOINT
        .get()
        .and_then(|endpoint| endpoint.as_deref())
        .ok_or(ClusterApiConnectError::MissingEndpoint)?;
    static CLIENT_CACHE: ExpiringClientCache<TracedClusterApiClient> = ExpiringClientCache::new();
    let (client, outcome) = CLIENT_CACHE
        .get_or_rotate(
            Instant::now(),
            || jittered_max_age(CLUSTER_CLIENT_MAX_AGE, CLUSTER_CLIENT_MAX_AGE_JITTER),
            || build_cluster_api_client(endpoint),
        )
        .await?;
    pplx_space_grpc_metrics::client_channel_cache("cluster-api", outcome.as_str());
    if outcome == ClientCacheOutcome::Rotated {
        tracing::debug!("rotated cluster API client channel");
    }
    Ok(client)
}

async fn build_cluster_api_client(
    endpoint: &str,
) -> Result<TracedClusterApiClient, ClusterApiConnectError> {
    let client = {
        let endpoint = tonic::transport::Endpoint::from_shared(endpoint.to_string())
            .map_err(ClusterApiConnectError::InvalidEndpoint)?
            .tcp_nodelay(true)
            .connect_timeout(CLUSTER_CONNECT_TIMEOUT)
            .timeout(CLUSTER_RPC_TIMEOUT);
        let channel = pplx_space_common_grpc::internal_transport::client_connect_endpoint(
            pplx_space_common_grpc::internal_transport::Service::ClusterApi,
            endpoint,
        )
        .await
        .map_err(ClusterApiConnectError::Transport)?
        .connect_lazy();
        // The cluster-api bearer is attached by the channel interceptor, so a
        // local token read/mount failure fails the RPC with `Status::unavailable`
        // instead of a header-less request the server would reject as a 401.
        let channel = tonic::service::interceptor::InterceptedService::new(
            channel,
            pplx_space_bearer_token::SpaceBearerInterceptor::new(
                pplx_space_bearer_token::SpaceBearerToken::ClusterApi,
            ),
        );
        ClusterApiClient::new(pplx_space_common_grpc::trace_grpc_client_transport(channel))
    };
    Ok(client)
}

#[cfg(test)]
mod tests;
