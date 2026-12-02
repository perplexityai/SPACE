//! Connected clients for a node's node-api (worker, runtime, builder) and the
//! RPC budgets they share.

use std::time::Duration;

use pplx_space_bearer_token::{SpaceBearerInterceptor, SpaceBearerToken};
use pplx_space_common_grpc::internal_transport::TransportError;
use pplx_space_common_grpc::{
    GrpcClientTrace, trace_grpc_client_transport as wrap_grpc_client_channel,
};
use tonic::service::interceptor::InterceptedService;
use tonic::transport::{Channel, Endpoint};

use crate::proto::{
    builder_api_client::BuilderApiClient, worker_api_client::WorkerApiClient,
    worker_api_internal_client::WorkerApiInternalClient,
};
use crate::{NodeApiClient, NodeApiEndpointConfig};

/// A node-api endpoint address that does not parse as a URI.
#[derive(Debug, thiserror::Error)]
#[error("invalid node-api endpoint '{addr}': {source}")]
pub struct InvalidNodeApiEndpoint {
    addr: String,
    source: tonic::transport::Error,
}

/// Why a connected node-api client could not be dialed or checked.
#[derive(Debug, thiserror::Error)]
pub enum NodeApiCallError {
    /// The node-api is unreachable or refused the check.
    #[error("{0}")]
    Unavailable(String),
    /// The node-api internal transport could not be set up.
    #[error(transparent)]
    Transport(TransportError),
}

pub(super) type RuntimeTransport =
    GrpcClientTrace<InterceptedService<Channel, SpaceBearerInterceptor>>;

/// Runtime RPCs and capability checks share the resolved worker connection.
#[derive(Clone, Debug)]
pub struct RuntimeClient {
    pub(super) worker: WorkerApiClient<RuntimeTransport>,
    pub(super) channel: Channel,
    /// The URI `channel` was dialed at.
    endpoint: std::sync::Arc<str>,
    /// Set when `channel` is a cached channel that other callers share.
    pub(super) kept: Option<pplx_space_common_grpc::ConnectionWatch>,
    /// Set for a Native data-plane request's client; see [`KeptCallReport`].
    #[cfg(feature = "kept-connections")]
    pub report: Option<std::sync::Arc<KeptCallReport>>,
}

/// How long a Native data-plane request may hold its worker client before
/// [`KeptCallReport`] describes the connection it used.
#[cfg(feature = "kept-connections")]
pub const SLOW_KEPT_CALL: Duration = Duration::from_millis(2500);

/// Describes, once the last clone of a Native request's worker client is
/// dropped after at least [`SLOW_KEPT_CALL`], the connection the request
/// used, so a slow call can be attributed. A call that waited on a dialed
/// connection which then had to be redialed opened a new connection; one on
/// a connection whose peer went silent ends with it closed (its keepalive
/// timed out); one that waited on a live connection, behind loss or flow
/// control, ends with neither.
#[cfg(feature = "kept-connections")]
#[derive(Debug)]
pub struct KeptCallReport {
    pub handed_out: std::time::Instant,
    pub kept: bool,
    pub connection_age: Duration,
    pub idle: Duration,
    pub connections_at_handout: usize,
    pub watch: pplx_space_common_grpc::ConnectionWatch,
}

#[cfg(feature = "kept-connections")]
impl KeptCallReport {
    /// What [`Drop`] reports, if anything: the fields of its event.
    pub fn slow_call(&self) -> Option<SlowKeptCall> {
        let held = self.handed_out.elapsed();
        (held >= SLOW_KEPT_CALL).then(|| SlowKeptCall {
            held,
            kept: self.kept,
            connection_age: self.connection_age,
            idle: self.idle,
            redials: self
                .watch
                .connections_opened()
                .saturating_sub(self.connections_at_handout),
            connection_closed: self.watch.is_closed(),
        })
    }
}

#[cfg(feature = "kept-connections")]
#[derive(Debug, PartialEq, Eq)]
pub struct SlowKeptCall {
    pub(super) held: Duration,
    pub kept: bool,
    pub connection_age: Duration,
    pub idle: Duration,
    pub redials: usize,
    pub connection_closed: bool,
}

#[cfg(feature = "kept-connections")]
impl Drop for KeptCallReport {
    fn drop(&mut self) {
        if let Some(slow) = self.slow_call() {
            tracing::warn!(
                held_ms = slow.held.as_millis() as u64,
                kept = slow.kept,
                connection_age_ms = slow.connection_age.as_millis() as u64,
                idle_before_ms = slow.idle.as_millis() as u64,
                redials = slow.redials,
                connection_closed = slow.connection_closed,
                "native worker call held its pod connection a long time"
            );
        }
    }
}

impl RuntimeClient {
    /// A client on `channel`, which was dialed at `endpoint`.
    pub fn new(channel: Channel, endpoint: impl Into<std::sync::Arc<str>>) -> Self {
        let transport = node_api_channel(channel.clone(), SpaceBearerToken::NodeApi);
        Self {
            worker: WorkerApiClient::new(transport),
            channel,
            endpoint: endpoint.into(),
            kept: None,
            #[cfg(feature = "kept-connections")]
            report: None,
        }
    }

    /// A client on a channel a cache keeps while `watch` is open.
    #[cfg(feature = "kept-connections")]
    pub fn kept(
        channel: Channel,
        endpoint: std::sync::Arc<str>,
        watch: pplx_space_common_grpc::ConnectionWatch,
    ) -> Self {
        Self {
            kept: Some(watch),
            ..Self::new(channel, endpoint)
        }
    }

    /// This kept client, reporting its use as [`KeptCallReport`] describes.
    #[cfg(feature = "kept-connections")]
    pub fn with_report(mut self, kept: bool, connection_age: Duration, idle: Duration) -> Self {
        if let Some(watch) = &self.kept {
            self.report = Some(std::sync::Arc::new(KeptCallReport {
                handed_out: std::time::Instant::now(),
                kept,
                connection_age,
                idle,
                connections_at_handout: watch.connections_opened(),
                watch: watch.clone(),
            }));
        }
        self
    }

    /// Stop handing this client's cached channel to later callers, so the
    /// next one dials afresh. Call it when the peer showed that new calls
    /// should reach a new connection, such as a draining node-api; this
    /// client and its clones keep working. A no-op for an uncached channel.
    /// The URI this client's worker was dialed at.
    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    pub fn retire_kept_connection(&self) {
        if let Some(watch) = &self.kept {
            watch.close();
        }
    }

    pub async fn require_activation_policy_support(
        &mut self,
        timeout: Duration,
    ) -> Result<(), NodeApiCallError> {
        require_activation_policy_support(
            node_api_channel(self.channel.clone(), SpaceBearerToken::NodeApi),
            timeout,
        )
        .await
    }

    pub fn internal_client(&self) -> RuntimeInternalClient {
        WorkerApiInternalClient::new(node_api_channel(
            self.channel.clone(),
            SpaceBearerToken::NodeApiInternal,
        ))
    }
}

impl std::ops::Deref for RuntimeClient {
    type Target = WorkerApiClient<RuntimeTransport>;

    fn deref(&self) -> &Self::Target {
        &self.worker
    }
}

impl std::ops::DerefMut for RuntimeClient {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.worker
    }
}

pub type RuntimeInternalClient =
    WorkerApiInternalClient<GrpcClientTrace<InterceptedService<Channel, SpaceBearerInterceptor>>>;

pub type BuilderClient =
    BuilderApiClient<GrpcClientTrace<InterceptedService<Channel, SpaceBearerInterceptor>>>;

/// Per-request node-RPC channel timeout (the tonic `Endpoint::timeout` on
/// worker/guest channels). This — NOT the ALB — is the binding internal cut
/// behind the create/restore latency cliff: a slow-but-not-stuck node RPC that
/// rides up to it is severed by tonic as `Code::Cancelled`, which surfaces as
/// an opaque HTTP 408 with no sandbox id and no retry semantics. Every API-side
/// blocking wait must finish, *and* a structured retryable response must flush,
/// below it. (The ECW ALB idle timeout is far higher — see
/// [`ALB_IDLE_TIMEOUT_SECS`] — so the ALB is not the binding constraint.)
///
/// The 150s timeout leaves a 135s blocking budget after reserving 15s for
/// completing the response.
///
/// The value comes from `rpc-contracts`'s `restore_ownership` module, which
/// compile-asserts that the restore execution-ownership window outlives it.
/// The Direct and Kubernetes restore lease claims pass this timeout as their
/// lease TTL, and other crates derive their own timeouts and windows from the
/// module, so a future timeout bump reaches every use of it and fails the
/// build if it would reach the ownership window.
pub const NODE_RPC_TIMEOUT: Duration =
    pplx_space_rpc_contracts::restore_ownership::NODE_RPC_TIMEOUT;

pub const NODE_RPC_TIMEOUT_SECS: u64 = NODE_RPC_TIMEOUT.as_secs();

pub(super) const NODE_API_HTTP2_KEEP_ALIVE_INTERVAL: Duration = Duration::from_secs(10);

pub(super) const NODE_API_HTTP2_KEEP_ALIVE_TIMEOUT: Duration = Duration::from_secs(5);

/// Headroom below [`NODE_RPC_TIMEOUT`] for the API poll loop / wait wrapper to
/// detect exhaustion and return a structured, retryable response (carrying the
/// sandbox id + `Retry-After`) before tonic severs the channel with a bare
/// `Cancelled` 408.
pub const BLOCKING_WAIT_MARGIN_SECS: u64 = 15;

/// API-side blocking-wait budget for create/restore/wake/access, held below
/// [`NODE_RPC_TIMEOUT`] so a slow wait surfaces as a structured retryable
/// `SubstrateError::Timeout` before the per-request channel timeout fires. The
/// single budget every blocking lifecycle wait is sized against.
///
/// `pub` (not `pub(crate)`) so out-of-crate callers that pass a
/// `ready_timeout` — e.g. the cluster-controller's node-drain restore —
/// can report the effective (clamped) per-attempt wait instead of
/// hand-copying this value into comments and logs.
pub const NODE_RPC_BLOCKING_BUDGET: Duration =
    Duration::from_secs(NODE_RPC_TIMEOUT_SECS - BLOCKING_WAIT_MARGIN_SECS);

/// The ECW ALB idle timeout (`idle_timeout.timeout_seconds`), set via the AWS
/// LB controller annotation on the deployment's Ingress. It is the OUTER
/// ceiling, far above the node-RPC
/// timeout — documented here so the hierarchy is explicit and version-checked;
/// keep it in sync with the Helm values. The static assert pins
/// `NODE_RPC_TIMEOUT < ALB idle`, so the binding cut can never silently exceed
/// the gateway.
pub const ALB_IDLE_TIMEOUT_SECS: u64 = 1800;

const _: () = assert!(
    NODE_RPC_TIMEOUT_SECS < ALB_IDLE_TIMEOUT_SECS,
    "node-RPC channel timeout must stay below the ALB idle timeout",
);

pub fn node_api_endpoint(
    addr: &str,
    connect_timeout: Duration,
    request_timeout: Duration,
) -> Result<Endpoint, InvalidNodeApiEndpoint> {
    let uri = pplx_space_common_grpc::internal_transport::qualify_endpoint(addr);
    Endpoint::from_shared(uri)
        .map(|endpoint| configure_node_api_endpoint(endpoint, connect_timeout, request_timeout))
        .map_err(|source| InvalidNodeApiEndpoint {
            addr: addr.to_owned(),
            source,
        })
}

pub(super) fn configure_node_api_endpoint(
    endpoint: Endpoint,
    connect_timeout: Duration,
    request_timeout: Duration,
) -> Endpoint {
    crate::configure_node_api_endpoint(
        endpoint,
        NodeApiEndpointConfig::default()
            .with_connect_timeout(connect_timeout)
            .with_request_timeout(request_timeout)
            .with_http2_keep_alive(
                NODE_API_HTTP2_KEEP_ALIVE_INTERVAL,
                NODE_API_HTTP2_KEEP_ALIVE_TIMEOUT,
            ),
    )
}

pub fn retrying_worker_node_api(
    endpoint_addr: &str,
    request_timeout: Duration,
) -> Result<NodeApiClient, InvalidNodeApiEndpoint> {
    let endpoint = node_api_endpoint(endpoint_addr, Duration::from_secs(3), request_timeout)?;
    Ok(NodeApiClient::with_service_name(
        "worker-node-api",
        endpoint,
    ))
}

/// Wrap a connected node-api `Channel` with the bearer-token interceptor (so a
/// local token read/mount failure fails the call with `Status::unavailable`, not a
/// header-less request the node rejects as a 401) and the client trace layer.
/// Every node-api client is built through this so auth is attached in one place.
pub fn node_api_channel(
    channel: Channel,
    kind: SpaceBearerToken,
) -> GrpcClientTrace<InterceptedService<Channel, SpaceBearerInterceptor>> {
    wrap_grpc_client_channel(InterceptedService::new(
        channel,
        SpaceBearerInterceptor::new(kind),
    ))
}

/// Apply the node-api internal transport to `endpoint` for the TCP connect
/// helpers, carrying the TLS handshake bound the transport applies.
pub async fn node_api_connect_endpoint(
    endpoint: Endpoint,
) -> Result<pplx_space_common_grpc::internal_transport::ConnectEndpoint, NodeApiCallError> {
    pplx_space_common_grpc::internal_transport::client_connect_endpoint(
        pplx_space_common_grpc::internal_transport::Service::NodeApi,
        endpoint,
    )
    .await
    .map_err(NodeApiCallError::Transport)
}

pub async fn require_activation_policy_support(
    transport: RuntimeTransport,
    timeout: Duration,
) -> Result<(), NodeApiCallError> {
    let mut health = tonic_health::pb::health_client::HealthClient::new(transport);
    let mut request = tonic::Request::new(tonic_health::pb::HealthCheckRequest {
        service: pplx_space_sbx_mgr_client::ACTIVATION_POLICY_HEALTH_SERVICE.to_owned(),
    });
    request.set_timeout(timeout);
    match tokio::time::timeout(timeout, health.check(request)).await {
        Ok(Ok(response))
            if response.get_ref().status
                == tonic_health::pb::health_check_response::ServingStatus::Serving as i32 =>
        {
            Ok(())
        }
        Ok(Ok(_)) => Err(NodeApiCallError::Unavailable(
            "worker does not support activation policy".to_owned(),
        )),
        Ok(Err(error)) => Err(NodeApiCallError::Unavailable(format!(
            "worker activation policy capability check failed: {error}"
        ))),
        Err(_) => Err(NodeApiCallError::Unavailable(
            "worker activation policy capability check timed out".to_owned(),
        )),
    }
}

pub async fn connect_worker(endpoint: Endpoint) -> Result<RuntimeClient, NodeApiCallError> {
    let uri = endpoint.uri().to_string();
    let channel = node_api_connect_endpoint(endpoint)
        .await?
        .connect_with_retry(
            "worker-node-api",
            "worker-node-api",
            pplx_space_common_grpc::DEFAULT_TCP_GRPC_CONNECT_RETRY_POLICY,
        )
        .await
        .map_err(|err| NodeApiCallError::Unavailable(format!("node-api not reachable: {err}")))?;
    Ok(RuntimeClient::new(channel, uri))
}

/// [`connect_worker`] for a channel a cache keeps: the same dial, plus the
/// watch that closes once the connection it was dialed with ends.
#[cfg(feature = "kept-connections")]
pub async fn connect_worker_watched(
    endpoint: Endpoint,
) -> Result<(Channel, pplx_space_common_grpc::ConnectionWatch), NodeApiCallError> {
    connect_worker_watched_with(
        endpoint,
        pplx_space_common_grpc::DEFAULT_TCP_GRPC_CONNECT_RETRY_POLICY,
    )
    .await
}

/// [`connect_worker_watched`] with its first dial retried under
/// `retry_policy`.
#[cfg(feature = "kept-connections")]
pub async fn connect_worker_watched_with(
    endpoint: Endpoint,
    retry_policy: pplx_space_common_grpc::GrpcRetryPolicy,
) -> Result<(Channel, pplx_space_common_grpc::ConnectionWatch), NodeApiCallError> {
    // A kept connection carries every call to its pod, including concurrent
    // streams that used to get a connection each.
    let endpoint = crate::configure_kept_node_api_endpoint(endpoint);
    node_api_connect_endpoint(endpoint)
        .await?
        .connect_with_retry_watched("worker-node-api", "worker-node-api", retry_policy)
        .await
        .map_err(|err| NodeApiCallError::Unavailable(format!("node-api not reachable: {err}")))
}

pub async fn connect_worker_internal(
    endpoint: Endpoint,
) -> Result<RuntimeInternalClient, NodeApiCallError> {
    let channel = node_api_connect_endpoint(endpoint)
        .await?
        .connect_with_retry(
            "worker-node-api-internal",
            "worker-node-api-internal",
            pplx_space_common_grpc::DEFAULT_TCP_GRPC_CONNECT_RETRY_POLICY,
        )
        .await
        .map_err(|err| NodeApiCallError::Unavailable(format!("node-api not reachable: {err}")))?;
    Ok(WorkerApiInternalClient::new(wrap_grpc_client_channel(
        InterceptedService::new(
            channel,
            SpaceBearerInterceptor::new(SpaceBearerToken::NodeApiInternal),
        ),
    )))
}

/// The internal bearer token a [`BuilderClient`] sends on every call.
pub const BUILDER_BEARER_TOKEN: SpaceBearerToken = SpaceBearerToken::NodeApi;

/// A client for the builder at `endpoint`, dialed under `retry_policy`,
/// which production callers set to
/// [`pplx_space_common_grpc::DEFAULT_TCP_GRPC_CONNECT_RETRY_POLICY`].
pub async fn connect_builder(
    endpoint: Endpoint,
    retry_policy: pplx_space_common_grpc::GrpcRetryPolicy,
) -> Result<BuilderClient, NodeApiCallError> {
    let channel = node_api_connect_endpoint(endpoint)
        .await?
        .connect_with_retry("builder-node-api", "builder-node-api", retry_policy)
        .await
        .map_err(|err| NodeApiCallError::Unavailable(format!("node-api not reachable: {err}")))?;
    Ok(BuilderApiClient::new(wrap_grpc_client_channel(
        InterceptedService::new(channel, SpaceBearerInterceptor::new(BUILDER_BEARER_TOKEN)),
    )))
}

#[cfg(test)]
mod tests;
