use crate::clients::{BackendClients, SbxConnection};
use crate::node_ctl;
use crate::proto::worker_api_internal_server::WorkerApiInternal;
use crate::proto::worker_api_server::WorkerApi;
use crate::proto::{TriggerStateReconciliationRequest, TriggerStateReconciliationResponse};
use crate::restart_handoff::{PEER_RESTART_RETRY_POLICY, RpcReplaySafety};
use crate::uds_per_sandbox_limiter::{SandboxBudget, UdsPerSandboxLimiter, UdsPerSandboxPermit};
use std::future::Future;
use std::pin::Pin;
use std::sync::OnceLock;
use std::time::Duration;

use futures_util::{Stream, StreamExt};
use pplx_space_api_route::{
    SpaceApiBridgeCallerPolicy, WaitReadyCallPurpose, set_space_api_bridge_caller_policy,
    space_api_route_capability_presence, take_wait_ready_call_purpose, wait_ready_call_purpose,
};
use pplx_space_common_grpc::{GrpcRetryContext, fwd_retry};
use pplx_space_node_mgr_client::{CacheDiskSchedulingEffect, NodeResourceStatusReader};
use pplx_space_rpc_auth::{
    NetworkPolicyMutationAuthority, NodeApiAuthenticatedCaller, WaitReadyLifecycleAuthority,
};
use pplx_space_sandbox_grpc::record_sandbox_id;
use pplx_space_sandbox_model::SandboxId;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status};

pub struct WorkerApiService {
    clients: BackendClients,
    uds_per_sandbox_limiter: UdsPerSandboxLimiter,
    service_port_ingress_limiter: UdsPerSandboxLimiter,
    resource_status_reader: NodeResourceStatusReader,
    shutdown_token: CancellationToken,
    open_stream_drain_token: CancellationToken,
}

/// Reject policy-bearing requests from callers node-api did not classify as the
/// trusted control plane: `SetSandboxNetworkPolicy` and
/// `SetSandboxAutoLifecyclePolicy`, a `CreateSandbox` or `AdoptPoolSandbox` with a
/// policy override or a nonzero generation, an activation auto-lifecycle policy on
/// `StartSandbox`, `ResumeSandbox` or the internal Wake, and the internal Wake's
/// runtime upgrade. Policy requests carry an attacker-controllable `authority` and
/// `generation`; a data-plane service-account token that reached the backend with
/// one could pin a node-local or stale-generation policy that cluster
/// reconciliation can never override. Absent an authenticated caller (auth layer
/// disabled, e.g. local dev/tests) the request forwards as before.
fn require_policy_mutation_authority<T>(request: &Request<T>) -> Result<(), Status> {
    check_policy_mutation_authority(
        request
            .extensions()
            .get::<NodeApiAuthenticatedCaller>()
            .map(NodeApiAuthenticatedCaller::network_policy_authority),
    )
}

/// Refuse a request carrying egress forward rules in any of `policies` unless
/// the Sandbox Manager `clients` reach accepts them.
async fn require_forward_rules_accepted(
    clients: &BackendClients,
    policies: [Option<&pplx_space_net_common::proto::NetworkPolicyV1>; 2],
) -> Result<(), Status> {
    let has_rules = policies
        .into_iter()
        .flatten()
        .any(|policy| !policy.egress_forward_rules.is_empty());
    crate::run::require_forward_rules_capability(clients.sbx_health_socket(), has_rules).await
}

fn check_policy_mutation_authority(
    authority: Option<NetworkPolicyMutationAuthority>,
) -> Result<(), Status> {
    match authority {
        Some(NetworkPolicyMutationAuthority::Denied) => Err(Status::permission_denied(
            "caller is not authorized to mutate network or auto-lifecycle policy",
        )),
        _ => Ok(()),
    }
}

/// How long node-api gives node-manager for a volume call. It is above every
/// wait that a volume call's proto comment names, so node-manager answers
/// first; the caller's own deadline still ends the call sooner.
const NODE_VOLUME_CALL_LIMIT: Duration = Duration::from_secs(5 * 60);

/// Passes a volume call to node-manager: the request as it is, sent once. A
/// caller of an attach marks its first send, so nothing here may send again.
macro_rules! fwd_node_volume {
    ($self:ident, $rpc:literal, $method:ident, $request:ident) => {{
        require_policy_mutation_authority(&$request).map_err(|_| {
            Status::permission_denied(concat!(
                "caller is not authorized to call ",
                $rpc,
                ": only the control plane makes it"
            ))
        })?;
        let mut request = Request::new($request.into_inner());
        request.set_timeout(NODE_VOLUME_CALL_LIMIT);
        $self.clients.node().$method(request).await
    }};
}

/// The node drain's authority: the control plane's, which a policy mutation
/// also needs, refused with a denial that names `rpc`.
fn require_node_drain_authority<T>(request: &Request<T>, rpc: &str) -> Result<(), Status> {
    require_policy_mutation_authority(request).map_err(|_| {
        Status::permission_denied(format!(
            "caller is not authorized to call {rpc}: only the control plane drains a node"
        ))
    })
}

// Durable-artifact copies refuse a caller node-api denied control-plane
// authority and, like the policy RPCs, forward when no authentication layer
// runs. Snapshots of the current sandbox do not require this grant.
fn check_snapshot_source_authority(
    request: &pplx_space_sbx_mgr_client::proto::CreateSnapshotRequest,
    authority: Option<NetworkPolicyMutationAuthority>,
) -> Result<(), Status> {
    use pplx_space_sbx_mgr_client::proto::create_snapshot_source::Source;
    if matches!(
        request
            .source
            .as_ref()
            .and_then(|source| source.source.as_ref()),
        Some(Source::DurableArtifact(_))
    ) && authority == Some(NetworkPolicyMutationAuthority::Denied)
    {
        return Err(Status::permission_denied(
            "durable artifact copy requires control-plane authority",
        ));
    }
    Ok(())
}

fn classify_wait_ready_caller<T>(request: &Request<T>) -> SpaceApiBridgeCallerPolicy {
    classify_wait_ready_policy(
        request
            .extensions()
            .get::<NodeApiAuthenticatedCaller>()
            .map(NodeApiAuthenticatedCaller::wait_ready_lifecycle_authority),
        wait_ready_call_purpose(request.metadata()),
    )
}

fn classify_wait_ready_policy(
    authority: Option<WaitReadyLifecycleAuthority>,
    purpose: WaitReadyCallPurpose,
) -> SpaceApiBridgeCallerPolicy {
    match (authority, purpose) {
        (Some(WaitReadyLifecycleAuthority::Granted), WaitReadyCallPurpose::LifecycleProbe) => {
            SpaceApiBridgeCallerPolicy::TrustedLifecycle
        }
        _ => SpaceApiBridgeCallerPolicy::RouteTokenRequired,
    }
}

fn prepare_wait_ready_forward<T>(request: &mut Request<T>) {
    let policy = classify_wait_ready_caller(request);
    let route_token = space_api_route_capability_presence(request.metadata());
    take_wait_ready_call_purpose(request.metadata_mut());
    crate::metrics::auth::node_api_wait_ready_policy(policy.as_str(), route_token.as_str());
    set_space_api_bridge_caller_policy(request.metadata_mut(), policy);
}

impl WorkerApiService {
    pub fn new(clients: BackendClients) -> Self {
        Self::with_resource_status_reader(clients, NodeResourceStatusReader::new())
    }

    pub fn with_resource_status_reader(
        clients: BackendClients,
        resource_status_reader: NodeResourceStatusReader,
    ) -> Self {
        Self::with_resource_status_reader_and_shutdown_token(
            clients,
            resource_status_reader,
            CancellationToken::new(),
        )
    }

    pub fn with_resource_status_reader_and_shutdown_token(
        clients: BackendClients,
        resource_status_reader: NodeResourceStatusReader,
        shutdown_token: CancellationToken,
    ) -> Self {
        Self {
            clients,
            uds_per_sandbox_limiter: shared_uds_per_sandbox_limiter(),
            service_port_ingress_limiter: shared_service_port_ingress_limiter(),
            resource_status_reader,
            shutdown_token,
            open_stream_drain_token: CancellationToken::new(),
        }
    }

    /// End the open-ended streams (file watches and process event streams)
    /// once `token` is cancelled, so they cannot hold node-api's drain open.
    pub fn with_open_stream_drain_token(mut self, token: CancellationToken) -> Self {
        self.open_stream_drain_token = token;
        self
    }

    /// The served `WorkerApi`. A reset `SpacedWrite` body is an interrupted
    /// upload, not an empty one: tonic would otherwise decode it as the end of
    /// the stream and let a partial file through.
    pub fn into_grpc_service(
        self,
    ) -> pplx_space_common_grpc::PreserveInputErrors<
        crate::proto::worker_api_server::WorkerApiServer<Self>,
    > {
        pplx_space_common_grpc::PreserveInputErrors::for_methods(
            crate::proto::worker_api_server::WorkerApiServer::new(self),
            &["SpacedWrite"],
        )
    }

    async fn ensure_disk_allocation_open(&self, method: &'static str) -> Result<(), Status> {
        let status = self
            .resource_status_reader
            .read(
                self.clients.node(),
                Request::new(pplx_space_node_mgr_client::proto::NodeResourceStatusRequest {}),
            )
            .await
            .map_err(|error| {
                Status::resource_exhausted(format!(
                    "{method} rejected by node disk admission: node resource status unavailable: {error}"
                ))
            })?;
        if let Some(error) = status.fallback_error() {
            tracing::warn!(
                method,
                %error,
                "node-manager resource status unavailable; reusing recent status for disk admission"
            );
        }
        let cache_disk =
            pplx_space_node_mgr_client::cache_disk_status(&status.response).map_err(|error| {
            Status::resource_exhausted(format!(
                "{method} rejected by node disk admission: node resource status unavailable: {error}"
            ))
        })?;

        match cache_disk.scheduling_effect() {
            CacheDiskSchedulingEffect::Open => Ok(()),
            CacheDiskSchedulingEffect::WarnOnly => {
                tracing::warn!(
                    method,
                    reason = %cache_disk.admission_reason,
                    detail = %cache_disk.admission_detail,
                    "node disk admission warning threshold crossed"
                );
                Ok(())
            }
            CacheDiskSchedulingEffect::Full | CacheDiskSchedulingEffect::Unavailable => {
                Err(Status::resource_exhausted(format!(
                    "{method} rejected by node disk admission: {}",
                    cache_disk.admission_reason
                )))
            }
        }
    }

    async fn acquire_sbx_permit(
        &self,
        method: &'static str,
        sandbox_id: &str,
    ) -> Result<UdsPerSandboxPermit, Status> {
        self.uds_per_sandbox_limiter
            .acquire(method, sandbox_id)
            .await
    }

    async fn acquire_service_port_ingress_permit(
        &self,
        sandbox_id: &str,
    ) -> Result<UdsPerSandboxPermit, Status> {
        self.service_port_ingress_limiter
            .acquire("ServicePortIngress", sandbox_id)
            .await
    }

    async fn limited_sbx_operation<T, F, Fut>(
        &self,
        method: &'static str,
        sandbox_id: &str,
        operation: F,
    ) -> Result<T, Status>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<T, Status>> + Send,
    {
        let _permit = self.acquire_sbx_permit(method, sandbox_id).await?;
        operation().await
    }

    async fn sbx_unary_with_handoff<Req, Resp, F, Fut>(
        &self,
        method: &'static str,
        safety: RpcReplaySafety,
        request: Request<Req>,
        call: F,
    ) -> Result<Response<Resp>, Status>
    where
        Req: Clone + Send + Sync + 'static,
        Resp: Send + 'static,
        F: Fn(pplx_space_sbx_mgr_client::SandboxManagerGrpcClient, Request<Req>) -> Fut + Send,
        Fut: Future<Output = Result<Response<Resp>, Status>> + Send,
    {
        crate::restart_handoff::call_with_restart_handoff(
            method,
            safety,
            SbxConnection::Control,
            request,
            &self.clients,
            call,
        )
        .await
    }

    async fn limited_sbx_unary<Req, Resp, F, Fut>(
        &self,
        budget: SandboxBudget,
        safety: RpcReplaySafety,
        method: &'static str,
        request: Request<Req>,
        call: F,
    ) -> Result<Response<Resp>, Status>
    where
        Req: SandboxScopedRequest + Clone + Send + Sync + 'static,
        Resp: Send + 'static,
        F: Fn(pplx_space_sbx_mgr_client::SandboxManagerGrpcClient, Request<Req>) -> Fut + Send,
        Fut: Future<Output = Result<Response<Resp>, Status>> + Send,
    {
        let sandbox_id = request.get_ref().sandbox_id().to_owned();
        record_sandbox_id(&tracing::Span::current(), &sandbox_id);
        let _permit = self
            .uds_per_sandbox_limiter
            .acquire_in(budget, method, &sandbox_id)
            .await?;
        crate::restart_handoff::call_with_restart_handoff(
            method,
            safety,
            SbxConnection::Control,
            request,
            &self.clients,
            call,
        )
        .await
    }

    async fn limited_sbx_server_stream<Req, Item, S, F, Fut>(
        &self,
        method: &'static str,
        request: Request<Req>,
        call: F,
    ) -> Result<Response<PinnedResponseStream<Item>>, Status>
    where
        Req: SandboxScopedRequest + Clone + Send + Sync + 'static,
        Item: Send + 'static,
        S: Stream<Item = Result<Item, Status>> + Send + 'static,
        F: Fn(pplx_space_sbx_mgr_client::SandboxManagerGrpcClient, Request<Req>) -> Fut + Send,
        Fut: Future<Output = Result<Response<S>, Status>> + Send,
    {
        let sandbox_id = request.get_ref().sandbox_id().to_owned();
        record_sandbox_id(&tracing::Span::current(), &sandbox_id);
        let permit = self.acquire_sbx_permit(method, &sandbox_id).await?;
        let response = crate::restart_handoff::call_with_restart_handoff(
            method,
            RpcReplaySafety::RequiresProof,
            SbxConnection::Streams,
            request,
            &self.clients,
            call,
        )
        .await?;
        Ok(response.map(|stream| guard_stream(stream, permit)))
    }

    /// [`Self::limited_sbx_server_stream`] for a stream with no natural end.
    /// Once the open-stream drain token is cancelled the stream ends with the
    /// drain status, which callers answer by reconnecting.
    async fn open_ended_sbx_server_stream<Req, Item, S, F, Fut>(
        &self,
        method: &'static str,
        request: Request<Req>,
        call: F,
    ) -> Result<Response<PinnedResponseStream<Item>>, Status>
    where
        Req: SandboxScopedRequest + Clone + Send + Sync + 'static,
        Item: Send + 'static,
        S: Stream<Item = Result<Item, Status>> + Send + 'static,
        F: Fn(pplx_space_sbx_mgr_client::SandboxManagerGrpcClient, Request<Req>) -> Fut + Send,
        Fut: Future<Output = Result<Response<S>, Status>> + Send,
    {
        let drain = self.open_stream_drain_token.clone();
        let response = self
            .limited_sbx_server_stream(method, request, call)
            .await?;
        Ok(response.map(|stream| end_stream_on_drain(stream, drain)))
    }

    /// A guest read stream, replayed across a handoff until it delivers its
    /// first item and never after.
    async fn limited_sbx_read_stream<Req, Item, S, F, Fut>(
        &self,
        method: &'static str,
        request: Request<Req>,
        call: F,
    ) -> Result<Response<PinnedResponseStream<Item>>, Status>
    where
        Req: SandboxScopedRequest + Clone + Send + Sync + 'static,
        Item: Send + 'static,
        S: Stream<Item = Result<Item, Status>> + Send + 'static,
        F: Fn(pplx_space_sbx_mgr_client::SandboxManagerGrpcClient, Request<Req>) -> Fut
            + Send
            + Sync,
        Fut: Future<Output = Result<Response<S>, Status>> + Send,
    {
        let sandbox_id = request.get_ref().sandbox_id().to_owned();
        record_sandbox_id(&tracing::Span::current(), &sandbox_id);
        let permit = self.acquire_sbx_permit(method, &sandbox_id).await?;
        let call = &call;
        let response = crate::restart_handoff::call_with_restart_handoff(
            method,
            RpcReplaySafety::ReadOnly,
            SbxConnection::Streams,
            request,
            &self.clients,
            |client, request| async move {
                let response = call(client, request).await?;
                crate::restart_handoff::hold_first_item(RpcReplaySafety::ReadOnly, response).await
            },
        )
        .await?;
        Ok(response.map(|stream| guard_stream(stream, permit)))
    }
}

type PinnedResponseStream<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send + 'static>>;
type ServicePortIngressFrame = pplx_space_net_gateway_client::proto::ServicePortIngressFrame;
type ServicePortIngressInbound = tonic::Streaming<ServicePortIngressFrame>;
type ServicePortIngressForwardState = (ServicePortIngressInbound, SandboxId, CancellationToken);
const SERVICE_PORT_INGRESS_FIRST_FRAME_TIMEOUT: Duration = Duration::from_secs(5);
/// Longer than the host allows the guest, so the host's own answer arrives.
const SSH_RELAY_OPEN_TIMEOUT: Duration = Duration::from_secs(10);

fn shared_uds_per_sandbox_limiter() -> UdsPerSandboxLimiter {
    static LIMITER: OnceLock<UdsPerSandboxLimiter> = OnceLock::new();
    LIMITER.get_or_init(UdsPerSandboxLimiter::control).clone()
}

fn shared_service_port_ingress_limiter() -> UdsPerSandboxLimiter {
    static LIMITER: OnceLock<UdsPerSandboxLimiter> = OnceLock::new();
    LIMITER
        .get_or_init(UdsPerSandboxLimiter::service_port_ingress)
        .clone()
}

fn guard_stream<T, S>(stream: S, permit: UdsPerSandboxPermit) -> PinnedResponseStream<T>
where
    T: Send + 'static,
    S: Stream<Item = Result<T, Status>> + Send + 'static,
{
    let held_permit = permit;
    pin_stream(stream.map(move |item| {
        let _ = &held_permit;
        item
    }))
}

fn end_stream_on_drain<T: Send + 'static>(
    stream: PinnedResponseStream<T>,
    drain: CancellationToken,
) -> PinnedResponseStream<T> {
    pin_stream(futures_util::stream::unfold(
        Some((stream, drain)),
        |state| async move {
            let (mut stream, drain) = state?;
            tokio::select! {
                // Checked first: a backend that always has another event
                // ready would otherwise keep the stream open.
                biased;
                () = drain.cancelled() => Some((
                    Err(Status::unavailable(
                        pplx_space_node_api_client::NODE_API_DRAINING_MESSAGE,
                    )),
                    None,
                )),
                item = stream.next() => item.map(|item| (item, Some((stream, drain)))),
            }
        },
    ))
}

fn pin_stream<T, S>(stream: S) -> PinnedResponseStream<T>
where
    T: Send + 'static,
    S: Stream<Item = Result<T, Status>> + Send + 'static,
{
    Box::pin(stream)
}

async fn read_service_port_ingress_first_frame<F>(
    message: F,
    frame_timeout: Duration,
) -> Result<ServicePortIngressFrame, Status>
where
    F: Future<Output = Result<Option<ServicePortIngressFrame>, Status>>,
{
    match timeout(frame_timeout, message).await {
        Ok(Ok(Some(frame))) => Ok(frame),
        Ok(Ok(None)) => Err(Status::invalid_argument(
            "service port ingress start frame is required",
        )),
        Ok(Err(status)) => Err(status),
        Err(_) => Err(Status::deadline_exceeded(
            "service port ingress start frame timed out",
        )),
    }
}

async fn ssh_route(
    id: SandboxId,
) -> Result<
    (
        pplx_space_api_route::ed25519::SshRoute,
        std::sync::Arc<std::fs::File>,
    ),
    Status,
> {
    use pplx_space_host_layout::{identities::users, paths};
    use std::os::unix::fs::MetadataExt;
    tokio::task::spawn_blocking(move || {
        let absent = || Status::failed_precondition("SSH route not installed");
        let file = std::fs::File::open(paths::ssh_route(&id.to_string())).map_err(|_| absent())?;
        let stat = file.metadata().map_err(|_| absent())?;
        if !stat.is_file()
            || stat.uid() != users::SPACE_SBXMGR.uid
            || stat.mode() & 0o022 != 0
            || stat.len() > 65536
        {
            return Err(absent());
        }
        let route: pplx_space_api_route::ed25519::SshRoute =
            serde_json::from_reader(&file).map_err(|_| absent())?;
        if route.identity.sandbox_id() != id || stat.nlink() != 1 {
            return Err(absent());
        }
        Ok((route, std::sync::Arc::new(file)))
    })
    .await
    .map_err(|_| Status::internal("SSH route lookup failed"))?
}

/// The manager replaces or unlinks the attestation on execution change.
/// A new file under the same name never authorizes an existing stream.
async fn ssh_route_retired(file: std::sync::Arc<std::fs::File>, stop: CancellationToken) {
    use std::os::unix::fs::MetadataExt;
    while file.metadata().is_ok_and(|stat| stat.nlink() == 1) {
        tokio::select! {
            () = stop.cancelled() => break,
            () = tokio::time::sleep(Duration::from_millis(250)) => {}
        }
    }
}

/// Connect to the attested host and wait for it to accept the relay. Only this
/// has a time limit; an open relay lasts as long as its access.
async fn open_ssh_relay(
    sandbox_id: &str,
    route: &pplx_space_api_route::ed25519::SshRoute,
    proof: &std::sync::Arc<std::fs::File>,
    first: pplx_space_sbx_mgr_client::proto::SshRelayChunk,
    inbound: tonic::Streaming<pplx_space_sbx_mgr_client::proto::SshRelayChunk>,
    stop: &CancellationToken,
) -> Result<tonic::Streaming<pplx_space_spaced_host_client::proto::SshRelayFrame>, Status> {
    let endpoint =
        pplx_space_spaced_host_client::SpacedHostClientConfig::default().with_socket_path(
            pplx_space_host_layout::paths::ssh_relay_socket(sandbox_id, &route.instance),
        );
    let client =
        pplx_space_spaced_host_client::SpacedHostClient::new_with_config_and_expected_peer(
            endpoint,
            // A node-api pod has its own PID namespace. The path names one host
            // instance in a directory only that sandbox's UID writes.
            pplx_space_spaced_client::ExpectedUdsPeer::new(route.pid, route.uid)
                .or_outside_pid_namespace(),
        )
        .await
        .map_err(|error| {
            tracing::warn!(%error, "could not reach the SSH endpoint");
            Status::unavailable("SSH endpoint unavailable")
        })?;
    let incoming = tokio_stream::iter(std::iter::once(first))
        .chain(tokio_stream::StreamExt::map_while(inbound, Result::ok))
        .take_until(ssh_route_retired(proof.clone(), stop.clone()))
        .map(|chunk| pplx_space_spaced_host_client::proto::SshRelayFrame { data: chunk.data });
    client.relay_ssh(sandbox_id, incoming).await
}

async fn next_service_port_ingress_frame(
    (mut inbound, sandbox_id, shutdown_token): ServicePortIngressForwardState,
) -> Option<(ServicePortIngressFrame, ServicePortIngressForwardState)> {
    tokio::select! {
        result = inbound.message() => {
            match result {
                Ok(Some(frame)) => Some((frame, (inbound, sandbox_id, shutdown_token))),
                Ok(None) => None,
                Err(status) => {
                    tracing::debug!(
                        %sandbox_id,
                        %status,
                        "node-api service port ingress inbound stream ended with error"
                    );
                    None
                }
            }
        }
        _ = shutdown_token.cancelled() => None,
    }
}

trait SandboxScopedRequest {
    fn sandbox_id(&self) -> &str;
}

macro_rules! sandbox_scoped_requests {
    ($($request:ty),+ $(,)?) => {
        $(
            impl SandboxScopedRequest for $request {
                fn sandbox_id(&self) -> &str {
                    &self.sandbox_id
                }
            }
        )+
    };
}

sandbox_scoped_requests!(
    pplx_space_sbx_mgr_client::proto::StartRequest,
    pplx_space_sbx_mgr_client::proto::PauseRequest,
    pplx_space_sbx_mgr_client::proto::ResumeRequest,
    pplx_space_sbx_mgr_client::proto::WakeRequest,
    pplx_space_sbx_mgr_client::proto::GetRuntimeUpgradeRequest,
    pplx_space_sbx_mgr_client::proto::AbandonRuntimeUpgradeRequest,
    pplx_space_sbx_mgr_client::proto::CreateSnapshotRequest,
    pplx_space_sbx_mgr_client::proto::SuspendRequest,
    pplx_space_sbx_mgr_client::proto::PrepareTeardownSuspendRequest,
    pplx_space_sbx_mgr_client::proto::EnqueueArtifactBackupRequest,
    pplx_space_sbx_mgr_client::proto::StatsRequest,
    pplx_space_sbx_mgr_client::proto::UpdateRequest,
    pplx_space_sbx_mgr_client::proto::SetAutoLifecyclePolicyRequest,
    pplx_space_sbx_mgr_client::proto::TouchAutoLifecycleRequest,
    pplx_space_sbx_mgr_client::proto::SetNetworkPolicyRequest,
    pplx_space_sbx_mgr_client::proto::SpacedGetStatusRequest,
    pplx_space_sbx_mgr_client::proto::SpacedWaitReadyRequest,
    pplx_space_sbx_mgr_client::proto::SpacedStatRequest,
    pplx_space_sbx_mgr_client::proto::SpacedListRequest,
    pplx_space_sbx_mgr_client::proto::SpacedReadRequest,
    pplx_space_sbx_mgr_client::proto::SpacedWriteRequest,
    pplx_space_sbx_mgr_client::proto::SpacedWriteBatchRequest,
    pplx_space_sbx_mgr_client::proto::SpacedMkdirRequest,
    pplx_space_sbx_mgr_client::proto::SpacedRemoveRequest,
    pplx_space_sbx_mgr_client::proto::SpacedRenameRequest,
    pplx_space_sbx_mgr_client::proto::SpacedNormalizeWatchRootRequest,
    pplx_space_sbx_mgr_client::proto::SpacedWatchRequest,
    pplx_space_sbx_mgr_client::proto::SpacedCreateWatcherRequest,
    pplx_space_sbx_mgr_client::proto::SpacedGetWatcherEventsRequest,
    pplx_space_sbx_mgr_client::proto::SpacedRemoveWatcherRequest,
    pplx_space_sbx_mgr_client::proto::SpacedEnableFileChangesRequest,
    pplx_space_sbx_mgr_client::proto::SpacedDisableFileChangesRequest,
    pplx_space_sbx_mgr_client::proto::SpacedGetModifiedFilesRequest,
    pplx_space_sbx_mgr_client::proto::SpacedStartProcessRequest,
    pplx_space_sbx_mgr_client::proto::SpacedConnectProcessRequest,
    pplx_space_sbx_mgr_client::proto::SpacedListProcessesRequest,
    pplx_space_sbx_mgr_client::proto::SpacedSendSignalRequest,
    pplx_space_sbx_mgr_client::proto::SpacedSendInputRequest,
    pplx_space_sbx_mgr_client::proto::SpacedCloseStdinRequest,
    pplx_space_sbx_mgr_client::proto::SpacedResizePtyRequest,
    pplx_space_sbx_mgr_client::proto::SpacedKillProcessRequest,
    pplx_space_sbx_mgr_client::proto::SpacedOpenLoopbackBridgeRequest,
    pplx_space_sbx_mgr_client::proto::SpacedCloseLoopbackBridgeRequest,
    pplx_space_sbx_mgr_client::proto::RollbackRequest,
);

/// Forward a request to a backend client RPC, converting the error to `Status`.
macro_rules! fwd {
    ($client:expr, $rpc:ident, $req:expr) => {
        $client.$rpc($req).await.map_err(Into::into)
    };
}

macro_rules! fwd_sbx {
    ($service:expr, $method:literal, $rpc:ident, $req:expr) => {
        $service
            .limited_sbx_unary(
                SandboxBudget::Shared,
                RpcReplaySafety::RequiresProof,
                $method,
                $req,
                |mut client, request| async move { client.$rpc(request).await },
            )
            .await
    };
}

// For guest reads that sandbox-manager keeps serving while it drains: they
// wake the sandbox if needed and read guest state, so a replay answers the
// same question again. Sandbox-manager interrupts reads still in flight when
// it hands the socket over, so these replay that interruption once on the
// successor instead of failing the caller. They may wake the sandbox and
// refresh its activity clock, as a client's retry would. Never use this for a
// call that changes or consumes state its caller can observe.
macro_rules! fwd_sbx_guest_read {
    ($service:expr, $budget:expr, $method:literal, $rpc:ident, $req:expr) => {
        $service
            .limited_sbx_unary(
                $budget,
                RpcReplaySafety::ReadOnly,
                $method,
                $req,
                |mut client, request| async move { client.$rpc(request).await },
            )
            .await
    };
}

// Only for SpacedKillProcess and SpacedSendSignal: they stop a sandbox's
// processes, so they take reserved permits that streams and other calls
// cannot use up.
macro_rules! fwd_sbx_reserved {
    ($service:expr, $method:literal, $rpc:ident, $req:expr) => {
        $service
            .limited_sbx_unary(
                SandboxBudget::Reserved,
                RpcReplaySafety::RequiresProof,
                $method,
                $req,
                |mut client, request| async move { client.$rpc(request).await },
            )
            .await
    };
}

// For state-writing RPCs that deliberately skip the per-sandbox limiter: bulk
// or non-sandbox-scoped operations, and sandbox stop, kill and delete, which
// must stay available while a sandbox's calls hold its permits. They still
// receive the restart-drain marker, so they must still replay across a handoff.
macro_rules! fwd_sbx_handoff {
    ($service:expr, $method:literal, $rpc:ident, $req:expr) => {
        $service
            .sbx_unary_with_handoff(
                $method,
                RpcReplaySafety::RequiresProof,
                $req,
                |mut client, request| async move { client.$rpc(request).await },
            )
            .await
    };
}

// Read-only RPCs are inherently replay-safe, so they also replay ambiguous
// transport failures through the handoff machinery. During the post-handoff
// RPC drain the interceptor marks every method — reads included — so these
// must go through the handoff helper too.
macro_rules! fwd_sbx_read {
    ($service:expr, $method:literal, $rpc:ident, $req:expr) => {
        $service
            .sbx_unary_with_handoff(
                $method,
                RpcReplaySafety::ReadOnly,
                $req,
                |mut client, request| async move { client.$rpc(request).await },
            )
            .await
    };
}

// Guest read streams that answer at once: a directory listing and a file
// read. They are replayed like guest reads while they have delivered nothing,
// so a handoff that ends one before its first item reaches the successor.
// Never use this for a stream whose first item may take long to arrive, such
// as a watch or a process's output: the caller would see nothing until then.
macro_rules! fwd_sbx_read_stream {
    ($service:expr, $method:literal, $rpc:ident, $req:expr) => {
        $service
            .limited_sbx_read_stream($method, $req, |mut client, request| async move {
                client.$rpc(request).await
            })
            .await
    };
}

// Forward in the caller's task: a caller that disconnects then drops the
// sandbox-manager call, which is how an abandoned process start is cancelled.
// Spawning the forward into an owned task would break that chain.
macro_rules! fwd_sbx_open_stream {
    ($service:expr, $method:literal, $rpc:ident, $req:expr) => {
        $service
            .open_ended_sbx_server_stream($method, $req, |mut client, request| async move {
                client.$rpc(request).await
            })
            .await
    };
}

fn allow_port_request_params(req: &pplx_space_node_mgr_client::proto::AllowPortRequest) -> String {
    let protocol = pplx_space_node_mgr_client::proto::NetworkProtocol::try_from(req.protocol)
        .map(|protocol| protocol.as_str_name().to_ascii_lowercase())
        .unwrap_or_else(|_| req.protocol.to_string());
    pplx_space_grpc_server::format_grpc_request_params([
        ("sandbox_id", req.sandbox_id.clone()),
        ("port", req.port.to_string()),
        ("protocol", protocol),
    ])
}

/// True when `status` is what a restarting node-manager produces: the client
/// failed to dial it or lost the connection mid-call, or the draining
/// predecessor refused the call.
fn is_node_manager_restart(status: &Status) -> bool {
    pplx_space_common_grpc::is_client_transport_failure(status)
        || (status.code() == tonic::Code::Unavailable
            && status.message() == pplx_space_node_mgr_client::SHUTTING_DOWN_MESSAGE)
}

/// Forward a port-exposure RPC to node-manager, waiting out its restart.
///
/// node-manager surges: on SIGTERM the predecessor stops accepting and
/// drains, and it releases the service mutex only once its drain ends; only
/// then does the successor finish starting and bind the socket, so dials in
/// between are refused and calls on the old connection are cut.
/// [`DEFAULT_DRAIN_TIMEOUT`] is when the predecessor escalates, not a bound:
/// it can keep the mutex until it is killed. [`PEER_RESTART_RETRY_POLICY`]
/// covers a drain that finishes within [`DEFAULT_DRAIN_TIMEOUT`], plus about
/// 5 s for the successor to start. Its `max_elapsed` also bounds the attempt
/// in flight, and a caller's `grpc-timeout` can only shorten the wait.
///
/// Only for `AllowPort` and `ExposePort`: each answers success when its rule
/// is already installed, so replaying an attempt whose connection was cut
/// after it may have run is safe. Any other answer, `Unavailable` included,
/// goes back to the caller after one attempt.
///
/// [`DEFAULT_DRAIN_TIMEOUT`]: pplx_space_service_lifecycle::DEFAULT_DRAIN_TIMEOUT
async fn forward_port_rpc_through_node_manager_restart<Req, Resp, F, Fut>(
    command: &'static str,
    request: Request<Req>,
    mut call: F,
) -> Result<Response<Resp>, Status>
where
    Req: Clone,
    F: FnMut(Request<Req>) -> Fut,
    Fut: Future<Output = Result<Response<Resp>, Status>>,
{
    let metadata = request.metadata().clone();
    let message = request.into_inner();
    let context = GrpcRetryContext::with_timeout(PEER_RESTART_RETRY_POLICY.max_elapsed)
        .with_grpc_timeout_metadata(&metadata);
    // The helper retries its standard statuses whatever the predicate says,
    // so an answer that must not be retried leaves it as `Ok`.
    pplx_space_common_grpc::retry_grpc_status_with_context_if(
        "node-manager",
        command,
        PEER_RESTART_RETRY_POLICY,
        context,
        is_node_manager_restart,
        || {
            let mut request = Request::new(message.clone());
            *request.metadata_mut() = metadata.clone();
            let response = call(request);
            async move {
                match response.await {
                    Err(status) if is_node_manager_restart(&status) => Err(status),
                    response => Ok(response),
                }
            }
        },
    )
    .await?
}

fn reject_public_netns_path(rpc: &'static str, netns_path: &Option<String>) -> Result<(), Status> {
    if netns_path.is_some() {
        return Err(Status::invalid_argument(format!(
            "{rpc}.netns_path is internal-only; use WorkerApiInternal"
        )));
    }
    Ok(())
}

fn reject_public_suspend_restore_context(
    rpc: &'static str,
    storage_uri: &Option<String>,
    source_node: &Option<String>,
) -> Result<(), Status> {
    if storage_uri.is_some() || source_node.is_some() {
        return Err(Status::invalid_argument(format!(
            "{rpc}.suspend_restore context is internal-only; use WorkerApiInternal"
        )));
    }
    Ok(())
}

fn reject_public_operation_activation_attempt(operation: &Option<String>) -> Result<(), Status> {
    if operation.is_some() {
        return Err(Status::invalid_argument(
            "StartSandbox.operation_activation_attempt_id is internal-only; use WorkerApiInternal",
        ));
    }
    Ok(())
}

fn reject_public_cold_boot_restore(
    checkpoint: &Option<String>,
    target_environment: &Option<String>,
) -> Result<(), Status> {
    if target_environment.is_some() || checkpoint.as_deref() == Some("suspend-cold-boot") {
        return Err(Status::invalid_argument(
            "StartSandbox.cold_boot_target_environment is internal-only; use WorkerApiInternal",
        ));
    }
    Ok(())
}

#[tonic::async_trait]
impl WorkerApi for WorkerApiService {
    type SpacedListStream = PinnedResponseStream<pplx_space_sbx_mgr_client::proto::SpacedFileInfo>;
    type SpacedReadStream = PinnedResponseStream<pplx_space_sbx_mgr_client::proto::SpacedFileChunk>;
    type SpacedWatchStream =
        PinnedResponseStream<pplx_space_sbx_mgr_client::proto::SpacedFileEvent>;
    type SpacedStartProcessStream =
        PinnedResponseStream<pplx_space_sbx_mgr_client::proto::SpacedProcessEvent>;
    type SpacedConnectProcessStream =
        PinnedResponseStream<pplx_space_sbx_mgr_client::proto::SpacedProcessEvent>;
    type ServicePortIngressStream = PinnedResponseStream<ServicePortIngressFrame>;
    type RelaySshStream = PinnedResponseStream<pplx_space_sbx_mgr_client::proto::SshRelayChunk>;

    // ── Sandbox lifecycle (sandbox-manager) ──────────────────────────────────

    async fn create_sandbox(
        &self,
        mut r: Request<pplx_space_sbx_mgr_client::proto::CreateRequest>,
    ) -> Result<Response<pplx_space_sbx_mgr_client::proto::CreateResponse>, Status> {
        // Before any check, so a refused create names its sandbox too.
        if let Some(sandbox_id) = r.get_ref().sandbox_id.as_deref() {
            record_sandbox_id(&tracing::Span::current(), sandbox_id);
        }
        crate::template_lookup::bind_create_caller_scope(&mut r)?;
        // Overrides and nonzero generations require policy authority. A generation
        // persists even without an override and can block later sandbox-specific
        // policy corrections. No override and generation zero retain inheritance.
        {
            let req = r.get_ref();
            if req.network_policy.is_some()
                || req.auto_lifecycle.is_some()
                || req.network_policy_generation != 0
            {
                require_policy_mutation_authority(&r)?;
            }
        }
        require_forward_rules_accepted(
            &self.clients,
            [
                r.get_ref().network_policy.as_ref(),
                r.get_ref().template_network_policy.as_ref(),
            ],
        )
        .await?;
        if r.get_ref().autostart {
            self.ensure_disk_allocation_open("CreateSandbox").await?;
        }
        let response = fwd_sbx_handoff!(self, "CreateSandbox", create, r)?;
        // A create that names no sandbox learns its ID from the response.
        record_sandbox_id(&tracing::Span::current(), &response.get_ref().sandbox_id);
        Ok(response)
    }

    async fn start_sandbox(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::StartRequest>,
    ) -> Result<Response<pplx_space_sbx_mgr_client::proto::StartResponse>, Status> {
        record_sandbox_id(&tracing::Span::current(), &r.get_ref().sandbox_id);
        reject_public_netns_path("StartSandbox", &r.get_ref().netns_path)?;
        reject_public_operation_activation_attempt(&r.get_ref().operation_activation_attempt_id)?;
        reject_public_suspend_restore_context(
            "StartSandbox",
            &r.get_ref().suspend_restore_storage_uri,
            &r.get_ref().suspend_restore_source_node,
        )?;
        reject_public_cold_boot_restore(
            &r.get_ref().checkpoint,
            &r.get_ref().cold_boot_target_environment,
        )?;
        if r.get_ref().activation_auto_lifecycle.is_some()
            || r.get_ref()
                .restore_artifact_as_new
                .as_ref()
                .is_some_and(|ctx| {
                    ctx.network_policy.is_some() || ctx.network_policy_generation != 0
                })
        {
            require_policy_mutation_authority(&r)?;
        }
        self.ensure_disk_allocation_open("StartSandbox").await?;
        fwd_sbx!(self, "StartSandbox", start, r)
    }

    async fn stop_sandbox(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::StopRequest>,
    ) -> Result<Response<pplx_space_sbx_mgr_client::proto::StopResponse>, Status> {
        record_sandbox_id(&tracing::Span::current(), &r.get_ref().sandbox_id);
        fwd_sbx_handoff!(self, "StopSandbox", stop, r)
    }

    async fn kill_sandbox(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::KillRequest>,
    ) -> Result<Response<pplx_space_sbx_mgr_client::proto::KillResponse>, Status> {
        record_sandbox_id(&tracing::Span::current(), &r.get_ref().sandbox_id);
        fwd_sbx_handoff!(self, "KillSandbox", kill, r)
    }

    async fn delete_sandbox(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::DeleteRequest>,
    ) -> Result<Response<pplx_space_sbx_mgr_client::proto::DeleteResponse>, Status> {
        record_sandbox_id(&tracing::Span::current(), &r.get_ref().sandbox_id);
        fwd_sbx_handoff!(self, "DeleteSandbox", delete, r)
    }

    async fn sandbox_state(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::StateRequest>,
    ) -> Result<Response<pplx_space_sbx_mgr_client::proto::StateResponse>, Status> {
        if let [sandbox_id] = r.get_ref().sandbox_ids.as_slice() {
            record_sandbox_id(&tracing::Span::current(), sandbox_id);
        }
        fwd_sbx_read!(self, "SandboxState", state, r)
    }

    // ── Volumes ──────────────────────────────────────────────────────────────

    // This worker has no code yet that puts a disk into a slot. It says so
    // with an outcome instead of UNIMPLEMENTED, and sends no evidence: it has
    // not looked at any slot, so it can prove nothing about the volume. A caller
    // that predates attachment_id gets the same outcome: it would read an error
    // as an attach that may have happened.
    async fn attach_volume(
        &self,
        request: Request<crate::proto::AttachVolumeRequest>,
    ) -> Result<Response<crate::proto::AttachVolumeResponse>, Status> {
        let request = request.get_ref();
        if !request.predates_attachment_id() {
            request
                .validate()
                .map_err(|refused| Status::invalid_argument(refused.to_string()))?;
        }
        if let Some(field) = request.unread_field() {
            return Err(Status::unimplemented(format!(
                "AttachVolume.{field} is not read yet"
            )));
        }
        Ok(Response::new(crate::proto::AttachVolumeResponse {
            outcome: crate::proto::attach_volume_response::Outcome::LiveAttachUnsupported.into(),
            cleanup: None,
        }))
    }

    async fn settle_volume_attachments(
        &self,
        r: Request<pplx_space_node_mgr_client::proto::SettleVolumeAttachmentsRequest>,
    ) -> Result<Response<pplx_space_node_mgr_client::proto::SettleVolumeAttachmentsResponse>, Status>
    {
        fwd_node_volume!(
            self,
            "SettleVolumeAttachments",
            settle_volume_attachments,
            r
        )
    }

    async fn list_held_volume_files(
        &self,
        r: Request<pplx_space_node_mgr_client::proto::ListHeldVolumeFilesRequest>,
    ) -> Result<Response<pplx_space_node_mgr_client::proto::ListHeldVolumeFilesResponse>, Status>
    {
        fwd_node_volume!(self, "ListHeldVolumeFiles", list_held_volume_files, r)
    }

    async fn attach_running_sandbox_volume(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::AttachSandboxVolumeRequest>,
    ) -> Result<Response<pplx_space_sbx_mgr_client::proto::AttachSandboxVolumeResponse>, Status>
    {
        require_policy_mutation_authority(&r).map_err(|_| {
            Status::permission_denied(
                "caller is not authorized to call AttachRunningSandboxVolume: only the control plane makes it",
            )
        })?;
        record_sandbox_id(&tracing::Span::current(), &r.get_ref().sandbox_id);
        let mut request = Request::new(r.into_inner());
        request.set_timeout(NODE_VOLUME_CALL_LIMIT);
        self.clients.sbx().attach_sandbox_volume(request).await
    }

    async fn release_volume(
        &self,
        r: Request<pplx_space_node_mgr_client::proto::ReleaseVolumeRequest>,
    ) -> Result<Response<pplx_space_node_mgr_client::proto::ReleaseVolumeResponse>, Status> {
        fwd_node_volume!(self, "ReleaseVolume", release_volume, r)
    }

    async fn test_sandbox_save(
        &self,
        r: Request<pplx_space_node_mgr_client::proto::TestSandboxSaveRequest>,
    ) -> Result<Response<pplx_space_node_mgr_client::proto::TestSandboxSaveResponse>, Status> {
        fwd_node_volume!(self, "TestSandboxSave", test_sandbox_save, r)
    }

    async fn seal_sandbox_volumes(
        &self,
        r: Request<pplx_space_node_mgr_client::proto::SealSandboxVolumesRequest>,
    ) -> Result<Response<pplx_space_node_mgr_client::proto::SealSandboxVolumesResponse>, Status>
    {
        fwd_node_volume!(self, "SealSandboxVolumes", seal_sandbox_volumes, r)
    }

    async fn sync_sandbox_devices(
        &self,
        r: Request<pplx_space_node_mgr_client::proto::SyncSandboxDevicesRequest>,
    ) -> Result<Response<pplx_space_node_mgr_client::proto::SyncSandboxDevicesResponse>, Status>
    {
        fwd_node_volume!(self, "SyncSandboxDevices", sync_sandbox_devices, r)
    }

    async fn get_sandbox_save_rows(
        &self,
        r: Request<pplx_space_node_mgr_client::proto::GetSandboxSaveRowsRequest>,
    ) -> Result<Response<pplx_space_node_mgr_client::proto::GetSandboxSaveRowsResponse>, Status>
    {
        fwd_node_volume!(self, "GetSandboxSaveRows", get_sandbox_save_rows, r)
    }

    async fn record_volume_saved(
        &self,
        r: Request<pplx_space_node_mgr_client::proto::RecordVolumeSavedRequest>,
    ) -> Result<Response<pplx_space_node_mgr_client::proto::RecordVolumeSavedResponse>, Status>
    {
        fwd_node_volume!(self, "RecordVolumeSaved", record_volume_saved, r)
    }

    async fn record_volume_save_refused(
        &self,
        r: Request<pplx_space_node_mgr_client::proto::RecordVolumeSaveRefusedRequest>,
    ) -> Result<Response<pplx_space_node_mgr_client::proto::RecordVolumeSaveRefusedResponse>, Status>
    {
        fwd_node_volume!(
            self,
            "RecordVolumeSaveRefused",
            record_volume_save_refused,
            r
        )
    }

    async fn get_sandbox_volumes_held(
        &self,
        _: Request<crate::proto::GetSandboxVolumesHeldRequest>,
    ) -> Result<Response<crate::proto::GetSandboxVolumesHeldResponse>, Status> {
        Err(Status::unimplemented(
            "get_sandbox_volumes_held is not implemented yet",
        ))
    }

    async fn detach_volume(
        &self,
        request: Request<crate::proto::DetachVolumeRequest>,
    ) -> Result<Response<crate::proto::DetachVolumeResponse>, Status> {
        let request = request.get_ref();
        if !request.predates_attachment_id() {
            request
                .validate()
                .map_err(|refused| Status::invalid_argument(refused.to_string()))?;
        }
        Ok(Response::new(crate::proto::DetachVolumeResponse {
            outcome: crate::proto::detach_volume_response::Outcome::LiveAttachUnsupported.into(),
            cleanup: None,
        }))
    }

    // ── Sandbox state management (sandbox-manager) ───────────────────────────

    async fn pause_sandbox(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::PauseRequest>,
    ) -> Result<Response<pplx_space_sbx_mgr_client::proto::PauseResponse>, Status> {
        record_sandbox_id(&tracing::Span::current(), &r.get_ref().sandbox_id);
        fwd_sbx!(self, "PauseSandbox", pause, r)
    }

    async fn resume_sandbox(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::ResumeRequest>,
    ) -> Result<Response<pplx_space_sbx_mgr_client::proto::ResumeResponse>, Status> {
        record_sandbox_id(&tracing::Span::current(), &r.get_ref().sandbox_id);
        if r.get_ref().activation_auto_lifecycle.is_some() {
            require_policy_mutation_authority(&r)?;
        }
        fwd_sbx!(self, "ResumeSandbox", resume, r)
    }

    async fn create_sandbox_snapshot(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::CreateSnapshotRequest>,
    ) -> Result<Response<pplx_space_sbx_mgr_client::proto::CreateSnapshotResponse>, Status> {
        check_snapshot_source_authority(
            r.get_ref(),
            r.extensions()
                .get::<NodeApiAuthenticatedCaller>()
                .map(NodeApiAuthenticatedCaller::network_policy_authority),
        )?;
        fwd_sbx!(self, "CreateSandboxSnapshot", create_snapshot, r)
    }

    async fn suspend_sandbox(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::SuspendRequest>,
    ) -> Result<Response<pplx_space_sbx_mgr_client::proto::SuspendResponse>, Status> {
        record_sandbox_id(&tracing::Span::current(), &r.get_ref().sandbox_id);
        fwd_sbx!(self, "SuspendSandbox", suspend, r)
    }

    async fn prepare_teardown_suspend(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::PrepareTeardownSuspendRequest>,
    ) -> Result<Response<pplx_space_sbx_mgr_client::proto::PrepareTeardownSuspendResponse>, Status>
    {
        fwd_sbx!(self, "PrepareTeardownSuspend", prepare_teardown_suspend, r)
    }

    async fn enqueue_sandbox_artifact_backup(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::EnqueueArtifactBackupRequest>,
    ) -> Result<Response<pplx_space_sbx_mgr_client::proto::EnqueueArtifactBackupResponse>, Status>
    {
        fwd_sbx!(
            self,
            "EnqueueSandboxArtifactBackup",
            enqueue_artifact_backup,
            r
        )
    }

    // ── Sandbox operations (sandbox-manager) ─────────────────────────────────

    async fn sandbox_stats(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::StatsRequest>,
    ) -> Result<Response<pplx_space_sbx_mgr_client::proto::StatsResponse>, Status> {
        fwd_sbx!(self, "SandboxStats", stats, r)
    }

    async fn update_sandbox(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::UpdateRequest>,
    ) -> Result<Response<pplx_space_sbx_mgr_client::proto::UpdateResponse>, Status> {
        fwd_sbx!(self, "UpdateSandbox", update, r)
    }

    async fn set_sandbox_auto_lifecycle_policy(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::SetAutoLifecyclePolicyRequest>,
    ) -> Result<Response<pplx_space_sbx_mgr_client::proto::SetAutoLifecyclePolicyResponse>, Status>
    {
        require_policy_mutation_authority(&r)?;
        fwd_sbx!(
            self,
            "SetSandboxAutoLifecyclePolicy",
            set_auto_lifecycle_policy,
            r
        )
    }

    async fn touch_sandbox_auto_lifecycle(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::TouchAutoLifecycleRequest>,
    ) -> Result<Response<pplx_space_sbx_mgr_client::proto::TouchAutoLifecycleResponse>, Status>
    {
        fwd_sbx!(self, "TouchSandboxAutoLifecycle", touch_auto_lifecycle, r)
    }

    async fn set_sandbox_network_policy(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::SetNetworkPolicyRequest>,
    ) -> Result<Response<pplx_space_sbx_mgr_client::proto::SetNetworkPolicyResponse>, Status> {
        require_policy_mutation_authority(&r)?;
        // Include the sandbox permit wait and any restart handoff in the
        // deadline that Sandbox Manager sees on each attempt.
        let budget = GrpcRetryContext::none().with_grpc_timeout_metadata(r.metadata());
        // An inheriting update carries its rules only in the expected template
        // default, which an older Sandbox Manager ignores. A non-inheriting
        // update doesn't use that default, so it isn't checked.
        let request = r.get_ref();
        require_forward_rules_accepted(
            &self.clients,
            [
                request.policy.as_ref(),
                request
                    .template_network_policy
                    .as_ref()
                    .filter(|_| request.inherit_template),
            ],
        )
        .await?;
        self.limited_sbx_unary(
            SandboxBudget::Shared,
            RpcReplaySafety::RequiresProof,
            "SetSandboxNetworkPolicy",
            r,
            move |mut client, mut request| {
                if let Some(remaining) = budget.remaining() {
                    request.set_timeout(remaining);
                }
                async move { client.set_network_policy(request).await }
            },
        )
        .await
    }

    async fn spaced_get_status(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::SpacedGetStatusRequest>,
    ) -> Result<Response<pplx_space_sbx_mgr_client::proto::SpacedGetStatusResponse>, Status> {
        let sandbox_id = r.get_ref().sandbox_id.clone();
        self.limited_sbx_operation("SpacedGetStatus", &sandbox_id, move || {
            crate::restart_handoff::call_with_restart_handoff(
                "SpacedGetStatus",
                RpcReplaySafety::ReadOnly,
                SbxConnection::Control,
                r,
                &self.clients,
                |mut client, request| async move { client.spaced_get_status(request).await },
            )
        })
        .await
    }

    async fn spaced_wait_ready(
        &self,
        mut r: Request<pplx_space_sbx_mgr_client::proto::SpacedWaitReadyRequest>,
    ) -> Result<Response<pplx_space_sbx_mgr_client::proto::SpacedWaitReadyResponse>, Status> {
        prepare_wait_ready_forward(&mut r);
        let sandbox_id = r.get_ref().sandbox_id.clone();
        self.limited_sbx_operation("SpacedWaitReady", &sandbox_id, move || {
            crate::restart_handoff::call_with_restart_handoff(
                "SpacedWaitReady",
                RpcReplaySafety::ReadOnly,
                SbxConnection::Control,
                r,
                &self.clients,
                |mut client, request| async move { client.spaced_wait_ready(request).await },
            )
        })
        .await
    }

    async fn spaced_stat(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::SpacedStatRequest>,
    ) -> Result<Response<pplx_space_sbx_mgr_client::proto::SpacedStatResponse>, Status> {
        fwd_sbx_guest_read!(self, SandboxBudget::Shared, "SpacedStat", spaced_stat, r)
    }

    async fn spaced_list(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::SpacedListRequest>,
    ) -> Result<Response<Self::SpacedListStream>, Status> {
        fwd_sbx_read_stream!(self, "SpacedList", spaced_list, r)
    }

    async fn spaced_read(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::SpacedReadRequest>,
    ) -> Result<Response<Self::SpacedReadStream>, Status> {
        fwd_sbx_read_stream!(self, "SpacedRead", spaced_read, r)
    }

    // Client-streaming: the request body is consumed as it streams and
    // cannot be rebuilt, so a restart-drain marker cannot be replayed here.
    // It surfaces to the caller, which owns any retry of the whole stream. A
    // dial that failed before the call was sent carries the same marker, so
    // the caller resends it as well.
    async fn spaced_write(
        &self,
        r: Request<tonic::Streaming<pplx_space_sbx_mgr_client::proto::SpacedWriteRequest>>,
    ) -> Result<Response<pplx_space_sbx_mgr_client::proto::SpacedWriteResponse>, Status> {
        let metadata = pplx_space_api_route::space_api_route_token_metadata(r.metadata());
        let node_permit = self
            .uds_per_sandbox_limiter
            .acquire_node("SpacedWrite")
            .await?;
        let mut input = r.into_inner();
        let first = crate::client_stream::first(&mut input, "SpacedWrite")
            .await?
            .ok_or_else(|| {
                Status::invalid_argument("SpacedWrite stream must contain at least one message")
            })?;
        let sandbox_id = first.sandbox_id.clone();
        let _permit = self
            .uds_per_sandbox_limiter
            .acquire_with_node("SpacedWrite", &sandbox_id, node_permit)
            .await?;
        let mut client = crate::restart_handoff::sbx_streams_for_write(&self.clients).await?;
        let clients = self.clients.clone();
        crate::client_stream::forward(
            input,
            Some(first),
            "SpacedWrite",
            move |message| {
                if message.sandbox_id != sandbox_id {
                    return Err(Status::invalid_argument(
                        "SpacedWrite stream changed sandbox_id after the first message",
                    ));
                }
                Ok(())
            },
            move |stream| async move {
                let mut request = Request::new(stream);
                *request.metadata_mut() = metadata;
                let result = client
                    .spaced_write(request)
                    .await
                    .map_err(crate::restart_handoff::mark_unsent_for_successor);
                if let Err(status) = &result {
                    crate::restart_handoff::note_write_refusal(&clients, status);
                }
                result
            },
        )
        .await
    }

    async fn spaced_write_batch(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::SpacedWriteBatchRequest>,
    ) -> Result<Response<pplx_space_sbx_mgr_client::proto::SpacedWriteBatchResponse>, Status> {
        fwd_sbx!(self, "SpacedWriteBatch", spaced_write_batch, r)
    }

    async fn spaced_mkdir(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::SpacedMkdirRequest>,
    ) -> Result<Response<pplx_space_sbx_mgr_client::proto::SpacedMkdirResponse>, Status> {
        fwd_sbx!(self, "SpacedMkdir", spaced_mkdir, r)
    }

    async fn spaced_remove(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::SpacedRemoveRequest>,
    ) -> Result<Response<pplx_space_sbx_mgr_client::proto::SpacedRemoveResponse>, Status> {
        fwd_sbx!(self, "SpacedRemove", spaced_remove, r)
    }

    async fn spaced_rename(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::SpacedRenameRequest>,
    ) -> Result<Response<pplx_space_sbx_mgr_client::proto::SpacedRenameResponse>, Status> {
        fwd_sbx!(self, "SpacedRename", spaced_rename, r)
    }

    async fn spaced_watch(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::SpacedWatchRequest>,
    ) -> Result<Response<Self::SpacedWatchStream>, Status> {
        fwd_sbx_open_stream!(self, "SpacedWatch", spaced_watch, r)
    }

    async fn spaced_create_watcher(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::SpacedCreateWatcherRequest>,
    ) -> Result<Response<pplx_space_sbx_mgr_client::proto::SpacedCreateWatcherResponse>, Status>
    {
        fwd_sbx!(self, "SpacedCreateWatcher", spaced_create_watcher, r)
    }

    async fn spaced_normalize_watch_root(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::SpacedNormalizeWatchRootRequest>,
    ) -> Result<Response<pplx_space_sbx_mgr_client::proto::SpacedNormalizeWatchRootResponse>, Status>
    {
        fwd_sbx_guest_read!(
            self,
            SandboxBudget::Shared,
            "SpacedNormalizeWatchRoot",
            spaced_normalize_watch_root,
            r
        )
    }

    async fn spaced_get_watcher_events(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::SpacedGetWatcherEventsRequest>,
    ) -> Result<Response<pplx_space_sbx_mgr_client::proto::SpacedGetWatcherEventsResponse>, Status>
    {
        fwd_sbx!(self, "SpacedGetWatcherEvents", spaced_get_watcher_events, r)
    }

    async fn spaced_remove_watcher(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::SpacedRemoveWatcherRequest>,
    ) -> Result<Response<pplx_space_sbx_mgr_client::proto::SpacedRemoveWatcherResponse>, Status>
    {
        fwd_sbx!(self, "SpacedRemoveWatcher", spaced_remove_watcher, r)
    }

    async fn spaced_enable_file_changes(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::SpacedEnableFileChangesRequest>,
    ) -> Result<Response<pplx_space_sbx_mgr_client::proto::SpacedEnableFileChangesResponse>, Status>
    {
        fwd_sbx!(
            self,
            "SpacedEnableFileChanges",
            spaced_enable_file_changes,
            r
        )
    }

    async fn spaced_disable_file_changes(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::SpacedDisableFileChangesRequest>,
    ) -> Result<Response<pplx_space_sbx_mgr_client::proto::SpacedDisableFileChangesResponse>, Status>
    {
        fwd_sbx!(
            self,
            "SpacedDisableFileChanges",
            spaced_disable_file_changes,
            r
        )
    }

    async fn spaced_get_modified_files(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::SpacedGetModifiedFilesRequest>,
    ) -> Result<Response<pplx_space_sbx_mgr_client::proto::SpacedGetModifiedFilesResponse>, Status>
    {
        fwd_sbx_guest_read!(
            self,
            SandboxBudget::Shared,
            "SpacedGetModifiedFiles",
            spaced_get_modified_files,
            r
        )
    }

    async fn spaced_start_process(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::SpacedStartProcessRequest>,
    ) -> Result<Response<Self::SpacedStartProcessStream>, Status> {
        fwd_sbx_open_stream!(self, "SpacedStartProcess", spaced_start_process, r)
    }

    async fn spaced_connect_process(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::SpacedConnectProcessRequest>,
    ) -> Result<Response<Self::SpacedConnectProcessStream>, Status> {
        fwd_sbx_open_stream!(self, "SpacedConnectProcess", spaced_connect_process, r)
    }

    async fn spaced_list_processes(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::SpacedListProcessesRequest>,
    ) -> Result<Response<pplx_space_sbx_mgr_client::proto::SpacedListProcessesResponse>, Status>
    {
        fwd_sbx_guest_read!(
            self,
            SandboxBudget::Reserved,
            "SpacedListProcesses",
            spaced_list_processes,
            r
        )
    }

    async fn spaced_send_signal(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::SpacedSendSignalRequest>,
    ) -> Result<Response<pplx_space_sbx_mgr_client::proto::SpacedSendSignalResponse>, Status> {
        fwd_sbx_reserved!(self, "SpacedSendSignal", spaced_send_signal, r)
    }

    async fn spaced_send_input(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::SpacedSendInputRequest>,
    ) -> Result<Response<pplx_space_sbx_mgr_client::proto::SpacedSendInputResponse>, Status> {
        fwd_sbx!(self, "SpacedSendInput", spaced_send_input, r)
    }

    async fn spaced_close_stdin(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::SpacedCloseStdinRequest>,
    ) -> Result<Response<pplx_space_sbx_mgr_client::proto::SpacedCloseStdinResponse>, Status> {
        fwd_sbx!(self, "SpacedCloseStdin", spaced_close_stdin, r)
    }

    async fn spaced_resize_pty(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::SpacedResizePtyRequest>,
    ) -> Result<Response<pplx_space_sbx_mgr_client::proto::SpacedResizePtyResponse>, Status> {
        fwd_sbx!(self, "SpacedResizePty", spaced_resize_pty, r)
    }

    async fn spaced_kill_process(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::SpacedKillProcessRequest>,
    ) -> Result<Response<pplx_space_sbx_mgr_client::proto::SpacedKillProcessResponse>, Status> {
        fwd_sbx_reserved!(self, "SpacedKillProcess", spaced_kill_process, r)
    }

    async fn spaced_open_loopback_bridge(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::SpacedOpenLoopbackBridgeRequest>,
    ) -> Result<Response<pplx_space_sbx_mgr_client::proto::SpacedOpenLoopbackBridgeResponse>, Status>
    {
        fwd_sbx!(
            self,
            "SpacedOpenLoopbackBridge",
            spaced_open_loopback_bridge,
            r
        )
    }

    async fn spaced_close_loopback_bridge(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::SpacedCloseLoopbackBridgeRequest>,
    ) -> Result<Response<pplx_space_sbx_mgr_client::proto::SpacedCloseLoopbackBridgeResponse>, Status>
    {
        fwd_sbx!(
            self,
            "SpacedCloseLoopbackBridge",
            spaced_close_loopback_bridge,
            r
        )
    }

    async fn relay_ssh(
        &self,
        r: Request<tonic::Streaming<pplx_space_sbx_mgr_client::proto::SshRelayChunk>>,
    ) -> Result<Response<Self::RelaySshStream>, Status> {
        let metadata = pplx_space_api_route::space_api_route_token_metadata(r.metadata());
        let mut inbound = r.into_inner();
        let first = match timeout(SERVICE_PORT_INGRESS_FIRST_FRAME_TIMEOUT, inbound.message()).await
        {
            Ok(Ok(Some(chunk))) => chunk,
            Ok(Ok(None)) => {
                return Err(Status::invalid_argument(
                    "ssh relay first chunk with sandbox_id is required",
                ));
            }
            Ok(Err(status)) => return Err(status),
            Err(_) => {
                return Err(Status::deadline_exceeded("ssh relay first chunk timed out"));
            }
        };
        let sandbox_id = first
            .sandbox_id
            .parse::<SandboxId>()
            .map_err(|_| Status::invalid_argument("sandbox_id is invalid"))?;
        let sandbox_id_string = sandbox_id.to_string();
        record_sandbox_id(&tracing::Span::current(), &sandbox_id_string);
        let permit = self
            .acquire_service_port_ingress_permit(&sandbox_id_string)
            .await?;
        let (route, proof) = ssh_route(sandbox_id).await?;
        route.authorize(&metadata)?;
        let stop = self.shutdown_token.child_token();
        let open = open_ssh_relay(&sandbox_id_string, &route, &proof, first, inbound, &stop);
        let outgoing = tokio::select! {
            result = timeout(SSH_RELAY_OPEN_TIMEOUT, open) => result
                .map_err(|_| Status::deadline_exceeded("SSH endpoint did not answer"))??,
            () = ssh_route_retired(proof.clone(), stop.clone()) => {
                return Err(Status::aborted("SSH execution changed"));
            }
        };
        let outgoing = outgoing
            .take_until(ssh_route_retired(proof, stop))
            .map(|result| {
                result.map(|frame| pplx_space_sbx_mgr_client::proto::SshRelayChunk {
                    sandbox_id: String::new(),
                    data: frame.data,
                })
            });
        Ok(Response::new(guard_stream(outgoing, permit)))
    }

    async fn service_port_ingress(
        &self,
        r: Request<tonic::Streaming<ServicePortIngressFrame>>,
    ) -> Result<Response<Self::ServicePortIngressStream>, Status> {
        let mut metadata = pplx_space_api_route::space_api_route_token_metadata(r.metadata());
        // Temporary rollout opt-in; remove after completion framing is universal.
        if let Some(value) = r
            .metadata()
            .get(pplx_space_net_gateway_client::INGRESS_COMPLETION_METADATA)
        {
            metadata.insert(
                pplx_space_net_gateway_client::INGRESS_COMPLETION_METADATA,
                value.clone(),
            );
        }
        let mut inbound = r.into_inner();
        let first = read_service_port_ingress_first_frame(
            inbound.message(),
            SERVICE_PORT_INGRESS_FIRST_FRAME_TIMEOUT,
        )
        .await?;
        let (sandbox_id, port) = match first.message.as_ref() {
            Some(
                pplx_space_net_gateway_client::proto::service_port_ingress_frame::Message::Start(
                    start,
                ),
            ) => (
                start
                    .sandbox_id
                    .parse::<SandboxId>()
                    .map_err(|_| Status::invalid_argument("sandbox_id is invalid"))?,
                pplx_space_network_roles::GuestPort::try_from_u16(
                    u16::try_from(start.port)
                        .map_err(|_| Status::invalid_argument("service port out of range"))?,
                )
                .map_err(|_| Status::invalid_argument("service port is invalid"))?,
            ),
            _ => {
                return Err(Status::invalid_argument(
                    "service port ingress first frame must be start",
                ));
            }
        };
        let trace_context = pplx_space_sandbox_grpc::SandboxTraceContext::new(sandbox_id, port);
        trace_context.record(&tracing::Span::current());
        let sandbox_id_string = sandbox_id.to_string();
        let ingress_permit = self
            .acquire_service_port_ingress_permit(&sandbox_id_string)
            .await?;
        let shutdown_token = self.shutdown_token.child_token();
        let rest = futures_util::stream::unfold(
            (inbound, sandbox_id, shutdown_token),
            next_service_port_ingress_frame,
        );
        let request_stream = tokio_stream::iter(std::iter::once(first)).chain(rest);
        let mut request = Request::new(request_stream);
        *request.metadata_mut() = metadata;
        trace_context.mark(&mut request);
        // Bidirectional stream: frames are consumed as they arrive and cannot
        // be rebuilt, so a restart-drain marker at establishment is not
        // replayed; the ingress caller owns reconnecting the whole stream.
        let response = self
            .clients
            .sbx_streams()
            .service_port_ingress(request)
            .await?;
        Ok(response.map(|stream| guard_stream(stream, ingress_permit)))
    }

    // ── Sandbox snapshots (sandbox-manager) ──────────────────────────────────

    async fn list_snapshots(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::ListSnapshotsRequest>,
    ) -> Result<Response<pplx_space_sbx_mgr_client::proto::ListSnapshotsResponse>, Status> {
        fwd_sbx_read!(self, "ListSandboxSnapshots", list_snapshots, r)
    }

    async fn rollback_sandbox(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::RollbackRequest>,
    ) -> Result<Response<pplx_space_sbx_mgr_client::proto::RollbackResponse>, Status> {
        reject_public_netns_path("RollbackSandbox", &r.get_ref().netns_path)?;
        fwd_sbx!(self, "RollbackSandbox", rollback, r)
    }

    // ── Template management (template-manager) ──────────────────────────────

    async fn delete_template(
        &self,
        r: Request<pplx_space_template_mgr_client::proto::DeleteTemplateRequest>,
    ) -> Result<Response<pplx_space_template_mgr_client::proto::DeleteTemplateResponse>, Status>
    {
        pplx_space_rpc_auth::template::require_template_mutation_authority(&r)?;
        fwd!(self.clients.tmpl(), delete_template, r)
    }

    async fn delete_template_build(
        &self,
        r: Request<pplx_space_template_mgr_client::proto::DeleteTemplateBuildRequest>,
    ) -> Result<Response<pplx_space_template_mgr_client::proto::DeleteTemplateBuildResponse>, Status>
    {
        pplx_space_rpc_auth::template::require_template_mutation_authority(&r)?;
        fwd!(self.clients.tmpl(), delete_template_build, r)
    }

    // ── Network (node-manager) ───────────────────────────────────────────────

    async fn expose_port(
        &self,
        r: Request<pplx_space_node_mgr_client::proto::ExposePortRequest>,
    ) -> Result<Response<pplx_space_node_mgr_client::proto::ExposePortResponse>, Status> {
        let client = self.clients.node();
        forward_port_rpc_through_node_manager_restart("expose_port", r, |request| {
            let mut client = client.clone();
            async move { client.expose_port(request).await }
        })
        .await
    }

    async fn allow_port(
        &self,
        r: Request<pplx_space_node_mgr_client::proto::AllowPortRequest>,
    ) -> Result<Response<pplx_space_node_mgr_client::proto::AllowPortResponse>, Status> {
        let request_params = allow_port_request_params(r.get_ref());
        pplx_space_grpc_server::record_safe_grpc_request_params(&request_params);
        let client = self.clients.node();
        let result = forward_port_rpc_through_node_manager_restart("allow_port", r, |request| {
            let mut client = client.clone();
            async move { client.allow_port(request).await }
        })
        .await;
        if let Err(status) = &result {
            pplx_space_grpc_server::log_failed_grpc_request_params(status, &request_params);
        }
        result
    }

    // ── Custom orchestration ─────────────────────────────────────────────────

    async fn trigger_state_reconciliation(
        &self,
        r: Request<TriggerStateReconciliationRequest>,
    ) -> Result<Response<TriggerStateReconciliationResponse>, Status> {
        node_ctl::trigger_state_reconciliation(r.into_inner()).await?;
        Ok(Response::new(TriggerStateReconciliationResponse {}))
    }

    // ── Template transfer ────────────────────────────────────────────────────

    async fn pull_template(
        &self,
        mut r: Request<crate::proto::PullTemplateRequest>,
    ) -> Result<Response<crate::proto::PullTemplateResponse>, Status> {
        pplx_space_rpc_auth::template_transfer::require_template_transfer_authority(&r)?;
        let scope = crate::template_lookup::bind_caller_scope(&mut r)?;
        let req = r.into_inner();
        let resp = crate::transfer::pull_template(&mut self.clients.tmpl(), &req, scope).await?;
        Ok(Response::new(resp))
    }

    type NodeExportTemplateStream =
        tonic::Streaming<pplx_space_template_mgr_client::proto::ExportTemplateChunk>;

    async fn node_export_template(
        &self,
        r: Request<pplx_space_template_mgr_client::proto::ExportTemplateRequest>,
    ) -> Result<Response<Self::NodeExportTemplateStream>, Status> {
        let mut r = r;
        pplx_space_rpc_auth::template_transfer::prepare_template_export(&mut r)?;
        Ok(self.clients.tmpl().export_template(r).await?)
    }

    async fn list_node_templates(
        &self,
        _r: Request<crate::proto::ListNodeTemplatesRequest>,
    ) -> Result<Response<crate::proto::ListNodeTemplatesResponse>, Status> {
        let request =
            Request::new(pplx_space_template_mgr_client::proto::ListTemplatesRequest::default());
        let resp = fwd_retry!(
            "template-manager",
            self.clients.tmpl(),
            list_templates,
            request
        )
        .map_err(|e| Status::internal(format!("list_templates: {e}")))?;

        let templates = resp
            .into_inner()
            .templates
            .into_iter()
            .map(|t| crate::proto::NodeTemplateBuild {
                name: t.name,
                content_hash: t.content_hash,
                build_date: t.built_at,
                artifact_size_bytes: t.artifact_size_bytes,
                cache_size_bytes: t.cache_size_bytes,
                disk_size_mb: t.disk_size_mb,
                runtime: t.runtime,
                arch: t.arch,
                snapshots: t
                    .snapshots
                    .into_iter()
                    .map(|s| crate::proto::SnapshotInfo {
                        vcpu: s.vcpu,
                        memory_mib: s.memory_mib,
                        snapshot_hash: s.snapshot_hash,
                    })
                    .collect(),
            })
            .collect();

        Ok(Response::new(crate::proto::ListNodeTemplatesResponse {
            builds: templates,
        }))
    }
}

#[tonic::async_trait]
impl WorkerApiInternal for WorkerApiService {
    async fn adopt_pool_sandbox(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::AdoptPoolSandboxRequest>,
    ) -> Result<Response<pplx_space_sbx_mgr_client::proto::AdoptPoolSandboxResponse>, Status> {
        // As with cold create, policy overrides and nonzero generations require
        // the control-plane capability, including generation-only requests.
        {
            let req = r.get_ref();
            if req.network_policy.is_some()
                || req.auto_lifecycle.is_some()
                || req.network_policy_generation != 0
            {
                require_policy_mutation_authority(&r)?;
            }
        }
        require_forward_rules_accepted(
            &self.clients,
            [
                r.get_ref().network_policy.as_ref(),
                r.get_ref().template_network_policy.as_ref(),
            ],
        )
        .await?;
        let response = fwd_sbx_handoff!(self, "AdoptPoolSandbox", adopt_pool_sandbox, r)?;
        record_sandbox_id(&tracing::Span::current(), &response.get_ref().sandbox_id);
        Ok(response)
    }

    async fn wake_sandbox(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::WakeRequest>,
    ) -> Result<Response<pplx_space_sbx_mgr_client::proto::WakeResponse>, Status> {
        record_sandbox_id(&tracing::Span::current(), &r.get_ref().sandbox_id);
        // A runtime upgrade discards a suspended sandbox's memory under an
        // authorization the caller names, so it takes the same control-plane
        // authority as a policy write.
        if r.get_ref().runtime_upgrade.is_some()
            || r.get_ref()
                .start_context
                .as_ref()
                .is_some_and(|context| context.activation_auto_lifecycle.is_some())
        {
            require_policy_mutation_authority(&r)?;
        }
        fwd_sbx!(self, "InternalWakeSandbox", wake, r)
    }

    async fn get_runtime_upgrade(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::GetRuntimeUpgradeRequest>,
    ) -> Result<Response<pplx_space_sbx_mgr_client::proto::GetRuntimeUpgradeResponse>, Status> {
        // Read-only, but only the control plane drives runtime upgrades, so
        // it takes the authority a Wake carrying one does.
        record_sandbox_id(&tracing::Span::current(), &r.get_ref().sandbox_id);
        require_policy_mutation_authority(&r)?;
        fwd_sbx!(self, "GetRuntimeUpgrade", get_runtime_upgrade, r)
    }

    async fn abandon_runtime_upgrade(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::AbandonRuntimeUpgradeRequest>,
    ) -> Result<Response<pplx_space_sbx_mgr_client::proto::AbandonRuntimeUpgradeResponse>, Status>
    {
        // Only the control plane drives runtime upgrades, so it takes the
        // authority a Wake carrying one does.
        record_sandbox_id(&tracing::Span::current(), &r.get_ref().sandbox_id);
        require_policy_mutation_authority(&r)?;
        fwd_sbx!(self, "AbandonRuntimeUpgrade", abandon_runtime_upgrade, r)
    }

    async fn drain_node(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::DrainNodeRequest>,
    ) -> Result<Response<pplx_space_sbx_mgr_client::proto::DrainNodeResponse>, Status> {
        // Seals the node and evacuates it: only the control plane drains.
        require_node_drain_authority(&r, "DrainNode")?;
        // Node-wide, so it takes no sandbox's permit; it changes the node's
        // seal, so it is replayed only with proof it never reached
        // sandbox-manager.
        self.sbx_unary_with_handoff(
            "DrainNode",
            RpcReplaySafety::RequiresProof,
            r,
            |mut client, request| async move { client.drain_node(request).await },
        )
        .await
    }

    async fn preview_drain_node(
        &self,
        r: Request<pplx_space_sbx_mgr_client::proto::PreviewDrainNodeRequest>,
    ) -> Result<Response<pplx_space_sbx_mgr_client::proto::PreviewDrainNodeResponse>, Status> {
        // Changes nothing, but answers what a drain would find on the whole
        // node, so it takes the drain's authority. Node-wide, so it takes no
        // sandbox's permit; it only reads, so it replays as a read.
        require_node_drain_authority(&r, "PreviewDrainNode")?;
        fwd_sbx_read!(self, "PreviewDrainNode", preview_drain_node, r)
    }
}

#[cfg(test)]
mod tests;
