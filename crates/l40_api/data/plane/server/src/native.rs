use super::*;
use crate::metrics::{
    RouteIdentityRefreshOutcome, RouteIdentityRefreshProtocol, ServiceRouteSurface,
    ServiceRouteTransport,
};
use crate::runtime_route::{is_refreshable_route_identity_rejection, refresh_dimension_label};

mod auth;
mod protocol;
mod proxy;
mod sse;
mod streams;
mod websocket;

const NATIVE_ROUTE_CACHE_SWEEP_INTERVAL: Duration = Duration::from_secs(60);
const NATIVE_ROUTE_CACHE_SWEEP_MAX_ENTRIES: usize = 16 * 1024;

pub(super) use auth::*;
pub(super) use protocol::*;
pub(super) use proxy::*;
pub(super) use sse::*;
pub(super) use streams::*;
pub(super) use websocket::*;

pub(super) async fn resolve_session_route(
    state: &DataPlaneState,
    session_id: DataPlaneSessionId,
    token: &str,
) -> Result<AttachedSession, RouteResolutionError> {
    resolve_session_route_with_cache(state, session_id, token, true).await
}

/// The attach's reading of the cluster's refusal to resolve a session route.
pub(super) fn route_resolution_error(status: &tonic::Status) -> RouteResolutionError {
    match status.code() {
        tonic::Code::Unauthenticated => RouteResolutionError::Unauthenticated,
        tonic::Code::PermissionDenied => RouteResolutionError::Forbidden,
        tonic::Code::NotFound => RouteResolutionError::SessionNotFound,
        tonic::Code::FailedPrecondition
            if let Some(at_rest) = pplx_space_sandbox_grpc::session_route_at_rest(status) =>
        {
            RouteResolutionError::SessionAtRest(at_rest)
        }
        tonic::Code::FailedPrecondition => RouteResolutionError::SessionNotReady(
            pplx_space_sandbox_grpc::session_route_not_ready(status),
        ),
        // ClusterApi routes no session to a sandbox that is restoring, and
        // marks that refusal: the restore is the wake on its way.
        tonic::Code::Unavailable
            if pplx_space_rpc_status_protocol::SandboxServiceRouteNotReady::from_status(status)
                .is_some() =>
        {
            RouteResolutionError::SessionNotReady(pplx_space_sandbox_grpc::session_route_not_ready(
                status,
            ))
        }
        _ => RouteResolutionError::ResolutionFailed,
    }
}

/// How often an attach looks again for a route its sandbox does not have yet.
const SESSION_NOT_READY_POLL: Duration = Duration::from_millis(500);

/// How long an events attach waits for a route its sandbox is on its way to.
///
/// The wake `createCommand` queues for a sandbox at rest runs behind the
/// sandbox's earlier lifecycle operations and the organization's lifecycle
/// limits, so when many sandboxes wake at once the last ones are placed tens
/// of seconds after their commands were created. The wait stays under the
/// 60 s idle timeout common to HTTP proxies, so a client behind one gets the
/// attach's own answer rather than the proxy's.
const ATTACH_ROUTE_WAIT: Duration = Duration::from_secs(45);

/// [`resolve_session_route`] for a client attach, which waits up to `wait`
/// ([`attach_route_wait`]) while the session's sandbox has no route but is
/// about to: it is placing, waking or restoring, as after the wake
/// `createCommand` starts for a sandbox at rest.
pub(super) async fn resolve_attach_route(
    state: &DataPlaneState,
    session_id: DataPlaneSessionId,
    token: &str,
    wait: Duration,
    proof: Option<&[u8]>,
) -> Result<AttachedSession, RouteResolutionError> {
    retry_not_ready_until(tokio::time::Instant::now() + wait, || {
        resolve_with_subject(state, session_id, token, proof.is_none(), proof)
    })
    .await
}

/// The least an attach waits for its route, whatever it asks for: long
/// enough for one route resolve to answer.
const MIN_ATTACH_ROUTE_WAIT: Duration = Duration::from_secs(1);

/// How long an attach waits for its route: what it asked for with
/// `Prefer: wait=<seconds>` ([RFC 7240]), between [`MIN_ATTACH_ROUTE_WAIT`]
/// and [`ATTACH_ROUTE_WAIT`], and [`ATTACH_ROUTE_WAIT`] when it asked for
/// nothing it could have. A caller
/// that has a better answer than a long wait, as `createCommand` has in the
/// command handle, asks for a short one; asking for less never costs another
/// caller anything.
///
/// [RFC 7240]: https://www.rfc-editor.org/rfc/rfc7240#section-4.3
pub(super) fn attach_route_wait(headers: &HeaderMap) -> Duration {
    headers
        .get_all(axum::http::header::HeaderName::from_static("prefer"))
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .filter_map(|preference| {
            let preference = preference.split(';').next()?.trim();
            let (name, value) = preference.split_once('=')?;
            name.trim()
                .eq_ignore_ascii_case("wait")
                .then(|| value.trim().trim_matches('"').parse::<u64>().ok())
                .flatten()
        })
        .next()
        .map_or(ATTACH_ROUTE_WAIT, |seconds| {
            Duration::from_secs(seconds).clamp(MIN_ATTACH_ROUTE_WAIT, ATTACH_ROUTE_WAIT)
        })
}

/// Resolve until the route is anything but not ready, or until `deadline`.
/// A resolve still running at the deadline, such as one ClusterApi holds on
/// a restore, ends there as not ready: the attach answers by its deadline,
/// with the last reason the resolver gave. An attach that ends not ready or
/// at rest is logged with the sandbox and the reason the resolver named.
pub(super) async fn retry_not_ready_until<T, F, Fut>(
    deadline: tokio::time::Instant,
    mut resolve: F,
) -> Result<T, RouteResolutionError>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, RouteResolutionError>>,
{
    let mut last = pplx_space_sandbox_grpc::SessionRouteNotReady::default();
    let result = loop {
        match tokio::time::timeout_at(deadline, resolve()).await {
            Err(_) => break Err(RouteResolutionError::SessionNotReady(last)),
            Ok(Err(RouteResolutionError::SessionNotReady(not_ready)))
                if tokio::time::Instant::now() + SESSION_NOT_READY_POLL < deadline =>
            {
                last = not_ready;
                tokio::time::sleep(SESSION_NOT_READY_POLL).await;
            }
            Ok(result) => break result,
        }
    };
    match &result {
        Err(RouteResolutionError::SessionNotReady(not_ready)) => tracing::info!(
            sandbox_id = ?not_ready.sandbox_id,
            reason = not_ready.reason.map(|reason| reason.as_str()),
            "session route still not ready at the attach deadline"
        ),
        Err(RouteResolutionError::SessionAtRest(at_rest)) => tracing::info!(
            sandbox_id = ?at_rest.sandbox_id,
            state = at_rest.state.map(|state| state.as_str()),
            "session route at rest: nothing is bringing its sandbox up"
        ),
        _ => {}
    }
    result
}

async fn resolve_session_route_with_cache(
    state: &DataPlaneState,
    session_id: DataPlaneSessionId,
    token: &str,
    use_cache: bool,
) -> Result<AttachedSession, RouteResolutionError> {
    resolve_with_subject(state, session_id, token, use_cache, None).await
}

async fn resolve_with_subject(
    state: &DataPlaneState,
    session_id: DataPlaneSessionId,
    token: &str,
    use_cache: bool,
    proof: Option<&[u8]>,
) -> Result<AttachedSession, RouteResolutionError> {
    sweep_expired_native_routes(state);
    let token_sha256 = token_sha256(token);
    let required_scope = session_id.kind().connect_scope().as_str().to_string();
    let cache_key = native_route_cache_key(session_id, &token_sha256, &required_scope);
    let kind = session_id.kind().as_str();
    let cache_lookup = state.route_cache.lookup_native(&cache_key);
    crate::metrics::route_cache_lookup("native", kind, cache_lookup.result_label());
    if let RouteCacheLookup::Hit(attached) = cache_lookup
        && use_cache
        && proof.is_none()
        && !space_api_route_token_needs_refresh(&attached.space_api_route_token)
    {
        state.revocation_cache.remember_cached_active(
            session_id,
            attached.revocation_epoch,
            attached.org_id,
            attached.org_revocation_epoch,
        );
        return Ok(attached);
    }

    let (read, response) = resolve_data_plane_session_route(
        state,
        session_id,
        ResolveDataPlaneSessionRouteRequest {
            guarded_subject: proof.map(<[u8]>::to_vec),
            session_id: session_id.to_string(),
            protocol_session_id: protocol_session_id(session_id),
            token_sha256: Some(token_sha256),
            required_scope: Some(required_scope),
            requested_transport: Some(native_requested_transport(session_id.kind()) as i32),
        },
    )
    .await
    .map_err(|status| route_resolution_error(&status))?;

    let mut attached = attached_session_from_route_response(
        response,
        session_id,
        state.route_cache.next_cache_epoch(),
    )
    .map_err(|_| RouteResolutionError::RouteStateInvalid)?;
    state.revocation_cache.remember_active(
        session_id,
        attached.revocation_epoch,
        attached.org_id,
        attached.org_revocation_epoch,
        read,
    );
    if proof.is_some() || attached.dispatch_reference().is_some() {
        return Ok(attached);
    }
    attached.cache_key = Some(cache_key.clone());
    state
        .route_cache
        .remember_native(cache_key, attached.clone(), state.route_cache_ttl);
    Ok(attached)
}

/// Whether the route cache would still hand this exact session route to a new
/// request without asking ClusterApi.
///
/// A port or protocol session's ClusterApi resolve also repeats its node-port
/// setup, so the session proxy skips the post-open resolve while this holds, on
/// the same terms as [`crate::runtime_route::ecw_route_still_cached`].
fn native_route_still_cached(state: &DataPlaneState, attached: &AttachedSession) -> bool {
    attached
        .cache_key
        .as_deref()
        .is_some_and(|key| state.route_cache.lookup_native(key).still_serves(attached))
}

/// Resolve the authoritative session route after a rejection or a worker going
/// away, replacing a still-live stale cache entry without renewing its auth.
///
/// Without the conditional replacement, the cache keeps handing later attaches
/// the same route token the endpoint just refused until the authenticated slot
/// expires.
///
/// Concurrent callers serialize on one refresh slot and reuse whatever
/// different identity the winner installed. A refreshed route replaces only a
/// still-live authenticated cache slot and preserves that slot's original
/// expiry, because the internal resolve does not revalidate the client token.
pub(super) async fn refresh_session_route(
    state: &DataPlaneState,
    stale: &AttachedSession,
) -> Result<AttachedSession, StreamBridgeError> {
    refresh_session_route_until(
        state,
        stale,
        tokio::time::Instant::now() + state.attach_deadline,
    )
    .await
}

async fn refresh_session_route_until(
    state: &DataPlaneState,
    stale: &AttachedSession,
    deadline: tokio::time::Instant,
) -> Result<AttachedSession, StreamBridgeError> {
    let session_id = stale.session_id;
    if let Some(dispatch) = stale.dispatch_reference() {
        let fresh =
            tokio::time::timeout_at(deadline, resolve_session_route_internal(state, session_id))
                .await
                .map_err(|_| native_route_refresh_timeout())??;
        if fresh.backend_process_id.is_none()
            || fresh.sandbox_id != stale.sandbox_id
            || fresh.org_id != stale.org_id
            || fresh.revocation_epoch != stale.revocation_epoch
            || fresh.dispatch_reference() != Some(dispatch)
        {
            return Err(StreamBridgeError::ClusterStatus(
                tonic::Status::permission_denied("guarded binding changed"),
            ));
        }
        return Ok(fresh);
    }
    let cache_key = stale.cache_key.clone();
    let slot_key = native_route_cache_prefix(session_id);
    let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
    let _slot = tokio::time::timeout(remaining, state.route_cache.acquire_refresh_slot(&slot_key))
        .await
        .map_err(|_| native_route_refresh_timeout())?;
    {
        // Someone may have refreshed this session while we waited for the slot.
        if let Some(current) = state
            .route_cache
            .newer_native_session(session_id, stale.route_identity())
        {
            let mut current = current;
            state
                .route_cache
                .remember_native_latest_route(current.clone(), state.route_cache_ttl);
            if let Some(cache_key) = cache_key.clone() {
                current.cache_key = Some(cache_key.clone());
                state.route_cache.replace_native_route_if_live(
                    &cache_key,
                    stale.route_identity(),
                    current.clone(),
                );
            }
            Ok(current)
        } else {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            match tokio::time::timeout(remaining, resolve_session_route_internal(state, session_id))
                .await
                .map_err(|_| native_route_refresh_timeout())?
            {
                Ok(mut refreshed) => {
                    state
                        .route_cache
                        .remember_native_latest_route(refreshed.clone(), state.route_cache_ttl);
                    if let Some(cache_key) = cache_key {
                        refreshed.cache_key = Some(cache_key.clone());
                        state.route_cache.replace_native_route_if_live(
                            &cache_key,
                            stale.route_identity(),
                            refreshed.clone(),
                        );
                    }
                    Ok(refreshed)
                }
                Err(error) => Err(error),
            }
        }
    }
}

fn sweep_expired_native_routes(state: &DataPlaneState) {
    if state
        .route_cache
        .sweep_expired_native_throttled(
            NATIVE_ROUTE_CACHE_SWEEP_INTERVAL,
            NATIVE_ROUTE_CACHE_SWEEP_MAX_ENTRIES,
        )
        .is_some()
    {
        crate::metrics::route_cache_entries(
            crate::metrics::RouteCacheKind::Native,
            state.route_cache.native_len(),
        );
        crate::metrics::route_cache_entries(
            crate::metrics::RouteCacheKind::NativeLatest,
            state.route_cache.native_latest_len(),
        );
    }
}

pub(super) fn native_service_port_ingress_open_error(
    error: ServicePortIngressOpenError,
) -> StreamBridgeError {
    record_service_port_ingress_open(ServicePortIngressOpenResult::Error, error.reason);
    if let Some(status) = error.transport_status {
        StreamBridgeError::BackendStatus(status)
    } else {
        tracing::debug!(error = ?error.error, "failed to open native service ingress");
        StreamBridgeError::RouteState("service_ingress_unavailable")
    }
}

/// The proxy's answer when the session's service ingress could not be opened.
/// Only a guest that refused the connection, as when its app isn't listening
/// right after a wake, counts as sandbox traffic, as it does for ECW. Every
/// other open failure (the backend channel, a node without the RPC, a node
/// transport error) happened on the platform side and keeps the node
/// attribution, as does a failure after the open: a successful open does not
/// show that the node's ingress stream stayed healthy. The client sees the
/// same 502 either way.
pub(super) fn native_proxy_ingress_open_error(
    attached: &AttachedSession,
    error: ServicePortIngressOpenError,
) -> ProxyError {
    let ServicePortIngressOpenError {
        error: _,
        reason,
        transport_status,
    } = error;
    tracing::info!(
        session_id = %attached.session_id,
        sandbox_id = %attached.sandbox_id,
        port = attached.target_port,
        http_status = StatusCode::BAD_GATEWAY.as_u16(),
        grpc_code = ?transport_status.as_ref().map(tonic::Status::code),
        %reason,
        "failed to open native port session service ingress",
    );
    match reason {
        ServicePortIngressOpenReason::GuestConnectionRefused => {
            ProxyError::SandboxServiceUnreachable
        }
        ServicePortIngressOpenReason::Ok
        | ServicePortIngressOpenReason::MissingRouteToken
        | ServicePortIngressOpenReason::Unsupported
        | ServicePortIngressOpenReason::OpenError => {
            ProxyError::Upstream("session service is not reachable")
        }
    }
}

fn native_route_refresh_timeout() -> StreamBridgeError {
    StreamBridgeError::ClusterStatus(tonic::Status::deadline_exceeded(
        "native route refresh deadline exceeded",
    ))
}

pub(super) async fn native_route_call<T, Call, Fut>(
    state: &DataPlaneState,
    attached: &mut AttachedSession,
    call: Call,
) -> Result<T, StreamBridgeError>
where
    Call: Fn(AttachedSession) -> Fut,
    Fut: Future<Output = Result<T, StreamBridgeError>>,
{
    let mut refresh_dimension = None;
    let deadline = tokio::time::Instant::now() + state.attach_deadline;
    loop {
        match call(attached.clone()).await {
            Ok(value) => {
                if let Some(dimension) = refresh_dimension {
                    crate::metrics::route_identity_refresh(
                        RouteIdentityRefreshProtocol::Native,
                        dimension,
                        RouteIdentityRefreshOutcome::Succeeded,
                    );
                }
                return Ok(value);
            }
            Err(StreamBridgeError::BackendStatus(status))
                if refresh_dimension.is_none()
                    && is_refreshable_route_identity_rejection(&status) =>
            {
                let dimension = refresh_dimension_label(&status);
                match refresh_session_route_until(state, attached, deadline).await {
                    Ok(refreshed) => {
                        *attached = refreshed;
                        refresh_dimension = Some(dimension);
                    }
                    Err(error) => {
                        crate::metrics::route_identity_refresh(
                            RouteIdentityRefreshProtocol::Native,
                            dimension,
                            RouteIdentityRefreshOutcome::ResolveFailed,
                        );
                        return Err(error);
                    }
                }
            }
            Err(error) => {
                if let Some(dimension) = refresh_dimension {
                    crate::metrics::route_identity_refresh(
                        RouteIdentityRefreshProtocol::Native,
                        dimension,
                        RouteIdentityRefreshOutcome::RetryFailed,
                    );
                }
                return Err(error);
            }
        }
    }
}

async fn refresh_native_stream_route(
    state: &DataPlaneState,
    attached: &AttachedSession,
    status: &tonic::Status,
) -> Result<(AttachedSession, Option<&'static str>), StreamBridgeError> {
    let dimension =
        is_refreshable_route_identity_rejection(status).then(|| refresh_dimension_label(status));
    match refresh_session_route(state, attached).await {
        Ok(refreshed) => Ok((refreshed, dimension)),
        Err(error) => {
            if let Some(dimension) = dimension {
                crate::metrics::route_identity_refresh(
                    RouteIdentityRefreshProtocol::Native,
                    dimension,
                    RouteIdentityRefreshOutcome::ResolveFailed,
                );
            }
            Err(error)
        }
    }
}

fn finish_native_stream_refresh<T>(
    dimension: Option<&'static str>,
    result: Result<T, StreamBridgeError>,
) -> Result<T, StreamBridgeError> {
    match result {
        Ok(value) => {
            if let Some(dimension) = dimension {
                crate::metrics::route_identity_refresh(
                    RouteIdentityRefreshProtocol::Native,
                    dimension,
                    RouteIdentityRefreshOutcome::Succeeded,
                );
            }
            Ok(value)
        }
        Err(error) => Err(native_stream_refresh_failed(dimension, error)),
    }
}

fn native_stream_refresh_failed(
    dimension: Option<&'static str>,
    error: StreamBridgeError,
) -> StreamBridgeError {
    if let Some(dimension) = dimension {
        crate::metrics::route_identity_refresh(
            RouteIdentityRefreshProtocol::Native,
            dimension,
            RouteIdentityRefreshOutcome::RetryFailed,
        );
    }
    error
}

async fn native_node_api_unary<Msg, Resp, Call, Fut>(
    state: &DataPlaneState,
    attached: &mut AttachedSession,
    message: Msg,
    call: Call,
) -> Result<Resp, StreamBridgeError>
where
    Msg: Clone,
    Call: Fn(WorkerApiClient<GrpcClientTrace<Channel>>, tonic::Request<Msg>) -> Fut + Clone,
    Fut: Future<Output = Result<tonic::Response<Resp>, tonic::Status>>,
{
    let call_state = state.clone();
    let refresh_state = state.clone();
    native_route_call(&refresh_state, attached, move |route| {
        let message = message.clone();
        let state = call_state.clone();
        let call = call.clone();
        async move {
            let channel = state
                .backend_channels
                .channel(&route.backend_endpoint, route.session_id)
                .await?;
            let client = WorkerApiClient::new(wrap_grpc_client_channel(channel));
            let request = node_api_request_with_route_token_state(
                message,
                route.space_api_route_token.as_ref(),
            )?;
            call(client, request)
                .await
                .map(|response| response.into_inner())
                .map_err(StreamBridgeError::BackendStatus)
        }
    })
    .await
}

pub(super) async fn resolve_session_route_internal(
    state: &DataPlaneState,
    session_id: DataPlaneSessionId,
) -> Result<AttachedSession, StreamBridgeError> {
    let (read, response) = resolve_data_plane_session_route(
        state,
        session_id,
        ResolveDataPlaneSessionRouteRequest {
            guarded_subject: None,
            session_id: session_id.to_string(),
            protocol_session_id: protocol_session_id(session_id),
            token_sha256: None,
            required_scope: None,
            requested_transport: Some(native_requested_transport(session_id.kind()) as i32),
        },
    )
    .await
    .map_err(StreamBridgeError::ClusterStatus)?;

    let attached = attached_session_from_route_response(
        response,
        session_id,
        state.route_cache.next_cache_epoch(),
    )?;
    state.revocation_cache.remember_active(
        session_id,
        attached.revocation_epoch,
        attached.org_id,
        attached.org_revocation_epoch,
        read,
    );
    Ok(attached)
}

/// Ask ClusterApi for a session's route, sending the request again while this
/// client's transport to it fails ([`crate::cluster_api_retry`]). The
/// revocation read is dated from the attempt that answered.
async fn resolve_data_plane_session_route(
    state: &DataPlaneState,
    session_id: DataPlaneSessionId,
    message: ResolveDataPlaneSessionRouteRequest,
) -> Result<(RevocationRead, ResolveDataPlaneSessionRouteResponse), tonic::Status> {
    let client = state.cluster_api.for_session(&session_id);
    crate::cluster_api_retry::retry_cluster_api_transport(
        "resolve_data_plane_session_route",
        tokio::time::Instant::now() + crate::cluster_api_retry::CLUSTER_API_TRANSPORT_RETRY_WINDOW,
        |mark| {
            let mut client = client.clone();
            let mut request = tonic::Request::new(message.clone());
            mark.mark(&mut request);
            let read = start_revocation_read(state);
            async move {
                let response = client.resolve_data_plane_session_route(request).await?;
                Ok((read, response.into_inner()))
            }
        },
    )
    .await
}

pub(super) fn attached_session_from_route_response(
    response: ResolveDataPlaneSessionRouteResponse,
    session_id: DataPlaneSessionId,
    cache_epoch: u64,
) -> Result<AttachedSession, StreamBridgeError> {
    let kind = response
        .kind
        .parse::<SessionKind>()
        .map_err(|_| StreamBridgeError::RouteState("invalid_session_kind"))?;
    if kind != session_id.kind() {
        return Err(StreamBridgeError::RouteState("session_kind_mismatch"));
    }
    let backend = response
        .backend
        .ok_or(StreamBridgeError::RouteState("route_backend_missing"))?;
    let revocation = response
        .revocation
        .as_ref()
        .ok_or(StreamBridgeError::RouteState("revocation_missing"))?;
    if !revocation_state_is_active(revocation) {
        return Err(StreamBridgeError::RouteState("session_revoked"));
    }
    Ok(AttachedSession {
        cache_epoch,
        cache_key: None,
        session_id,
        sandbox_id: response
            .sandbox_id
            .parse()
            .map_err(|_| StreamBridgeError::RouteState("invalid_sandbox_id"))?,
        org_id: response
            .org_id
            .parse()
            .map_err(|_| StreamBridgeError::RouteState("invalid_org_id"))?,
        kind,
        route_generation: response.route_generation,
        current_node_id: response
            .current_node_id
            .parse()
            .map_err(|_| StreamBridgeError::RouteState("invalid_current_node_id"))?,
        backend_endpoint: backend
            .endpoint
            .parse()
            .map_err(|_| StreamBridgeError::RouteState("invalid_backend_endpoint"))?,
        target_port: response.target_port,
        target_protocol: response
            .target_protocol
            .map(|protocol| protocol.parse())
            .transpose()
            .map_err(|_| StreamBridgeError::RouteState("invalid_target_protocol"))?,
        adapter_state_json: response.adapter_state_json,
        backend_process_id: response
            .backend_process_id
            .map(|process_id| process_id.parse())
            .transpose()
            .map_err(|_| StreamBridgeError::RouteState("invalid_backend_process_id"))?,
        space_api_route_token: response.space_api_route_token.and_then(|token| {
            parse_proto_space_api_route_token(
                SpaceApiRouteTokenRouteSource::DataPlaneSession,
                token,
            )
        }),
        revocation_epoch: revocation.epoch,
        org_revocation_epoch: revocation.org_epoch,
    })
}

pub(super) fn native_requested_transport(kind: SessionKind) -> SandboxServiceRouteTransport {
    if matches!(kind, SessionKind::Port | SessionKind::Protocol) {
        SandboxServiceRouteTransport::ServicePortIngress
    } else {
        SandboxServiceRouteTransport::Direct
    }
}

pub(super) fn protocol_session_id(session_id: DataPlaneSessionId) -> Option<String> {
    match session_id {
        DataPlaneSessionId::Protocol(id) => Some(id.to_string()),
        _ => None,
    }
}

pub(super) fn revocation_state_is_active(revocation: &DataPlaneRevocationState) -> bool {
    revocation.status == DataPlaneRevocationStatus::Active as i32
}

/// Path parameters shared by the bare proxy route and its `{*path}` subpath
/// mount.
///
/// The subpath mount captures two parameters, so a scalar `Path<String>`
/// extractor rejects every subpath request with axum's 500
/// `WrongNumberOfParameters` before the handler runs. Naming the field lets
/// both routes deserialize; the proxied tail is read from the request URI.
#[derive(Debug, Deserialize)]
pub(super) struct ProxySessionPath {
    pub(super) session_id: String,
}

pub(super) async fn proxy_session(
    State(state): State<DataPlaneState>,
    Path(ProxySessionPath { session_id }): Path<ProxySessionPath>,
    mut request: Request<Body>,
) -> Result<Response, ProxyError> {
    reject_query_tokens(request.uri().query())?;
    let session_id = session_id
        .parse::<DataPlaneSessionId>()
        .map_err(|_| ProxyError::BadRequest("invalid session id"))?;
    let (token, token_source) = token_from_headers_with_source(request.headers())
        .map_err(|MalformedToken| ProxyError::Unauthorized(INVALID_TOKEN_MESSAGE))?
        .ok_or(ProxyError::Unauthorized("data-plane token is required"))?;
    let upgrading = is_upgrade_request(request.headers());
    if upgrading && state.drain_started.is_cancelled() {
        return Ok(native_draining_response(session_id.kind().as_str()));
    }
    // An upgraded proxy checks the same session verdict as a WebSocket attach.
    let revocation = upgrading.then(|| state.revocation_cache.hold(session_id));
    let mut preparation = crate::metrics::IngressPreparationObservation::default();
    let mut waiter = pplx_space_ingress_admission::IngressPreparationPermit::acquire(None)
        .map_err(|_| ProxyError::Upstream("ingress preparation capacity exhausted"))?;
    let deadline =
        tokio::time::Instant::now() + pplx_space_ingress_admission::preparation_timeout();
    let mut attached =
        tokio::time::timeout_at(deadline, resolve_session_route(&state, session_id, &token))
            .await
            .map_err(|_| ProxyError::Upstream("ingress preparation timed out"))?
            .map_err(ProxyError::Route)?;
    waiter
        .bind_sandbox(attached.sandbox_id)
        .map_err(|_| ProxyError::Upstream("sandbox ingress capacity exhausted"))?;
    match attached.kind {
        SessionKind::Port | SessionKind::Protocol => {}
        SessionKind::Terminal | SessionKind::Process | SessionKind::FileWatch => {
            return Err(ProxyError::BadRequest(
                "session kind does not support proxy",
            ));
        }
    }

    let cdp_proxy_base = CdpProxyBase::from_headers(request.headers(), session_id);
    rewrite_proxy_request_for_ingress(&mut request, session_id, token_source)?;
    let kind = attached.kind.as_str();
    let upgrade_stream_permit = if upgrading {
        // Again after the route lookup: SIGTERM may have landed while it ran.
        if state.drain_started.is_cancelled() {
            return Ok(native_draining_response(kind));
        }
        match state.attached_streams.try_acquire_attached(&attached) {
            Ok(permit) => Some(permit),
            Err(limit) => {
                crate::metrics::attach(kind, limit.metric_label());
                return Ok(too_many_attached_streams_response(limit));
            }
        }
    } else {
        None
    };
    let proxied_path = request.uri().path().to_string();
    let downstream_upgrade = if upgrade_stream_permit.is_some() {
        Some(hyper::upgrade::on(&mut request))
    } else {
        None
    };

    crate::metrics::service_route_transport(
        ServiceRouteSurface::Native,
        ServiceRouteTransport::ServicePortIngress,
    );
    let prepared = before_stream_deadline(
        &state.stream_shutdown_token,
        tokio::time::timeout_at(deadline, async {
            for attempt in 0..2 {
                match native_service_port_ingress_io(&state, &attached).await {
                    Ok(io) => {
                        // Renew authorization after a potentially long implicit wake,
                        // before the first application byte is sent, unless the open
                        // finished while the cache still serves this route.
                        if native_route_still_cached(&state, &attached) {
                            return Ok(io);
                        }
                        let fresh =
                            resolve_session_route_with_cache(&state, session_id, &token, false)
                                .await
                                .map_err(ProxyError::Route)?;
                        if fresh.route_identity() == attached.route_identity() {
                            return Ok(io);
                        }
                        attached = fresh;
                    }
                    Err(error) => {
                        let retryable = error
                            .transport_status
                            .as_ref()
                            .is_some_and(crate::runtime_route::retryable_ingress_attachment);
                        if attempt == 1 || !retryable {
                            return Err(native_proxy_ingress_open_error(&attached, error));
                        }
                        attached =
                            resolve_session_route_with_cache(&state, session_id, &token, false)
                                .await
                                .map_err(ProxyError::Route)?;
                    }
                }
            }
            Err(ProxyError::Upstream(
                "session route changed during attachment",
            ))
        }),
    )
    .await;
    let Some(prepared) = prepared else {
        // Only an upgrade is a stream; a plain request is answered as
        // draining without counting as a refused attach.
        return Ok(if upgrade_stream_permit.is_some() {
            native_draining_response(kind)
        } else {
            native_draining_error()
        });
    };
    let mut ingress_io =
        prepared.map_err(|_| ProxyError::Upstream("ingress preparation timed out"))??;
    drop(waiter);
    preparation.ready();
    drop(preparation);
    let completion = ingress_io.take_completion();
    if upgrade_stream_permit.is_some() {
        ingress_io.track_transport_progress();
    }
    let request = request.map(|body| completion.body(body));
    let (mut sender, connection) =
        http1::handshake(TokioIo::new(ingress_io))
            .await
            .map_err(|error| {
                state.route_cache.forget_native_session(session_id);
                tracing::info!(
                    %session_id,
                    sandbox_id = %attached.sandbox_id,
                    port = attached.target_port,
                    http_status = StatusCode::BAD_GATEWAY.as_u16(),
                    %error,
                    "failed to open native service ingress HTTP connection",
                );
                ProxyError::Upstream("session service is not reachable")
            })?;
    let connection_tasks = state.upgrade_tasks.clone();
    connection_tasks.spawn(async move {
        if let Err(error) = connection.with_upgrades().await {
            tracing::debug!(%error, "native service ingress HTTP connection ended with error");
        }
    });
    let mut response = sender.send_request(request).await.map_err(|error| {
        state.route_cache.forget_native_session(session_id);
        tracing::info!(
            %session_id,
            sandbox_id = %attached.sandbox_id,
            port = attached.target_port,
            http_status = StatusCode::BAD_GATEWAY.as_u16(),
            %error,
            "failed to proxy public port session request",
        );
        ProxyError::Upstream("session service is not reachable")
    })?;
    let upstream_upgrade =
        if downstream_upgrade.is_some() && response.status() == StatusCode::SWITCHING_PROTOCOLS {
            Some(hyper::upgrade::on(&mut response))
        } else {
            None
        };

    if attached.kind == SessionKind::Protocol
        && upstream_upgrade.is_none()
        && is_cdp_discovery_path(&proxied_path)
        && response.status().is_success()
    {
        let response = rewrite_cdp_discovery_response(response, &cdp_proxy_base).await?;
        return Ok(response.map(|body| completion.body(body)));
    }

    record_native_proxied_response(response.status());
    mark_sandbox_service_response(&mut response);

    let response = response.map(|body| completion.body(Body::new(body)));
    if let (Some(downstream_upgrade), Some(upstream_upgrade), Some(stream_permit)) =
        (downstream_upgrade, upstream_upgrade, upgrade_stream_permit)
    {
        let shutdown_token = state.stream_shutdown_token.child_token();
        let upgrade_tasks = state.upgrade_tasks.clone();
        upgrade_tasks.spawn(async move {
            let _revocation = revocation;
            let _stream_permit = stream_permit;
            let _completion = completion;
            match proxy_upgraded_session_connection(
                state,
                session_id,
                kind,
                downstream_upgrade,
                upstream_upgrade,
                shutdown_token,
            )
            .await
            {
                Ok(close) => crate::metrics::stream_closed(kind, close.result_label()),
                Err(error) => {
                    crate::metrics::stream_closed(kind, "proxy_error");
                    tracing::debug!(%error, "public port session upgrade proxy ended with error");
                }
            }
        });
    }

    Ok(response.into_response())
}

pub(super) fn record_native_proxied_response(status: StatusCode) {
    crate::metrics::response(
        ResponseSurface::Native,
        ResponseOrigin::SandboxTraffic,
        ResponseKind::ProxiedStatus,
        status.as_u16(),
    );
    tracing::Span::current().record(
        "space.response_origin",
        ResponseOrigin::SandboxTraffic.as_str(),
    );
    tracing::Span::current().record("space.response_kind", ResponseKind::ProxiedStatus.as_str());
}

pub(super) fn attached_json(attached: &AttachedSession) -> String {
    server_frame_json(&attached_frame(attached))
}

pub(super) fn attached_frame(attached: &AttachedSession) -> DataPlaneServerFrame {
    DataPlaneServerFrame::Attached {
        session_id: attached.session_id,
        route_generation: attached.route_generation,
        current_node_id: attached.current_node_id.to_string(),
    }
}

pub(super) fn error_json(code: DataPlaneErrorCode) -> String {
    server_frame_json(&DataPlaneServerFrame::Error {
        message: code.as_str().to_string(),
        code,
        retryable: false,
        details: Vec::new(),
    })
}

/// The WebSocket frame for a failed route lookup. A route that is not ready
/// yet, as while a wake places the sandbox, is retryable here as it is on SSE.
pub(super) fn route_resolution_error_json(error: RouteResolutionError) -> String {
    if let RouteResolutionError::SessionAtRest(at_rest) = error {
        return server_frame_json(&SandboxNotRunning::at_rest(at_rest).frame());
    }
    let code = error.frame_code();
    server_frame_json(&DataPlaneServerFrame::Error {
        message: code.as_str().to_string(),
        code,
        retryable: matches!(error, RouteResolutionError::SessionNotReady(_)),
        details: Vec::new(),
    })
}

pub(super) fn server_frame_json(frame: &DataPlaneServerFrame) -> String {
    serde_json::to_string(frame)
        .unwrap_or_else(|_| "{\"type\":\"error\",\"code\":\"internal\"}".to_string())
}

pub(super) fn sse_event_from_frame(frame: &DataPlaneServerFrame, id: Option<u64>) -> Event {
    let mut event = Event::default()
        .event(server_frame_event_name(frame))
        .data(server_frame_json(frame));
    if let Some(id) = id {
        event = event.id(id.to_string());
    }
    event
}

pub(super) fn server_frame_event_name(frame: &DataPlaneServerFrame) -> &'static str {
    match frame {
        DataPlaneServerFrame::Attached { .. } => "attached",
        DataPlaneServerFrame::ProcessStarted { .. } => "process_started",
        DataPlaneServerFrame::Stdout { .. } => "stdout",
        DataPlaneServerFrame::Stderr { .. } => "stderr",
        DataPlaneServerFrame::InputAccepted { .. } => "input_accepted",
        DataPlaneServerFrame::ControlAccepted { .. } => "control_accepted",
        DataPlaneServerFrame::ProcessExited { .. } => "process_exited",
        DataPlaneServerFrame::FileEvent { .. } => "file_event",
        DataPlaneServerFrame::BackendReconnecting { .. } => "backend_reconnecting",
        DataPlaneServerFrame::BackendReconnected { .. } => "backend_reconnected",
        DataPlaneServerFrame::ResyncRequired { .. } => "resync_required",
        DataPlaneServerFrame::Error { .. } => "error",
        DataPlaneServerFrame::Closed { .. } => "closed",
        DataPlaneServerFrame::Unknown => "unknown",
    }
}

pub(super) fn resync_required_frame(
    kind: &str,
    reason: DataPlaneResyncReason,
) -> DataPlaneServerFrame {
    crate::metrics::replay_miss(kind, reason.as_str());
    DataPlaneServerFrame::ResyncRequired { reason }
}

pub(super) async fn send_server_frame<S>(
    sink: &mut S,
    frame: &DataPlaneServerFrame,
) -> Result<(), ()>
where
    S: SinkExt<Message> + Unpin,
{
    sink.send(Message::Text(server_frame_json(frame).into()))
        .await
        .map_err(|_| ())
}

pub(super) fn revocation_check_interval(state: &DataPlaneState) -> tokio::time::Interval {
    let mut interval = tokio::time::interval_at(
        tokio::time::Instant::now() + state.revocation_check_interval,
        state.revocation_check_interval,
    );
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    interval
}

/// Whether an attached stream's session has been revoked, checked on each
/// revocation tick. The whole check, which can take an org read and then a
/// session read, gets one [`REVOCATION_CHECK_TIMEOUT`]; a check that outlives
/// it counts as one the cluster API could not answer.
///
/// A check the cluster API could not answer keeps the session's last
/// confirmed verdict while that verdict is young enough, so a brief cluster
/// API or database outage does not end every attached stream. Once it is not,
/// the error is returned and the stream fails closed: the first failed check
/// that finishes once the verdict is older than [`revocation_tolerance`] ends
/// it, at most the staleness bound ([`REVOCATION_MAX_STALENESS`]) after the
/// read that confirmed it. The verdict's age is its org entry's; see
/// [`RevocationCache::confirmed_active`]. Any other failure, such as a
/// malformed answer, fails closed at once, and so does a confirmed revocation.
pub(super) async fn session_is_revoked(
    state: &DataPlaneState,
    session_id: DataPlaneSessionId,
) -> Result<bool, StreamBridgeError> {
    let kind = session_id.kind().as_str();
    let checked = tokio::time::timeout(
        state.revocation_check_timeout,
        check_session_revocation(state, session_id),
    )
    .await
    .unwrap_or_else(|_| {
        crate::metrics::revocation_check(kind, "timeout");
        Err(StreamBridgeError::RevocationStatus(
            revocation_check_timed_out(),
        ))
    });
    match checked {
        Err(error) if keeps_last_verdict(state, session_id, &error) => {
            crate::metrics::revocation_check(kind, "kept_last_verdict");
            tracing::warn!(%error, "revocation check failed; keeping the last confirmed verdict");
            Ok(false)
        }
        result => result,
    }
}

/// Whether a failed check leaves the stream on the session's last confirmed
/// verdict rather than failing it closed.
fn keeps_last_verdict(
    state: &DataPlaneState,
    session_id: DataPlaneSessionId,
    error: &StreamBridgeError,
) -> bool {
    revocation_check_unavailable(error)
        && state
            .revocation_cache
            .confirmed_active(session_id, revocation_tolerance(state))
}

/// How old a confirmed verdict may be and still stand in for a failed check.
pub(super) fn revocation_tolerance(state: &DataPlaneState) -> Duration {
    revocation_tolerance_within(
        state.revocation_max_staleness,
        state.revocation_check_interval,
        state.revocation_check_timeout,
    )
}

/// The check that finds a verdict too old can start up to one interval after
/// the verdict became too old and take up to one check timeout, so both come
/// off the staleness bound and the stream ends within it.
pub(super) fn revocation_tolerance_within(
    max_staleness: Duration,
    check_interval: Duration,
    check_timeout: Duration,
) -> Duration {
    max_staleness
        .saturating_sub(check_interval)
        .saturating_sub(check_timeout)
}

/// A revocation read beginning now, whose answer stays fresh for just under
/// one check interval. A stream's checks are an interval apart, but each
/// starts a little late by a varying amount; with a full interval, a stream
/// alone in its org could start a check just before the refresh its own last
/// check set, and re-read the org only on every other check.
fn start_revocation_read(state: &DataPlaneState) -> RevocationRead {
    let interval = state.revocation_check_interval;
    RevocationRead::start(interval - interval / 10)
}

/// Whether a revocation check failed for want of a usable answer from the
/// cluster API: it was unreachable, overloaded or timed out, the call was
/// cancelled, or it failed in a way tonic reports as `Internal` or `Unknown`,
/// which includes an answer that could not be decoded at all. A refusal, or
/// an answer that decoded but could not be used, is not one.
fn revocation_check_unavailable(error: &StreamBridgeError) -> bool {
    matches!(
        error,
        StreamBridgeError::RevocationStatus(status)
            if matches!(
                status.code(),
                tonic::Code::Unavailable
                    | tonic::Code::DeadlineExceeded
                    | tonic::Code::Cancelled
                    | tonic::Code::ResourceExhausted
                    | tonic::Code::Internal
                    | tonic::Code::Unknown
            )
    )
}

async fn check_session_revocation(
    state: &DataPlaneState,
    session_id: DataPlaneSessionId,
) -> Result<bool, StreamBridgeError> {
    let kind = session_id.kind().as_str();
    match state
        .revocation_cache
        .probe(session_id, revocation_tolerance(state))
    {
        RevocationProbe::Fresh(active) => {
            crate::metrics::revocation_cache_probe(kind, "fresh");
            Ok(!active)
        }
        RevocationProbe::RefreshInFlight(active) => {
            crate::metrics::revocation_cache_probe(kind, "refresh_in_flight");
            Ok(!active)
        }
        RevocationProbe::RefreshSession => {
            crate::metrics::revocation_cache_probe(kind, "refresh");
            let read = start_revocation_read(state);
            let Some((org_id, revocation)) = fetch_session_revocation_state(state, session_id)
                .await
                .inspect_err(|error| {
                    crate::metrics::revocation_check(kind, revocation_check_error_label(error));
                })?
            else {
                crate::metrics::revocation_check(kind, "not_found");
                return Ok(true);
            };
            let active = revocation_state_is_active(&revocation);
            let result = if active { "active" } else { "revoked" };
            crate::metrics::revocation_check(kind, result);
            state
                .revocation_cache
                .remember(session_id, org_id, &revocation, read);
            Ok(!active)
        }
        RevocationProbe::RefreshOrg(refresh) => {
            crate::metrics::revocation_cache_probe(kind, "refresh");
            let read = start_revocation_read(state);
            let org_epoch = fetch_org_revocation_epoch(state, refresh.org_id)
                .await
                .inspect_err(|error| {
                    crate::metrics::revocation_check(kind, revocation_check_error_label(error));
                })?;
            state
                .revocation_cache
                .remember_org_epoch(refresh.org_id, org_epoch, read);
            if org_epoch <= refresh.cached_org_epoch {
                crate::metrics::revocation_check(kind, "org_epoch_unchanged");
                drop(refresh.guard);
                return Ok(!refresh.active);
            }
            crate::metrics::revocation_check(kind, "org_epoch_changed");
            drop(refresh.guard);
            let read = start_revocation_read(state);
            let Some((org_id, revocation)) = fetch_session_revocation_state(state, session_id)
                .await
                .inspect_err(|error| {
                    crate::metrics::revocation_check(kind, revocation_check_error_label(error));
                })?
            else {
                crate::metrics::revocation_check(kind, "not_found");
                return Ok(true);
            };
            let active = revocation_state_is_active(&revocation);
            let result = if active { "active" } else { "revoked" };
            crate::metrics::revocation_check(kind, result);
            state
                .revocation_cache
                .remember(session_id, org_id, &revocation, read);
            Ok(!active)
        }
    }
}

pub(super) async fn fetch_session_revocation_state(
    state: &DataPlaneState,
    session_id: DataPlaneSessionId,
) -> Result<Option<(OrgId, DataPlaneRevocationState)>, StreamBridgeError> {
    let mut client = state.cluster_api.for_session(&session_id);
    let response = match client
        .get_data_plane_session_revocation_state(GetDataPlaneSessionRevocationStateRequest {
            session_id: session_id.to_string(),
            protocol_session_id: protocol_session_id(session_id),
        })
        .await
    {
        Ok(response) => response.into_inner(),
        Err(status) if status.code() == tonic::Code::NotFound => return Ok(None),
        Err(status) => return Err(StreamBridgeError::RevocationStatus(status)),
    };
    let Some(revocation) = response.revocation else {
        return Err(StreamBridgeError::MissingRevocationState);
    };
    let org_id = response
        .org_id
        .parse()
        .map_err(|_| StreamBridgeError::RouteState("invalid_org_id"))?;
    Ok(Some((org_id, revocation)))
}

pub(super) async fn fetch_org_revocation_epoch(
    state: &DataPlaneState,
    org_id: OrgId,
) -> Result<u64, StreamBridgeError> {
    let mut client = state.cluster_api.for_org(&org_id);
    let response = client
        .get_data_plane_org_revocation_epoch(GetDataPlaneOrgRevocationEpochRequest {
            org_id: org_id.to_string(),
        })
        .await
        .map_err(StreamBridgeError::RevocationStatus)?
        .into_inner();
    Ok(response.epoch)
}

/// A revocation check that outlived its timeout, reported as the deadline
/// status the cluster API would have returned.
fn revocation_check_timed_out() -> tonic::Status {
    tonic::Status::deadline_exceeded("revocation check timed out")
}

pub(super) fn revocation_check_error_label(error: &StreamBridgeError) -> &'static str {
    match error {
        StreamBridgeError::MissingRevocationState => "missing_state",
        StreamBridgeError::RevocationStatus(_) => "status_error",
        _ => "internal_error",
    }
}

pub(super) async fn bind_session_process(
    state: &DataPlaneState,
    session_id: DataPlaneSessionId,
    process_id: &ProcessId,
) -> Result<(), StreamBridgeError> {
    let mut client = state.cluster_api.for_session(&session_id);
    client
        .bind_data_plane_session_process(BindDataPlaneSessionProcessRequest {
            session_id: session_id.to_string(),
            protocol_session_id: protocol_session_id(session_id),
            process_id: process_id.to_string(),
            // The stream records the exit when it observes it.
            records_exit: true,
        })
        .await
        .map_err(StreamBridgeError::ClusterStatus)?;
    // The route cached at attach time predates the binding and still says
    // `backend_process_id: None`. A client that reconnects inside the cache
    // TTL would otherwise take the start path and run the command a second
    // time before its bind is refused. Drop the entry so the next attach
    // re-resolves the bound route and connects to the existing process.
    state.route_cache.forget_native_session(session_id);
    Ok(())
}

/// Records that the process bound to the session exited, before the stream
/// reports it, so that a client reading the session once it has
/// `process_exited` finds it `closed`. Only the session's public state depends
/// on it, so the stream waits at most
/// [`DataPlaneState::process_exit_record_timeout`] for the first answer and
/// then reports the exit anyway. The record itself goes on in the
/// background: an attempt still unanswered keeps running, and one the
/// cluster API could not take for now is retried, so a slow or restarting
/// cluster API still closes the session. A refusal that retrying cannot
/// change, such as from a cluster API older than the call, is logged.
pub(super) async fn record_session_process_exited(
    state: &DataPlaneState,
    session_id: DataPlaneSessionId,
    process_id: &ProcessId,
) {
    let request = RecordDataPlaneSessionProcessExitedRequest {
        session_id: session_id.to_string(),
        protocol_session_id: protocol_session_id(session_id),
        process_id: process_id.to_string(),
    };
    let (first_answer, first_answered) = tokio::sync::oneshot::channel();
    let record_state = state.clone();
    state.upgrade_tasks.spawn(async move {
        let shutdown = record_state.stream_shutdown_token.clone();
        tokio::select! {
            () = record_process_exit(&record_state, session_id, request, first_answer) => {}
            () = shutdown.cancelled() => tracing::warn!(
                session_id = %session_id,
                "stopped recording a data-plane session's process exit at shutdown"
            ),
        }
    });
    if tokio::time::timeout(state.process_exit_record_timeout, first_answered)
        .await
        .is_err()
    {
        tracing::warn!(
            session_id = %session_id,
            timeout_ms = state.process_exit_record_timeout.as_millis() as u64,
            "reporting a process exit before the cluster API recorded it"
        );
    }
}

/// How many times a stream's exit record is sent before it is given up.
const PROCESS_EXIT_RECORD_ATTEMPTS: u32 = 4;

async fn record_process_exit(
    state: &DataPlaneState,
    session_id: DataPlaneSessionId,
    request: RecordDataPlaneSessionProcessExitedRequest,
    first_answer: tokio::sync::oneshot::Sender<()>,
) {
    let mut first_answer = Some(first_answer);
    let mut delay = state.process_exit_record_retry_delay;
    for attempt in 1..=PROCESS_EXIT_RECORD_ATTEMPTS {
        let result = state
            .cluster_api
            .for_session(&session_id)
            .record_data_plane_session_process_exited(request.clone())
            .await;
        if let Some(answer) = first_answer.take() {
            let _ = answer.send(());
        }
        let Err(status) = result else {
            return;
        };
        // The record is idempotent, so a refusal that may be temporary is
        // worth repeating: the cluster API answers Internal when its database
        // write fails.
        let retryable = matches!(
            status.code(),
            tonic::Code::Unavailable
                | tonic::Code::DeadlineExceeded
                | tonic::Code::ResourceExhausted
                | tonic::Code::Aborted
                | tonic::Code::Internal
        );
        if !retryable || attempt == PROCESS_EXIT_RECORD_ATTEMPTS {
            tracing::warn!(
                session_id = %session_id,
                code = ?status.code(),
                message = status.message(),
                attempt,
                "failed to record a data-plane session's process exit"
            );
            return;
        }
        tracing::debug!(
            session_id = %session_id,
            code = ?status.code(),
            attempt,
            "retrying a data-plane session's process exit record"
        );
        tokio::time::sleep(delay).await;
        delay = delay.saturating_mul(2);
    }
}

/// A session's process binding, persisted while the stream keeps forwarding
/// the process's events.
///
/// The binding only tells a later attach to connect to the process instead of
/// starting it, so the first events need not wait for the cluster API to
/// commit it. Until it settles, nothing can start the command a second time:
/// the binding holds the session's start permit, so another attach on this
/// replica is refused, and a start of the derived process id the guest
/// already holds connects to it instead (`initial_process_stream`). A guest
/// that predates assigned ids mints its own id and never reports the derived
/// one as taken, so for it an attach on another replica before the binding
/// commits is held back only by the guest's handling of the start's
/// idempotency key.
///
/// The write runs in its own task so a client that disconnects mid-bind does
/// not cancel it; the cluster API client's RPC timeout bounds it. Streams
/// await it before reporting that the process ended, so a client that sees
/// the end can rely on the binding being durable.
pub(super) struct PendingProcessBinding {
    task: tokio::task::JoinHandle<Result<(), StreamBridgeError>>,
}

impl PendingProcessBinding {
    pub(super) fn spawn(
        state: &DataPlaneState,
        session_id: DataPlaneSessionId,
        process_id: ProcessId,
        start_permit: Option<NativeSessionAttachPermit>,
    ) -> Self {
        let state = state.clone();
        let task = tokio::spawn(async move {
            let result = bind_session_process(&state, session_id, &process_id).await;
            // Released only once the binding settles, never before.
            drop(start_permit);
            result
        });
        Self { task }
    }
}

impl std::future::Future for PendingProcessBinding {
    type Output = Result<(), StreamBridgeError>;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        std::pin::Pin::new(&mut self.task).poll(cx).map(|joined| {
            joined
                .map_err(StreamBridgeError::ProcessBindingTask)
                .and_then(std::convert::identity)
        })
    }
}

/// Settles a binding the stream started, if any; a no-op once it has settled.
pub(super) async fn settle_process_binding(
    binding: &mut Option<PendingProcessBinding>,
) -> Result<(), StreamBridgeError> {
    let Some(pending) = binding.as_mut() else {
        return Ok(());
    };
    let result = pending.await;
    *binding = None;
    result
}

/// Resolves with the binding's result once it settles; pending forever when
/// there is none, so it can sit in a `select!` beside the event stream.
pub(super) async fn process_binding_settled(
    binding: &mut Option<PendingProcessBinding>,
) -> Result<(), StreamBridgeError> {
    match binding.as_mut() {
        Some(_) => settle_process_binding(binding).await,
        None => std::future::pending().await,
    }
}

#[cfg(test)]
mod tests;
