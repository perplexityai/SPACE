use super::*;
use std::future::Future;

pub(crate) async fn first_frame_attach_token_from_recv<F, E>(
    recv: F,
    deadline: tokio::time::Instant,
) -> Result<String, DataPlaneErrorCode>
where
    F: Future<Output = Option<Result<Message, E>>>,
{
    let message = tokio::time::timeout_at(deadline, recv)
        .await
        .map_err(|_| DataPlaneErrorCode::AttachDeadlineExceeded)?
        .ok_or(DataPlaneErrorCode::AttachRequired)?
        .map_err(|_| DataPlaneErrorCode::AttachFrameInvalid)?;
    let Message::Text(text) = message else {
        return Err(DataPlaneErrorCode::AttachFrameInvalid);
    };
    match serde_json::from_str::<DataPlaneClientFrame>(&text)
        .map_err(|_| DataPlaneErrorCode::AttachFrameInvalid)?
    {
        DataPlaneClientFrame::Attach { token } => {
            validate_token_shape(&token).map_err(|_| DataPlaneErrorCode::InvalidToken)?;
            Ok(token)
        }
        DataPlaneClientFrame::Input { .. }
        | DataPlaneClientFrame::Resize { .. }
        | DataPlaneClientFrame::Signal { .. }
        | DataPlaneClientFrame::CloseStdin { .. }
        | DataPlaneClientFrame::Heartbeat { .. }
        | DataPlaneClientFrame::Close => Err(DataPlaneErrorCode::AttachFrameInvalid),
    }
}

pub(crate) fn token_from_headers(headers: &HeaderMap) -> Result<Option<String>, AttachError> {
    token_from_headers_with_source(headers)
        .map(|token| token.map(|(token, _source)| token))
        .map_err(|MalformedToken| AttachError::Unauthorized(INVALID_TOKEN_MESSAGE))
}

/// The answer to a token the data plane does not accept: malformed, unknown,
/// expired, or issued for another session. A client cannot act on the
/// difference, so all of them are one 401.
pub(crate) const INVALID_TOKEN_MESSAGE: &str = "invalid or expired data-plane token";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum HeaderTokenSource {
    Authorization,
    WebSocketProtocol,
}

/// A presented data-plane token that is not one in shape, such as a
/// management API key sent to the data plane. It is a credential the data
/// plane does not accept, as an unknown token is, not a malformed request.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct MalformedToken;

/// The credentials of an `Authorization: Bearer` header. The scheme is
/// case-insensitive (RFC 7235 section 2.1); other schemes carry no
/// data-plane token and are left to the proxied service.
fn bearer_credentials(value: &str) -> Option<&str> {
    let (scheme, credentials) = value.trim().split_once(' ')?;
    scheme
        .eq_ignore_ascii_case("bearer")
        .then(|| credentials.trim())
}

pub(crate) fn token_from_headers_with_source(
    headers: &HeaderMap,
) -> Result<Option<(String, HeaderTokenSource)>, MalformedToken> {
    if let Some(token) = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(bearer_credentials)
    {
        validate_token_shape(token).map_err(|_| MalformedToken)?;
        return Ok(Some((token.to_string(), HeaderTokenSource::Authorization)));
    }

    if let Some(protocols) = headers
        .get(header::SEC_WEBSOCKET_PROTOCOL)
        .and_then(|value| value.to_str().ok())
        && let Some(token) = protocols
            .split(',')
            .map(str::trim)
            .find(|value| value.starts_with(DATA_PLANE_TOKEN_PREFIX))
    {
        validate_token_shape(token).map_err(|_| MalformedToken)?;
        return Ok(Some((
            token.to_string(),
            HeaderTokenSource::WebSocketProtocol,
        )));
    }

    Ok(None)
}

pub(crate) fn reject_query_tokens(query: Option<&str>) -> Result<(), AttachError> {
    let Some(query) = query else {
        return Ok(());
    };
    for (key, _) in form_urlencoded::parse(query.as_bytes()) {
        if matches!(key.as_ref(), "token" | "access_token" | "data_plane_token") {
            return Err(AttachError::BadRequest(
                "data-plane tokens must not be sent in query strings",
            ));
        }
    }
    Ok(())
}

/// The `after_seq` a WebSocket attach resumes a process or terminal session
/// after: the `seq` of the last `stdout` or `stderr` frame the client
/// received. At most the OpenAPI parameter's `int64` maximum.
pub(crate) fn websocket_after_seq(query: Option<&str>) -> Result<Option<u64>, AttachError> {
    let mut values = form_urlencoded::parse(query.unwrap_or_default().as_bytes())
        .filter(|(key, _)| key == "after_seq")
        .map(|(_, value)| value);
    let Some(value) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() {
        return Err(AttachError::BadRequest(
            "after_seq must be sent at most once",
        ));
    }
    match value.parse::<u64>() {
        Ok(after_seq) if after_seq <= i64::MAX as u64 => Ok(Some(after_seq)),
        _ => Err(AttachError::BadRequest(
            "after_seq must be an unsigned integer no greater than 9223372036854775807",
        )),
    }
}

/// Largest `Last-Event-ID` a client may resume from. It is the OpenAPI
/// parameter's `int64` maximum, and it leaves room for the `last + 1` id a
/// file-watch resume sends, so that stream can never saturate onto an id the
/// client already acknowledged. Process streams bound their ids by their own
/// layout (see `ProcessEventId`) and refuse a higher id themselves.
pub(crate) const MAX_LAST_EVENT_ID: u64 = i64::MAX as u64;

pub(crate) fn last_event_id(headers: &HeaderMap) -> Result<Option<u64>, &'static str> {
    let Some(value) = headers
        .get("last-event-id")
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
    else {
        return Ok(None);
    };
    match value.parse::<u64>() {
        Ok(cursor) if cursor <= MAX_LAST_EVENT_ID => Ok(Some(cursor)),
        Ok(_) => Err("last-event-id must not exceed 9223372036854775807"),
        Err(_) => Err("last-event-id must be an unsigned integer"),
    }
}

pub(crate) fn validate_token_shape(token: &str) -> Result<(), &'static str> {
    let Some(hex) = token.strip_prefix(DATA_PLANE_TOKEN_PREFIX) else {
        return Err("invalid_token");
    };
    if hex.len() != 64 || !hex.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err("invalid_token");
    }
    Ok(())
}

pub(crate) fn token_sha256(token: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(token.as_bytes());
    hex::encode(hasher.finalize())
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub(crate) enum RouteResolutionError {
    Unauthenticated,
    Forbidden,
    SessionNotFound,
    /// The sandbox has no route yet, and something is about to give it one:
    /// with the sandbox and the reason, when the resolver named them.
    SessionNotReady(pplx_space_sandbox_grpc::SessionRouteNotReady),
    /// The sandbox has no route and nothing is about to give it one: it is
    /// at rest, no wake is queued for it, and none could be queued.
    SessionAtRest(pplx_space_sandbox_grpc::SessionRouteAtRest),
    ResolutionFailed,
    RouteStateInvalid,
}

impl RouteResolutionError {
    pub(crate) const fn metric_label(self) -> &'static str {
        match self {
            Self::Unauthenticated => "unauthenticated",
            Self::Forbidden => "forbidden",
            Self::SessionNotFound => "session_not_found",
            Self::SessionNotReady(_) => "session_not_ready",
            Self::SessionAtRest(_) => "sandbox_not_running",
            Self::ResolutionFailed => "route_resolution_failed",
            Self::RouteStateInvalid => "route_state_invalid",
        }
    }

    pub(crate) const fn frame_code(self) -> DataPlaneErrorCode {
        match self {
            Self::Unauthenticated => DataPlaneErrorCode::Unauthenticated,
            Self::Forbidden => DataPlaneErrorCode::Forbidden,
            Self::SessionNotFound => DataPlaneErrorCode::SessionNotFound,
            Self::SessionNotReady(_) => DataPlaneErrorCode::SessionNotReady,
            // As the node's refusal to start work on a sandbox not running.
            Self::SessionAtRest(_) => DataPlaneErrorCode::BackendStreamError,
            Self::ResolutionFailed => DataPlaneErrorCode::RouteResolutionFailed,
            Self::RouteStateInvalid => DataPlaneErrorCode::RouteStateInvalid,
        }
    }

    pub(crate) const fn classification(self) -> (ResponseOrigin, ResponseKind) {
        match self {
            Self::Unauthenticated | Self::Forbidden => (ResponseOrigin::Client, ResponseKind::Auth),
            Self::SessionNotFound => (ResponseOrigin::Client, ResponseKind::Validation),
            Self::SessionNotReady(_) => (ResponseOrigin::Cluster, ResponseKind::RouteNotReady),
            Self::SessionAtRest(_) => (ResponseOrigin::Cluster, ResponseKind::RouteUnavailable),
            Self::ResolutionFailed => (ResponseOrigin::Cluster, ResponseKind::RouteResolution),
            Self::RouteStateInvalid => (ResponseOrigin::DataPlane, ResponseKind::Internal),
        }
    }
}

/// Delay a client should wait before attaching again to a session whose
/// sandbox is still being placed, for example by a wake.
pub(crate) const SESSION_NOT_READY_RETRY_AFTER: std::time::Duration =
    std::time::Duration::from_secs(2);

/// An attach whose sandbox is not running and will not be woken for it:
/// createCommand's `sandbox_not_running` refusal. The node refusing to start
/// the work and the resolver finding the route at rest answer it the same
/// way, so `retryable`, the status and the frame agree whichever hop saw it.
pub(crate) struct SandboxNotRunning {
    message: String,
    details: Vec<pplx_space_public_api::PublicErrorDetail>,
}

impl SandboxNotRunning {
    pub(crate) fn new(
        sandbox_id: SandboxId,
        state: &pplx_space_public_api::SandboxLifecycleState,
    ) -> Self {
        Self {
            message: format!("sandbox is {}, not running", state.as_str()),
            details: pplx_space_public_api::sandbox_not_running_details(
                pplx_space_public_api::PublicSandboxId::from(sandbox_id),
                state,
            ),
        }
    }

    /// For an at-rest route; with no details when the mark lost its sandbox
    /// or state.
    pub(crate) fn at_rest(at_rest: pplx_space_sandbox_grpc::SessionRouteAtRest) -> Self {
        match (at_rest.sandbox_id, at_rest.state) {
            // A wake would only start another restore with nothing to
            // restore, so the answer offers none.
            (Some(sandbox_id), Some(state)) if at_rest.unrestorable => {
                let mut refusal = Self::new(
                    sandbox_id,
                    &pplx_space_public_api::SandboxLifecycleState::from(state),
                );
                refusal.message = format!(
                    "sandbox is {}, and no restore source can restore it",
                    state.as_str()
                );
                refusal
                    .details
                    .retain(|detail| detail.key != pplx_space_public_api::SANDBOX_WAKE_DETAIL_KEY);
                refusal
            }
            (Some(sandbox_id), Some(state)) => Self::new(
                sandbox_id,
                &pplx_space_public_api::SandboxLifecycleState::from(state),
            ),
            _ => Self {
                message: "sandbox is not running".to_string(),
                details: Vec::new(),
            },
        }
    }

    /// The SSE answer: a 409 `conflict`, not retryable.
    pub(crate) fn http_error(self, origin: ResponseOrigin, kind: ResponseKind) -> Response {
        observe_data_plane_http_error(StatusCode::CONFLICT, origin, kind);
        (
            StatusCode::CONFLICT,
            Json(DataPlaneHttpErrorEnvelope {
                error: DataPlaneHttpError {
                    code: DataPlaneHttpErrorCode::Conflict,
                    message: self.message,
                    retryable: false,
                    details: self.details,
                },
            }),
        )
            .into_response()
    }

    /// The WebSocket answer: a `backend_stream_error` frame, not retryable.
    pub(crate) fn frame(self) -> DataPlaneServerFrame {
        DataPlaneServerFrame::Error {
            code: DataPlaneErrorCode::BackendStreamError,
            message: self.message,
            retryable: false,
            details: self.details,
        }
    }
}

pub(crate) fn route_resolution_http_error(error: RouteResolutionError) -> Response {
    let (origin, kind) = error.classification();
    match error {
        RouteResolutionError::Unauthenticated => data_plane_http_error(
            StatusCode::UNAUTHORIZED,
            DataPlaneHttpErrorCode::Unauthorized,
            INVALID_TOKEN_MESSAGE,
            false,
            origin,
            kind,
        ),
        RouteResolutionError::Forbidden => data_plane_http_error(
            StatusCode::FORBIDDEN,
            DataPlaneHttpErrorCode::Forbidden,
            "data-plane token does not allow this session",
            false,
            origin,
            kind,
        ),
        RouteResolutionError::SessionNotFound => data_plane_http_error(
            StatusCode::NOT_FOUND,
            DataPlaneHttpErrorCode::NotFound,
            "session not found",
            false,
            origin,
            kind,
        ),
        RouteResolutionError::SessionNotReady(not_ready) => {
            observe_data_plane_http_error(StatusCode::SERVICE_UNAVAILABLE, origin, kind);
            let mut response = (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(DataPlaneHttpErrorEnvelope {
                    error: DataPlaneHttpError {
                        code: DataPlaneHttpErrorCode::NotReady,
                        message: "session route is not ready".to_string(),
                        retryable: true,
                        details: session_route_not_ready_details(not_ready),
                    },
                }),
            )
                .into_response();
            insert_retry_after(&mut response, Some(SESSION_NOT_READY_RETRY_AFTER));
            response
        }
        RouteResolutionError::SessionAtRest(at_rest) => {
            SandboxNotRunning::at_rest(at_rest).http_error(origin, kind)
        }
        RouteResolutionError::ResolutionFailed => data_plane_http_error(
            StatusCode::SERVICE_UNAVAILABLE,
            DataPlaneHttpErrorCode::ServiceUnavailable,
            "session route could not be resolved",
            true,
            origin,
            kind,
        ),
        RouteResolutionError::RouteStateInvalid => data_plane_http_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            DataPlaneHttpErrorCode::Internal,
            "session route is invalid",
            false,
            origin,
            kind,
        ),
    }
}

/// Detail key naming why a session route is not ready yet.
pub(crate) const ROUTE_NOT_READY_REASON_DETAIL_KEY: &str = "route_not_ready_reason";
/// Detail key naming the sandbox a session route is not ready for.
pub(crate) const SANDBOX_ID_DETAIL_KEY: &str = "sandbox_id";

/// The details of a route that is not ready: the sandbox and why, each when
/// the resolver named it, so the answer can be triaged without traces.
pub(crate) fn session_route_not_ready_details(
    not_ready: pplx_space_sandbox_grpc::SessionRouteNotReady,
) -> Vec<pplx_space_public_api::PublicErrorDetail> {
    [
        not_ready.reason.map(|reason| {
            (
                ROUTE_NOT_READY_REASON_DETAIL_KEY,
                reason.as_str().to_string(),
            )
        }),
        not_ready.sandbox_id.map(|sandbox_id| {
            (
                SANDBOX_ID_DETAIL_KEY,
                pplx_space_public_api::PublicSandboxId::from(sandbox_id).to_string(),
            )
        }),
    ]
    .into_iter()
    .flatten()
    .map(|(key, value)| pplx_space_public_api::PublicErrorDetail {
        key: key.to_string(),
        value,
    })
    .collect()
}

pub(crate) fn data_plane_http_error(
    status: StatusCode,
    code: DataPlaneHttpErrorCode,
    message: &'static str,
    retryable: bool,
    origin: ResponseOrigin,
    kind: ResponseKind,
) -> Response {
    observe_data_plane_http_error(status, origin, kind);

    (
        status,
        Json(DataPlaneHttpErrorEnvelope {
            error: DataPlaneHttpError {
                code,
                message: message.to_string(),
                retryable,
                details: Vec::new(),
            },
        }),
    )
        .into_response()
}

/// `Retry-After` from a backend retry hint, in whole seconds between one and
/// a minute; none when the backend gave no hint.
pub(crate) fn insert_retry_after(response: &mut Response, try_again: Option<std::time::Duration>) {
    let Some(try_again) = try_again else {
        return;
    };
    let seconds = try_again.as_millis().div_ceil(1000).clamp(1, 60);
    if let Ok(value) = axum::http::HeaderValue::from_str(&seconds.to_string()) {
        response
            .headers_mut()
            .insert(axum::http::header::RETRY_AFTER, value);
    }
}

pub(crate) fn too_many_attached_streams_response(limit: AttachedStreamLimit) -> Response {
    let mut response = data_plane_http_error(
        StatusCode::TOO_MANY_REQUESTS,
        DataPlaneHttpErrorCode::RateLimited,
        "too many attached streams",
        true,
        ResponseOrigin::DataPlane,
        ResponseKind::Admission,
    );
    response
        .extensions_mut()
        .insert(limit.too_many_requests_reason());
    response
}

pub(crate) fn observe_data_plane_http_error(
    status: StatusCode,
    origin: ResponseOrigin,
    kind: ResponseKind,
) {
    crate::metrics::response(ResponseSurface::Native, origin, kind, status.as_u16());
    tracing::Span::current().record("space.response_origin", origin.as_str());
    tracing::Span::current().record("space.response_kind", kind.as_str());
}
