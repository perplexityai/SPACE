//! The request-rate limit middleware: keys each request by its Datadog
//! resource name and the sandbox it names, and asks the shared
//! [`RequestRateLimiter`] before any other work, including service-port
//! forwarding and auth. Handlers never see
//! it. The limits, modes and buckets are `pplx-space-request-rate-limit`'s,
//! configured for this service by `SPACE_DATA_PLANE_RATE_LIMITS` and
//! `SPACE_DATA_PLANE_RATE_LIMIT_MODE`.
//!
//! Probes stay outside it, as they stay outside tracing: a kubelet's
//! `/healthz` or `/readyz`, but not a sandbox's own `/health`.

use axum::{
    body::Body,
    extract::{MatchedPath, State},
    http::{HeaderMap, Method, Request, StatusCode},
    middleware::Next,
    response::{IntoResponse, Response},
};
use pplx_space_http_server::HttpSpanMetadata;
use pplx_space_public_api::DataPlaneHttpErrorCode;
use pplx_space_request_rate_limit::{
    RateLimitRequest, RateLimited, SandboxId, limit_method, normalize_route,
};

use crate::metrics::{ResponseKind, ResponseOrigin, TooManyRequestsReason};
use crate::native::{data_plane_http_error, insert_retry_after};
use crate::{
    DataPlaneHttpSpanMetadata, DataPlaneState, EcwHostConfig, EcwProxyError,
    should_proxy_ecw_service_port_request,
};

/// Resource name for a request no route matched. The span records the raw
/// path there; a limit key must not, or every probed path is its own key.
pub(super) const UNMATCHED_ROUTE: &str = "unmatched";

/// Resource name for traffic to a sandbox's own service port, whatever its
/// path. The sandbox app owns those paths, so one that happens to match a
/// data-plane route (`/files`) must not share that route's bucket. It is the
/// `route_class:service_port` that `data_plane.http.*` metrics already tag.
pub(super) const SERVICE_PORT_ROUTE: &str = "service_port";

pub(super) async fn limit_request_rate(
    State(state): State<DataPlaneState>,
    request: Request<Body>,
    next: Next,
) -> Response {
    let limiter = &state.request_rate_limiter;
    if !limiter.is_enabled() {
        return next.run(request).await;
    }
    let metadata = DataPlaneHttpSpanMetadata::new(std::sync::Arc::clone(&state.ecw_hosts));
    let (method, headers, raw_path) = (request.method(), request.headers(), request.uri().path());
    if metadata.is_untraced(method, headers, raw_path) {
        return next.run(request).await;
    }
    let matched = request
        .extensions()
        .get::<MatchedPath>()
        .map(MatchedPath::as_str);
    let route = resource_name(&metadata, method, headers, raw_path, matched);
    let sandbox_id = request_sandbox_id(&state.ecw_hosts, headers, raw_path, matched);
    match limiter
        .check(&RateLimitRequest {
            route: &route,
            sandbox_id,
        })
        .await
    {
        Ok(()) => next.run(request).await,
        Err(refused) => refused_response(&state.ecw_hosts, request.headers(), refused),
    }
}

/// The request's Datadog resource name, normalized, with its method as
/// [`limit_method`] charges it (`HEAD` as `GET`, nonstandard methods as
/// `OTHER`): the same
/// `"{method} {http.route}"` the `http.server` span records as its resource,
/// so `POST /process.Process/Start` becomes `post_/process.process/start`, as
/// Datadog shows it. Service-port traffic is [`SERVICE_PORT_ROUTE`].
pub(super) fn resource_name(
    metadata: &DataPlaneHttpSpanMetadata,
    method: &Method,
    headers: &HeaderMap,
    raw_path: &str,
    matched: Option<&str>,
) -> String {
    if should_proxy_ecw_service_port_request(&metadata.ecw_hosts, headers) {
        return SERVICE_PORT_ROUTE.to_string();
    }
    let Some(matched) = matched else {
        return UNMATCHED_ROUTE.to_string();
    };
    let (_, route) = metadata.span_path_and_route(method, headers, raw_path, Some(matched));
    normalize_route(&format!("{} {route}", limit_method(method.as_str())))
}

/// The sandbox a request names, for a per-sandbox bucket: an ECW sandbox
/// host's (envd and service-port traffic alike), else the path segment after
/// `/sandboxes/` when the matched route declares one there (Native files).
/// `None` for a Native session, which names no sandbox until it is resolved,
/// and for a segment that is no sandbox id.
pub(super) fn request_sandbox_id(
    ecw_hosts: &EcwHostConfig,
    headers: &HeaderMap,
    raw_path: &str,
    matched: Option<&str>,
) -> Option<SandboxId> {
    if let Some(host) = ecw_hosts.parse_sandbox_host(headers) {
        return Some(host.sandbox_id);
    }
    if !matched?.contains("/sandboxes/{") {
        return None;
    }
    let (_, rest) = raw_path.split_once("/sandboxes/")?;
    let segment = rest.split('/').next()?;
    let segment = segment.split_once(':').map_or(segment, |(id, _)| id);
    segment.trim_prefix("sbx_").parse().ok()
}

/// A refusal in the error shape of the client the request came from: ECW for
/// an ECW sandbox host, the Native data-plane envelope otherwise.
fn refused_response(
    ecw_hosts: &EcwHostConfig,
    headers: &HeaderMap,
    refused: RateLimited,
) -> Response {
    if ecw_hosts.parse_sandbox_host(headers).is_some() {
        return EcwProxyError::server_rate_limited(refused.retry_after).into_response();
    }
    let mut response = data_plane_http_error(
        StatusCode::TOO_MANY_REQUESTS,
        DataPlaneHttpErrorCode::RateLimited,
        SERVER_RATE_LIMIT_MESSAGE,
        true,
        ResponseOrigin::DataPlane,
        ResponseKind::Admission,
    );
    insert_retry_after(&mut response, Some(refused.retry_after));
    response
        .extensions_mut()
        .insert(TooManyRequestsReason::RequestRate);
    response
}

pub(super) const SERVER_RATE_LIMIT_MESSAGE: &str = "Server rate limit: the sandbox platform is \
     shedding load to protect shared cluster capacity. Not specific to your client — retry with \
     backoff.";

#[cfg(test)]
mod tests;
