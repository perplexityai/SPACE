//! The request-rate limit middleware: keys each request by its route (method
//! and matched route template, the span's `http.route`), the credential it
//! presents and the sandbox it names, and asks the shared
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
    CallerKey, RateLimitRequest, RateLimited, SERVICE_PORT_ROUTE, SandboxId, route_key,
};

use crate::metrics::{ResponseKind, ResponseOrigin, TooManyRequestsReason};
use crate::native::{data_plane_http_error, insert_retry_after};
use crate::{
    DataPlaneHttpSpanMetadata, DataPlaneState, EcwHostConfig, EcwProxyError,
    should_proxy_ecw_service_port_request,
};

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
    // A request no route matched is never limited: it reaches only the
    // fallback, and keying it by its raw path would let a caller mint keys.
    let Some(route) = request_route(&metadata, method, headers, raw_path, matched) else {
        return next.run(request).await;
    };
    let sandbox_id = request_sandbox_id(&state.ecw_hosts, headers, raw_path, matched);
    match limiter
        .check(&RateLimitRequest {
            route: &route,
            caller: request_caller(&state.ecw_hosts, headers),
            sandbox_id,
        })
        .await
    {
        Ok(()) => next.run(request).await,
        Err(refused) => refused_response(&state.ecw_hosts, request.headers(), refused),
    }
}

/// The request's route key: its method as
/// [`limit_method`](pplx_space_request_rate_limit::limit_method) charges it
/// (`HEAD` as `GET`, nonstandard methods as `OTHER`) and the route template
/// the `http.server` span records as `http.route`, such as
/// `POST /process.Process/Start`. Service-port traffic is
/// [`SERVICE_PORT_ROUTE`]. `None` when no route matched.
pub(super) fn request_route(
    metadata: &DataPlaneHttpSpanMetadata,
    method: &Method,
    headers: &HeaderMap,
    raw_path: &str,
    matched: Option<&str>,
) -> Option<String> {
    if should_proxy_ecw_service_port_request(&metadata.ecw_hosts, headers) {
        return Some(SERVICE_PORT_ROUTE.to_string());
    }
    let matched = matched?;
    let (_, route) = metadata.span_path_and_route(method, headers, raw_path, Some(matched));
    Some(route_key(method.as_str(), &route))
}

/// The caller's key: a hash of the one credential the request's auth
/// checks. Traffic to an ECW sandbox's service port presents the
/// `e2b-traffic-access-token`; the app's own `Authorization` is the app's,
/// not ours. envd traffic on an ECW sandbox host presents the
/// `x-access-token`, or the `x-api-key` without one. Native traffic presents
/// the bearer token. Only that one, so a caller that passes auth cannot get
/// a fresh bucket per request by adding a random credential in another
/// header. `None` without it, as for a public sandbox app's visitors.
/// Unverified: auth has not run yet.
pub(super) fn request_caller(ecw_hosts: &EcwHostConfig, headers: &HeaderMap) -> Option<CallerKey> {
    let header = |name: &str| {
        headers
            .get(name)
            .and_then(|value| value.to_str().ok())
            .filter(|value| !value.is_empty())
    };
    let credential = if should_proxy_ecw_service_port_request(ecw_hosts, headers) {
        header(crate::ECW_TRAFFIC_ACCESS_TOKEN_HEADER)
    } else if ecw_hosts.parse_sandbox_host(headers).is_some() {
        header(crate::ECW_ENVD_ACCESS_TOKEN_HEADER).or_else(|| header(crate::ECW_API_KEY_HEADER))
    } else {
        header(axum::http::header::AUTHORIZATION.as_str())
            .and_then(|value| value.strip_prefix("Bearer "))
            .filter(|value| !value.is_empty())
    };
    credential.and_then(CallerKey::from_credential)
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
