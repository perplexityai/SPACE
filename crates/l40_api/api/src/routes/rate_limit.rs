//! The request-rate limit middleware: names each request's route and asks
//! the cluster-wide [`RequestRateLimiter`] before any other work, including
//! auth. Handlers never see it. The limits, modes and scopes live in
//! [`pplx_space_sandbox_admission::request_rate_limit`].

use axum::{
    extract::{Request, State},
    http::Method,
    middleware::Next,
    response::{IntoResponse, Response},
};
use pplx_space_public_api_http::PublicApiError;
use pplx_space_sandbox_admission::request_rate_limit::{
    RateLimitRequest, RateLimited, RequestRateLimiter,
};

use super::metrics::{normalized_route_segments, sandbox_route_metric};
use crate::e2b::errors::E2bApiError;
use crate::metrics::sandbox::api::SandboxApiSurface;

/// Route name for every request the sandbox route table doesn't name.
pub(super) const OTHER_ROUTE: &str = "other";

pub(super) async fn limit_request_rate(
    State(limiter): State<RequestRateLimiter>,
    request: Request,
    next: Next,
) -> Response {
    if !limiter.is_enabled() {
        return next.run(request).await;
    }
    let (route, surface) = route_name(request.method(), request.uri().path());
    match limiter.check(&RateLimitRequest { route: &route }).await {
        Ok(()) => next.run(request).await,
        Err(refused) => refused_response(surface, refused),
    }
}

/// The stable name limits list a route by: `{surface}.{operation}` from the
/// sandbox route table, such as `ecw.connect` or `native.create`, or
/// [`OTHER_ROUTE`]. Also returns the surface whose error shape a refusal
/// takes: native under `/v1`, ECW elsewhere.
pub(super) fn route_name(method: &Method, path: &str) -> (String, SandboxApiSurface) {
    if let Some(identity) = sandbox_route_metric(method, path) {
        return (
            format!("{}.{}", identity.surface.as_str(), identity.op),
            identity.surface,
        );
    }
    let segments = path
        .trim_matches('/')
        .split('/')
        .filter(|segment| !segment.is_empty())
        .collect::<Vec<_>>();
    let surface = match normalized_route_segments(&segments).first() {
        Some(&"v1") => SandboxApiSurface::Native,
        _ => SandboxApiSurface::Ecw,
    };
    (OTHER_ROUTE.to_string(), surface)
}

fn refused_response(surface: SandboxApiSurface, refused: RateLimited) -> Response {
    match surface {
        SandboxApiSurface::Native => PublicApiError::rate_limited(SERVER_RATE_LIMIT_MESSAGE)
            .with_retry_after(refused.retry_after)
            .into_response(),
        SandboxApiSurface::Ecw => E2bApiError::server_rate_limited()
            .with_retry_after(refused.retry_after)
            .into_response(),
    }
}

const SERVER_RATE_LIMIT_MESSAGE: &str = "Server rate limit: the sandbox platform is shedding load \
     to protect shared cluster capacity. Not specific to your client — retry with backoff.";

#[cfg(test)]
mod tests;
