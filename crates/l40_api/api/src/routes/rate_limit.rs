//! The request-rate limit middleware: keys each request by its route (method
//! and matched route template, the span's `http.route`), the credential it
//! presents and the sandbox it names, and asks the cluster-wide
//! [`RequestRateLimiter`] before any other work, including auth. Handlers never see it. The limits and modes
//! live in [`pplx_space_request_rate_limit`].

use axum::{
    extract::{MatchedPath, Request, State},
    http::{HeaderMap, Method},
    middleware::Next,
    response::{IntoResponse, Response},
};
use pplx_space_http_server::HttpSpanMetadata;
use pplx_space_public_api_http::{PublicApiError, respond_with_public_request_id};
use pplx_space_request_rate_limit::{
    CallerKey, RateLimitRequest, RateLimited, RequestRateLimiter, SandboxId, route_key,
};

use super::ApiHttpSpanMetadata;
use super::metrics::normalized_route_segments;
use crate::e2b::errors::E2bApiError;

pub(super) async fn limit_request_rate(
    State(limiter): State<RequestRateLimiter>,
    request: Request,
    next: Next,
) -> Response {
    if !limiter.is_enabled() {
        return next.run(request).await;
    }
    let matched = request
        .extensions()
        .get::<MatchedPath>()
        .map(MatchedPath::as_str);
    // A request no route matched is never limited: it reaches only the
    // fallback, which does no work, and keying it by its raw path would let
    // a caller mint keys.
    let Some(route) = request_route(request.method(), request.uri().path(), matched) else {
        return next.run(request).await;
    };
    let sandbox_id = request_sandbox_id(request.uri().path(), matched);
    match limiter
        .check(&RateLimitRequest {
            route: &route,
            caller: request_caller(request.uri().path(), request.headers()),
            sandbox_id,
        })
        .await
    {
        Ok(()) => next.run(request).await,
        Err(refused) => refused_response(request.headers(), request.uri().path(), refused),
    }
}

/// The request's route key: its method as
/// [`limit_method`](pplx_space_request_rate_limit::limit_method) charges it
/// (`HEAD` as `GET`, nonstandard methods as `OTHER`) and the route template
/// the `http.server` span records as `http.route`, such as
/// `POST /v2/sandboxes/{sandboxID}/connect` or, for a native action route,
/// `POST /v1/sandboxes/{sandbox_id}:wake`. `None` when no route matched.
pub(super) fn request_route(
    method: &Method,
    raw_path: &str,
    matched: Option<&str>,
) -> Option<String> {
    let matched = matched?;
    let (_, route) =
        ApiHttpSpanMetadata.span_path_and_route(method, &HeaderMap::new(), raw_path, Some(matched));
    Some(route_key(method.as_str(), &route))
}

/// The caller's key: a hash of the one credential the path's auth checks,
/// the bearer token on native (`/v1`, `/api/v1`), console (`/auth/v1`) and
/// other `/api` routes, the `x-api-key` on ECW routes. Only that one, so a
/// caller that passes auth cannot get a fresh bucket per request by adding
/// a random credential in another header. `None` without it, as for a
/// console user the proxy signs in. Unverified: auth has not run yet.
pub(super) fn request_caller(raw_path: &str, headers: &HeaderMap) -> Option<CallerKey> {
    let first_segment = raw_path.trim_start_matches('/').split('/').next();
    let credential = if matches!(first_segment, Some("v1" | "api" | "auth")) {
        crate::middleware::auth::bearer_token(headers)
    } else {
        crate::middleware::auth::api_key(headers)
    };
    credential.and_then(CallerKey::from_credential)
}

/// The sandbox a request's route names, for a per-sandbox bucket: the path
/// segment after `/sandboxes/` when the matched route declares one there, as
/// a canonical id (native routes spell it `sbx_<uuid>`). `None` for a route
/// that names no sandbox, or a segment that is no sandbox id.
pub(super) fn request_sandbox_id(raw_path: &str, matched: Option<&str>) -> Option<SandboxId> {
    if !matched?.contains("/sandboxes/{") {
        return None;
    }
    super::sandbox_path_segment(raw_path)?
        .trim_prefix("sbx_")
        .parse()
        .ok()
}

/// A refusal in the error shape of the API the path belongs to: native under
/// `/v1` and `/api/v1`, ECW everywhere else. A native refusal never reaches
/// the native routes' request-id layer, so it is given its id here, as that
/// layer would.
fn refused_response(headers: &HeaderMap, raw_path: &str, refused: RateLimited) -> Response {
    let segments = raw_path
        .trim_matches('/')
        .split('/')
        .filter(|segment| !segment.is_empty())
        .collect::<Vec<_>>();
    if normalized_route_segments(&segments).first() == Some(&"v1") {
        respond_with_public_request_id(headers, || {
            PublicApiError::rate_limited(SERVER_RATE_LIMIT_MESSAGE)
                .with_retry_after(refused.retry_after)
                .into_response()
        })
    } else {
        E2bApiError::server_rate_limited()
            .with_retry_after(refused.retry_after)
            .into_response()
    }
}

const SERVER_RATE_LIMIT_MESSAGE: &str = "Server rate limit: the sandbox platform is shedding load \
     to protect shared cluster capacity. Not specific to your client — retry with backoff.";

#[cfg(test)]
mod tests;
