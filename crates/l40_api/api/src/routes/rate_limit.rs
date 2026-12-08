//! The request-rate limit middleware: keys each request by its Datadog
//! resource name and asks the cluster-wide [`RequestRateLimiter`] before any
//! other work, including auth. Handlers never see it. The limits and modes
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
    RateLimitRequest, RateLimited, RequestRateLimiter, SandboxId, limit_method, normalize_route,
};

use super::ApiHttpSpanMetadata;
use super::metrics::normalized_route_segments;
use crate::e2b::errors::E2bApiError;

/// Resource name for a request no route matched. The span records the raw
/// path there; a limit key must not, or every probed path is its own key.
pub(super) const UNMATCHED_ROUTE: &str = "unmatched";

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
    let route = resource_name(request.method(), request.uri().path(), matched);
    let sandbox_id = request_sandbox_id(request.uri().path(), matched);
    match limiter
        .check(&RateLimitRequest {
            route: &route,
            sandbox_id,
        })
        .await
    {
        Ok(()) => next.run(request).await,
        Err(refused) => refused_response(request.headers(), request.uri().path(), refused),
    }
}

/// The request's Datadog resource name, normalized, with its method as
/// [`limit_method`] charges it (`HEAD` as `GET`, nonstandard methods as
/// `OTHER`): the same
/// `"{method} {http.route}"` the `http.server` span records as its resource,
/// so `POST /v2/sandboxes/{sandboxID}/connect` becomes
/// `post_/v2/sandboxes/_sandboxid_/connect`, as Datadog shows it.
pub(super) fn resource_name(method: &Method, raw_path: &str, matched: Option<&str>) -> String {
    let Some(matched) = matched else {
        return UNMATCHED_ROUTE.to_string();
    };
    let (_, route) = ApiHttpSpanMetadata.span_path_and_route(
        method,
        &axum::http::HeaderMap::new(),
        raw_path,
        Some(matched),
    );
    normalize_route(&format!("{} {route}", limit_method(method.as_str())))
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
