//! The request-rate limit middleware: keys each request by its route (method
//! and matched route template, the span's `http.route`) and charges that
//! route's cluster-wide bucket before any other work, including auth.
//! Handlers never see it.
//!
//! Its settings are a [`RequestRateLimitConfig`], read once at startup; what
//! each setting means is that crate's.

use std::{sync::Arc, time::Duration};

use axum::{
    extract::{MatchedPath, Request, State},
    http::{HeaderMap, Method},
    middleware::Next,
    response::{IntoResponse, Response},
};
use pplx_space_http_server::HttpSpanMetadata;
use pplx_space_public_api::routes::{NATIVE_V1_OPERATIONS, NativeSurface};
use pplx_space_public_api_http::{PublicApiError, respond_with_public_request_id};
use pplx_space_rate_limit::{Taken, charge};
#[cfg(not(feature = "kubernetes"))]
use pplx_space_request_rate_limits::CONFIGMAP_ENV;
use pplx_space_request_rate_limits::{
    LimitsStoreConfig, RateLimitMode, RequestRateLimitConfig, RequestRateLimits, STORE_URL_ENV,
};
use pplx_space_sandbox_admission_store::RequestRateBucket;

use super::metrics::normalized_route_segments;
use super::{ApiHttpSpanMetadata, session_auth};
use crate::e2b::errors::E2bApiError;

const KEY_PREFIX: &str = "space:rate_limit";
/// The route key of every request that matched no route, whatever its path
/// and method.
pub(super) const UNMATCHED_ROUTE_KEY: &str = "_UNMATCHED";
/// A take slower than this fails open.
const TAKE_TIMEOUT: Duration = Duration::from_millis(50);

/// Declared operations across public and shared hosts, not an allowlist.
/// Keep the public spec's native visibility and action suffixes. Implicit
/// methods such as HEAD and custom overrides remain editable by key.
pub fn route_catalog() -> Vec<String> {
    let mut routes = Vec::new();
    for prefix in [super::PUBLIC_API_ROOT, super::PUBLIC_API_SHARED_ROOT] {
        for operation in NATIVE_V1_OPERATIONS {
            if operation.surface() == NativeSurface::ControlPlane
                && !operation.status().is_hidden_by_default()
            {
                let method = operation.method().openapi_name().to_ascii_uppercase();
                routes.push(format!("{method} {prefix}{}", operation.relative_path()));
            }
        }
    }
    for prefix in ["", super::E2B_API_PATH_ROOT] {
        for (method, path) in super::e2b::operations() {
            routes.push(format!("{method} {prefix}{path}"));
        }
    }
    for (method, path) in session_auth::PUBLIC_OPERATIONS
        .iter()
        .chain(session_auth::PROTECTED_OPERATIONS)
    {
        routes.push(format!("{method} {}{path}", session_auth::ROOT));
    }
    for root in super::DOC_ROOTS {
        for (path, _) in super::DOCUMENTS {
            routes.push(format!("GET {root}{path}"));
        }
    }
    routes
}

/// space-api's request-rate limiter. Off unless the mode is set and the
/// store URL is.
#[derive(Clone, Default)]
pub struct ApiRateLimiter {
    inner: Option<Arc<Inner>>,
}

struct Inner {
    mode: RateLimitMode,
    key_prefix: String,
    bucket: RequestRateBucket,
    limits: RequestRateLimits,
}

impl ApiRateLimiter {
    /// The limiter `config` describes: off when its mode is, or when it
    /// names no store.
    pub fn from_config(config: RequestRateLimitConfig) -> Result<Self, String> {
        if config.mode == RateLimitMode::Off {
            return Ok(Self::default());
        }
        let Some(url) = config.store_url else {
            tracing::warn!("{STORE_URL_ENV} is unset; request rate limits disabled");
            return Ok(Self::default());
        };
        let bucket = RequestRateBucket::from_cluster_url(&url)
            .map_err(|error| format!("{STORE_URL_ENV}: {error}"))?;
        Ok(Self::new(
            config.mode,
            bucket.with_timeout(TAKE_TIMEOUT),
            config.limits,
        ))
    }

    pub fn new(mode: RateLimitMode, bucket: RequestRateBucket, limits: RequestRateLimits) -> Self {
        tracing::info!(
            mode = mode.as_str(),
            default_rps = limits.default_rps(),
            routes = limits.route_count(),
            "request rate limits configured"
        );
        if mode == RateLimitMode::Off {
            return Self::default();
        }
        Self {
            inner: Some(Arc::new(Inner {
                mode,
                key_prefix: KEY_PREFIX.to_owned(),
                bucket,
                limits,
            })),
        }
    }
}

#[cfg(test)]
impl ApiRateLimiter {
    /// Keys the buckets under `prefix` instead, so a test sharing a store
    /// with other runs starts from full buckets.
    pub(crate) fn with_key_prefix(mut self, prefix: &str) -> Self {
        if let Some(inner) = self.inner.as_mut().and_then(Arc::get_mut) {
            inner.key_prefix = prefix.to_owned();
        }
        self
    }
}

pub(super) async fn limit_request_rate(
    State(limiter): State<ApiRateLimiter>,
    request: Request,
    next: Next,
) -> Response {
    let Some(inner) = &limiter.inner else {
        return next.run(request).await;
    };
    let matched = request
        .extensions()
        .get::<MatchedPath>()
        .map(MatchedPath::as_str);
    let route = request_route(request.method(), request.uri().path(), matched);
    let (key, quota) = inner.limits.bucket(&inner.key_prefix, &route);
    // Fails open: a store error admits.
    let (decision, wait) = match charge(&inner.bucket, &[(&key, quota)]).await {
        Ok(Taken::Admitted) => ("admitted", None),
        Ok(Taken::Refused { wait }) => ("rejected", Some(wait)),
        Err(error) => {
            tracing::warn!(%error, route, "request rate limit store failed; admitting");
            ("store_unavailable", None)
        }
    };
    pplx_space_metrics_emit::counter(
        "sandbox.api.rate_limit.decision",
        1,
        &[
            pplx_space_metrics_emit::tag("route", &route),
            pplx_space_metrics_emit::tag("mode", inner.mode.as_str()),
            pplx_space_metrics_emit::tag("decision", decision),
        ],
    );
    match wait {
        Some(wait) if inner.mode == RateLimitMode::Enforce => {
            refused_response(request.headers(), request.uri().path(), retry_after(wait))
        }
        _ => next.run(request).await,
    }
}

/// The `Retry-After` for a bucket that has capacity after `wait`: whole
/// seconds, rounded up, from 1 to 3600.
pub(super) fn retry_after(wait: Duration) -> Duration {
    let secs = wait
        .as_secs()
        .saturating_add(u64::from(wait.subsec_nanos() > 0));
    Duration::from_secs(secs.clamp(1, 3600))
}

/// The request's route key: its method and the route template the
/// `http.server` span records as `http.route`, such as
/// `POST /v2/sandboxes/{sandboxID}/connect` or, for a native action route,
/// `POST /v1/sandboxes/{sandbox_id}:wake`.
/// Requests that match no route share [`UNMATCHED_ROUTE_KEY`], so their raw
/// paths never become keys or metric tags.
///
/// A matched path still takes any method and an extension method still
/// reaches auth, so every extension method shares one `_OTHER` key per route
/// (OpenTelemetry's spelling): limited, without letting a caller mint keys
/// and metric tags.
pub(super) fn request_route(method: &Method, raw_path: &str, matched: Option<&str>) -> String {
    let Some(matched) = matched else {
        return UNMATCHED_ROUTE_KEY.to_owned();
    };
    let label = match *method {
        Method::GET
        | Method::HEAD
        | Method::POST
        | Method::PUT
        | Method::PATCH
        | Method::DELETE
        | Method::OPTIONS
        | Method::CONNECT
        | Method::TRACE => method.as_str(),
        _ => "_OTHER",
    };
    let (_, route) =
        ApiHttpSpanMetadata.span_path_and_route(method, &HeaderMap::new(), raw_path, Some(matched));
    format!("{label} {route}")
}

/// A refusal in the error shape of the API the path belongs to: native under
/// `/v1` and `/api/v1`, ECW everywhere else, including ECW's template file
/// upload callback, whose path also starts `v1` once its `/e2b/api` mount is
/// stripped. A native refusal never reaches the native routes' request-id
/// layer, so it is given its id here, as that layer would.
fn refused_response(headers: &HeaderMap, raw_path: &str, retry_after: Duration) -> Response {
    let segments = raw_path
        .trim_matches('/')
        .split('/')
        .filter(|segment| !segment.is_empty())
        .collect::<Vec<_>>();
    let native = match normalized_route_segments(&segments) {
        ["v1", "internal", "e2b-files", ..] => false,
        ["v1", ..] => true,
        _ => false,
    };
    if native {
        respond_with_public_request_id(headers, || {
            PublicApiError::rate_limited(SERVER_RATE_LIMIT_MESSAGE)
                .with_retry_after(retry_after)
                .into_response()
        })
    } else {
        E2bApiError::server_rate_limited()
            .with_retry_after(retry_after)
            .into_response()
    }
}

const SERVER_RATE_LIMIT_MESSAGE: &str = "Server rate limit: the sandbox platform is shedding load \
     to protect shared cluster capacity. Not specific to your client — retry with backoff.";

/// The admin API's handle on the stored limits: none unless the process names
/// a ConfigMap, which takes a build with the `kubernetes` feature.
#[derive(Clone, Default)]
pub struct RateLimitSettings {
    #[cfg(feature = "kubernetes")]
    store: Option<pplx_space_request_rate_limits_configmap::LimitsStore>,
}

impl RateLimitSettings {
    #[cfg(feature = "kubernetes")]
    pub async fn from_env() -> Result<Self, String> {
        use pplx_space_request_rate_limits_configmap::LimitsStore;
        let Some(config) = LimitsStoreConfig::from_env().map_err(|error| error.to_string())? else {
            return Ok(Self::default());
        };
        Ok(Self {
            store: Some(LimitsStore::connect(config).await?),
        })
    }

    #[cfg(not(feature = "kubernetes"))]
    pub async fn from_env() -> Result<Self, String> {
        match LimitsStoreConfig::from_env().map_err(|error| error.to_string())? {
            Some(_) => Err(format!(
                "{CONFIGMAP_ENV} needs a build with the kubernetes feature"
            )),
            None => Ok(Self::default()),
        }
    }

    #[cfg(feature = "kubernetes")]
    pub fn store(&self) -> Option<&pplx_space_request_rate_limits_configmap::LimitsStore> {
        self.store.as_ref()
    }
}

#[cfg(test)]
mod tests;
