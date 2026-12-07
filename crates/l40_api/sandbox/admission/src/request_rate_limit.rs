//! Cluster-wide request-rate limits for space-api, applied by one middleware
//! in front of every public route so handlers never see them.
//!
//! The middleware keys each request by its Datadog resource name: the
//! method and axum route template the `http.server` span records, such as
//! `POST /v2/sandboxes/{sandboxID}/connect`, which Datadog shows as
//! `post_/v2/sandboxes/_sandboxid_/connect`. Limits list routes in either
//! spelling: both are normalized with [`normalize_route`], Datadog's tag
//! rules, before they are compared. A request takes one token from every
//! limit that lists its route. Each limit is a token bucket in Redis shared
//! by every replica, so it holds its value however many replicas the
//! autoscaler runs.
//!
//! Limits are blunt: they don't look at what the request would do, so a
//! limit on connect also sheds connects to running sandboxes once it is
//! spent. Size them above normal peak traffic.
//!
//! # Configuration
//!
//! - `SPACE_API_RATE_LIMITS`: a JSON object of named limits, for example
//!   `{"wake":{"rps":400,"routes":["post_/v2/sandboxes/_sandboxid_/connect"]}}`.
//!   `burst` defaults to twice `rps`. The route `*` matches every request.
//!   `scope` defaults to, and today only accepts, `cluster`. Unset or empty
//!   means no limits; an invalid value is logged and also means no limits.
//! - `SPACE_API_RATE_LIMIT_MODE`: `observe` (the default), `enforce` or `off`.
//!   `observe` charges the buckets and reports what it would refuse, but
//!   admits everything, so a limit can be checked against real traffic before
//!   it is enforced. Because it charges exactly as `enforce` would, its
//!   rejected count is the count `enforce` would refuse.
//! - `SPACE_REDIS_URL`: the buckets' Redis.
//!
//! Like the admission limiters it fails open: with no usable Redis, or on any
//! Redis error, it admits.
//!
//! Each decision emits `sandbox.api.rate_limit.decision`, tagged `limit`,
//! `resource_name`, `scope`, `mode` and `decision` (`admitted`, `rejected` or
//! `store_unavailable`).
//!
//! # Scopes
//!
//! A limit's [`RateLimitScope`] picks the bucket a request charges. Today
//! every limit is cluster-wide: one bucket per limit. A per-tenant scope adds
//! a variant here and the tenant to [`RateLimitRequest`]; the bucket key then
//! carries the tenant, and neither the middleware's shape nor any handler
//! changes.

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use pplx_space_sandbox_admission_store::{RequestRateBucket, TokenOutcome, request_rate_key};
use serde::Deserialize;

use crate::cluster_admission::rate_limited_retry_after;

const LIMITS_ENV: &str = "SPACE_API_RATE_LIMITS";
const MODE_ENV: &str = "SPACE_API_RATE_LIMIT_MODE";
const REDIS_URL_ENV: &str = "SPACE_REDIS_URL";

/// The route name that matches every request.
pub const ANY_ROUTE: &str = "*";

/// Normalize a route the way Datadog normalizes tag values, so a resource
/// name copied from Datadog (`post_/v2/sandboxes/_sandboxid_/connect`) and
/// the span's own spelling (`POST /v2/sandboxes/{sandboxID}/connect`) compare
/// equal: lowercase; anything but letters, digits, `_`, `-`, `:`, `.` and `/`
/// becomes `_`; runs of `_` collapse; leading and trailing `_` are dropped.
pub fn normalize_route(route: &str) -> String {
    let mut normalized = String::with_capacity(route.len());
    for character in route.chars().flat_map(char::to_lowercase) {
        let character = if character.is_alphanumeric() || "-:./_".contains(character) {
            character
        } else {
            '_'
        };
        if character == '_' && normalized.ends_with('_') {
            continue;
        }
        normalized.push(character);
    }
    normalized.trim_matches('_').to_string()
}

/// What the limiter does with a request a spent bucket would refuse.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RateLimitMode {
    /// Don't charge or check anything.
    Off,
    /// Charge the buckets and report refusals, but admit everything.
    Observe,
    /// Charge the buckets and refuse when one is spent.
    Enforce,
}

impl RateLimitMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Observe => "observe",
            Self::Enforce => "enforce",
        }
    }

    fn parse(value: Option<&str>) -> Self {
        match value.map(str::trim).filter(|value| !value.is_empty()) {
            None | Some("observe") => Self::Observe,
            Some("enforce") => Self::Enforce,
            Some("off") => Self::Off,
            Some(other) => {
                tracing::warn!(
                    value = other,
                    "unknown {MODE_ENV}; rate limits run in observe mode"
                );
                Self::Observe
            }
        }
    }
}

/// Whose bucket a limit charges.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RateLimitScope {
    /// One bucket for the whole cluster.
    #[default]
    Cluster,
}

impl RateLimitScope {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Cluster => "cluster",
        }
    }

    fn bucket_key(self, limit: &str, _request: &RateLimitRequest<'_>) -> String {
        match self {
            Self::Cluster => request_rate_key(self.as_str(), limit),
        }
    }
}

/// One named limit: a bucket refilling at `rps` up to `burst`, charged by
/// every request to one of `routes`, each normalized by [`normalize_route`]
/// or [`ANY_ROUTE`].
#[derive(Debug, Clone, PartialEq)]
pub struct RateLimit {
    pub name: String,
    pub rps: f64,
    pub burst: f64,
    pub routes: Vec<String>,
    pub scope: RateLimitScope,
}

impl RateLimit {
    fn applies_to(&self, route: &str) -> bool {
        self.routes
            .iter()
            .any(|listed| listed == ANY_ROUTE || listed == route)
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RateLimitSpec {
    rps: f64,
    burst: Option<f64>,
    routes: Vec<String>,
    #[serde(default)]
    scope: RateLimitScope,
}

/// The limiter's settings.
#[derive(Debug, Clone, PartialEq)]
pub struct RequestRateLimitConfig {
    pub mode: RateLimitMode,
    pub limits: Vec<RateLimit>,
    pub redis_url: Option<String>,
}

impl RequestRateLimitConfig {
    pub fn from_env() -> Self {
        let limits = std::env::var(LIMITS_ENV).ok();
        let limits = match parse_limits(limits.as_deref().unwrap_or_default()) {
            Ok(limits) => limits,
            Err(error) => {
                tracing::error!(%error, "invalid {LIMITS_ENV}; no request rate limits apply");
                Vec::new()
            }
        };
        Self {
            mode: RateLimitMode::parse(std::env::var(MODE_ENV).ok().as_deref()),
            limits,
            redis_url: std::env::var(REDIS_URL_ENV)
                .ok()
                .map(|url| url.trim().to_string())
                .filter(|url| !url.is_empty()),
        }
    }
}

/// Parse `SPACE_API_RATE_LIMITS`. Blank means no limits.
pub fn parse_limits(raw: &str) -> Result<Vec<RateLimit>, String> {
    if raw.trim().is_empty() {
        return Ok(Vec::new());
    }
    let specs: BTreeMap<String, RateLimitSpec> =
        serde_json::from_str(raw).map_err(|error| error.to_string())?;
    specs
        .into_iter()
        .map(|(name, spec)| {
            if name.is_empty()
                || !name
                    .bytes()
                    .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
            {
                return Err(format!(
                    "limit name {name:?} must be lowercase letters, digits and underscores"
                ));
            }
            if !(spec.rps.is_finite() && spec.rps > 0.0) {
                return Err(format!("limit {name}: rps must be a positive number"));
            }
            let burst = spec.burst.unwrap_or(spec.rps * 2.0);
            if !(burst.is_finite() && burst >= 1.0) {
                return Err(format!("limit {name}: burst must be at least 1"));
            }
            if spec.routes.is_empty() || spec.routes.iter().any(|route| route.trim().is_empty()) {
                return Err(format!("limit {name}: routes must list at least one route"));
            }
            Ok(RateLimit {
                name,
                rps: spec.rps,
                burst,
                routes: spec
                    .routes
                    .iter()
                    .map(|route| {
                        if route == ANY_ROUTE {
                            route.clone()
                        } else {
                            normalize_route(route)
                        }
                    })
                    .collect(),
                scope: spec.scope,
            })
        })
        .collect()
}

/// What the limiter knows about a request. Per-tenant scopes add the tenant
/// here.
#[derive(Debug, Clone, Copy)]
pub struct RateLimitRequest<'a> {
    /// The request's Datadog resource name, already passed through
    /// [`normalize_route`], such as `post_/v2/sandboxes/_sandboxid_/connect`.
    pub route: &'a str,
}

/// The request was refused: retry no sooner than `retry_after`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RateLimited {
    /// The limit that refused it. With several spent, the one asking for the
    /// longest wait.
    pub limit: String,
    pub retry_after: Duration,
}

struct Limits {
    mode: RateLimitMode,
    limits: Vec<RateLimit>,
    bucket: RequestRateBucket,
}

#[derive(Clone)]
pub struct RequestRateLimiter {
    limits: Option<Arc<Limits>>,
}

impl RequestRateLimiter {
    pub fn from_env() -> Self {
        Self::with_config(RequestRateLimitConfig::from_env())
    }

    pub fn with_config(config: RequestRateLimitConfig) -> Self {
        if config.mode == RateLimitMode::Off || config.limits.is_empty() {
            return Self::disabled();
        }
        let Some(url) = config.redis_url else {
            tracing::warn!(
                "request rate limits are configured but {REDIS_URL_ENV} is unset; limits disabled"
            );
            return Self::disabled();
        };
        match RequestRateBucket::from_url(&url) {
            Ok(bucket) => Self::with_bucket(config.mode, config.limits, bucket),
            Err(error) => {
                tracing::warn!(%error, "request rate limiter could not build its Redis pool; limits disabled");
                Self::disabled()
            }
        }
    }

    /// Limits over `bucket`, without reading the environment.
    pub fn with_bucket(
        mode: RateLimitMode,
        limits: Vec<RateLimit>,
        bucket: RequestRateBucket,
    ) -> Self {
        if mode == RateLimitMode::Off || limits.is_empty() {
            return Self::disabled();
        }
        for limit in &limits {
            tracing::info!(
                limit = %limit.name,
                rps = limit.rps,
                burst = limit.burst,
                routes = ?limit.routes,
                scope = limit.scope.as_str(),
                mode = mode.as_str(),
                "request rate limit configured"
            );
        }
        Self {
            limits: Some(Arc::new(Limits {
                mode,
                limits,
                bucket,
            })),
        }
    }

    /// A limiter that admits everything without touching Redis.
    pub fn disabled() -> Self {
        Self { limits: None }
    }

    /// Whether any limit can apply, so a caller can skip naming the route.
    pub fn is_enabled(&self) -> bool {
        self.limits.is_some()
    }

    /// Take one token from every limit that lists the request's route.
    /// Refuses only in [`RateLimitMode::Enforce`] when one is spent; admits on
    /// any Redis error.
    pub async fn check(&self, request: &RateLimitRequest<'_>) -> Result<(), RateLimited> {
        let Some(limits) = &self.limits else {
            return Ok(());
        };
        let mut refused: Option<RateLimited> = None;
        for limit in limits
            .limits
            .iter()
            .filter(|limit| limit.applies_to(request.route))
        {
            let key = limit.scope.bucket_key(&limit.name, request);
            let decision = match limits.bucket.take(&key, limit.rps, limit.burst).await {
                Ok(TokenOutcome::Admitted { .. }) => metrics::Decision::Admitted,
                Ok(TokenOutcome::RateLimited { remaining }) => {
                    let retry_after = rate_limited_retry_after(remaining, limit.rps);
                    if refused
                        .as_ref()
                        .is_none_or(|refused| retry_after > refused.retry_after)
                    {
                        refused = Some(RateLimited {
                            limit: limit.name.clone(),
                            retry_after,
                        });
                    }
                    metrics::Decision::Rejected
                }
                Err(error) => {
                    tracing::debug!(%error, limit = %limit.name, "request rate limit store unavailable; admitting");
                    metrics::Decision::StoreUnavailable
                }
            };
            metrics::decision(limit, request.route, limits.mode, decision);
        }
        match (limits.mode, refused) {
            (RateLimitMode::Enforce, Some(refused)) => Err(refused),
            _ => Ok(()),
        }
    }
}

mod metrics {
    use pplx_space_metrics_emit::{counter, tag};

    use super::{RateLimit, RateLimitMode};

    #[derive(Debug, Clone, Copy)]
    pub(super) enum Decision {
        Admitted,
        Rejected,
        StoreUnavailable,
    }

    pub(super) fn decision(
        limit: &RateLimit,
        route: &str,
        mode: RateLimitMode,
        decision: Decision,
    ) {
        let decision = match decision {
            Decision::Admitted => "admitted",
            Decision::Rejected => "rejected",
            Decision::StoreUnavailable => "store_unavailable",
        };
        counter(
            "sandbox.api.rate_limit.decision",
            1,
            &[
                tag("limit", limit.name.as_str()),
                tag("resource_name", route),
                tag("scope", limit.scope.as_str()),
                tag("mode", mode.as_str()),
                tag("decision", decision),
            ],
        );
    }
}

#[cfg(test)]
mod tests;
