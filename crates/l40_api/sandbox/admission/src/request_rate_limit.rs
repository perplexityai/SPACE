//! Cluster-wide request-rate limits for space-api, applied by one middleware
//! in front of every public route so handlers never see them.
//!
//! A limit is one Datadog resource name and one number:
//!
//! ```text
//! SPACE_API_RATE_LIMITS='{"default": 1000, "post_/v2/sandboxes/_sandboxid_/connect": 400}'
//! ```
//!
//! Connect is then capped at 400 requests per second across the whole
//! cluster, and every other endpoint at 1000 each. The resource name is the one APM shows for the endpoint, the
//! method and axum route template the `http.server` span records; the span's
//! own spelling (`POST /v2/sandboxes/{sandboxID}/connect`) works too, since
//! both are normalized with [`normalize_route`], Datadog's tag rules. Every
//! endpoint not listed gets the `default` limit, [`DEFAULT_RPS`] unless the
//! config sets one, so every public endpoint is always capped and no limit
//! can be zero.
//!
//! Each listed endpoint is one token bucket in Redis, shared by every
//! replica, so the cap holds however many replicas the autoscaler runs. The
//! bucket refills at the limit and holds at most one second of it, so short
//! bursts up to the limit pass and nothing above it does.
//!
//! Limits are blunt: they don't look at what the request would do, so a
//! limit on connect also sheds connects to running sandboxes once it is
//! spent. Size them above normal peak traffic.
//!
//! # Configuration
//!
//! - `SPACE_API_RATE_LIMITS`: a JSON object from resource name to requests
//!   per second, plus an optional `default` for every endpoint not listed.
//!   Unset or empty means the built-in default for every endpoint; so does
//!   an invalid value, which is logged.
//! - `SPACE_API_RATE_LIMIT_MODE`: `observe` (the default), `enforce` or `off`.
//!   `observe` charges the buckets and reports what it would refuse, but
//!   admits everything, so a limit can be checked against real traffic before
//!   it is enforced. Because it charges exactly as `enforce` would, its
//!   rejected count is the count `enforce` would refuse.
//! - `SPACE_SHARED_VALKEY_URL`: the buckets' store, the cluster-mode-enabled
//!   shared Valkey, through its configuration endpoint. Each endpoint's bucket
//!   is one key, so the endpoints spread across its shards. Unset means no
//!   limits.
//!
//! Like the admission limiters it fails open: with no usable store, on any
//! store error, or when a take exceeds [`TAKE_TIMEOUT`], it admits.
//!
//! Each decision emits
//! `sandbox.api.rate_limit.decision`, tagged `resource_name`, `mode` and
//! `decision` (`admitted`, `rejected` or `store_unavailable`).
//!
//! Every limit is cluster-wide today. A per-tenant cap would add the tenant
//! to [`RateLimitRequest`] and to the bucket key; handlers don't change.

use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
    time::Duration,
};

use pplx_space_sandbox_admission_store::{RequestRateBucket, TokenOutcome, request_rate_key};

use crate::cluster_admission::rate_limited_retry_after;

const LIMITS_ENV: &str = "SPACE_API_RATE_LIMITS";
const MODE_ENV: &str = "SPACE_API_RATE_LIMIT_MODE";
const STORE_URL_ENV: &str = "SPACE_SHARED_VALKEY_URL";

/// Bound on one bucket take. Every public request waits on it, so a stalled
/// store must cost little before the request is admitted anyway; an
/// in-region take is well under a millisecond.
pub const TAKE_TIMEOUT: Duration = Duration::from_millis(50);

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

/// Every bucket is cluster-wide today; the key leaves room for a tenant.
const CLUSTER_SCOPE: &str = "cluster";

/// The `SPACE_API_RATE_LIMITS` key that sets the limit for every endpoint
/// not listed. No resource name collides with it: they all start with the
/// method.
pub const DEFAULT_KEY: &str = "default";

/// Each endpoint's limit when neither it nor `default` is listed.
pub const DEFAULT_RPS: f64 = 1000.0;
const _: () = assert!(DEFAULT_RPS > 0.0, "the default must not shut endpoints");

/// One endpoint's cap: `rps` requests per second across the cluster for the
/// normalized resource name `route`.
#[derive(Debug, Clone, PartialEq)]
pub struct RateLimit {
    pub route: String,
    pub rps: f64,
}

/// Every endpoint's limit: its own when listed, `default_rps` otherwise.
#[derive(Debug, Clone, PartialEq)]
pub struct RateLimits {
    pub default_rps: f64,
    pub endpoints: Vec<RateLimit>,
}

impl Default for RateLimits {
    fn default() -> Self {
        Self {
            default_rps: DEFAULT_RPS,
            endpoints: Vec::new(),
        }
    }
}

/// The bucket holds one second of the limit, and at least one token.
fn burst(rps: f64) -> f64 {
    rps.max(1.0)
}

/// The limiter's settings.
#[derive(Debug, Clone, PartialEq)]
pub struct RequestRateLimitConfig {
    pub mode: RateLimitMode,
    pub limits: RateLimits,
    pub redis_url: Option<String>,
}

impl RequestRateLimitConfig {
    pub fn from_env() -> Self {
        let limits = std::env::var(LIMITS_ENV).ok();
        let limits = match parse_limits(limits.as_deref().unwrap_or_default()) {
            Ok(limits) => limits,
            Err(error) => {
                tracing::error!(
                    %error,
                    "invalid {LIMITS_ENV}; every endpoint gets the built-in default of {DEFAULT_RPS} rps"
                );
                RateLimits::default()
            }
        };
        Self {
            mode: RateLimitMode::parse(std::env::var(MODE_ENV).ok().as_deref()),
            limits,
            redis_url: std::env::var(STORE_URL_ENV)
                .ok()
                .map(|url| url.trim().to_string())
                .filter(|url| !url.is_empty()),
        }
    }
}

/// Parse `SPACE_API_RATE_LIMITS`: `{"default": <rps>, "<resource name>":
/// <rps>, ...}`. Blank, or no `default`, leaves [`DEFAULT_RPS`] for unlisted
/// endpoints. Every limit must be positive, so no endpoint can be configured
/// shut. Two spellings of one resource name are refused rather than one
/// silently winning.
pub fn parse_limits(raw: &str) -> Result<RateLimits, String> {
    if raw.trim().is_empty() {
        return Ok(RateLimits::default());
    }
    let specs: BTreeMap<String, f64> =
        serde_json::from_str(raw).map_err(|error| error.to_string())?;
    let mut limits = RateLimits::default();
    let mut endpoints = BTreeMap::new();
    for (listed, rps) in specs {
        if !(rps.is_finite() && rps > 0.0) {
            return Err(format!("{listed}: the limit must be a positive number"));
        }
        if listed == DEFAULT_KEY {
            limits.default_rps = rps;
            continue;
        }
        let route = normalize_route(&listed);
        if route.is_empty() {
            return Err(format!("resource name {listed:?} is empty"));
        }
        if endpoints.insert(route.clone(), rps).is_some() {
            return Err(format!("{route} is listed twice"));
        }
    }
    limits.endpoints = endpoints
        .into_iter()
        .map(|(route, rps)| RateLimit { route, rps })
        .collect();
    Ok(limits)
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
    pub retry_after: Duration,
}

struct Limits {
    mode: RateLimitMode,
    default_rps: f64,
    /// Listed limits by normalized resource name.
    endpoints: HashMap<String, f64>,
    bucket: RequestRateBucket,
    /// The bucket keys' scope segment; tests use their own to share a Redis.
    scope: String,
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
        if config.mode == RateLimitMode::Off {
            return Self::disabled();
        }
        let Some(url) = config.redis_url else {
            tracing::warn!("{STORE_URL_ENV} is unset; request rate limits disabled");
            return Self::disabled();
        };
        match RequestRateBucket::from_cluster_url(&url) {
            Ok(bucket) => Self::with_bucket(
                config.mode,
                config.limits,
                bucket.with_timeout(TAKE_TIMEOUT),
            ),
            Err(error) => {
                tracing::warn!(%error, "request rate limiter could not build its store client; limits disabled");
                Self::disabled()
            }
        }
    }

    /// Limits over `bucket`, without reading the environment.
    pub fn with_bucket(mode: RateLimitMode, limits: RateLimits, bucket: RequestRateBucket) -> Self {
        Self::with_bucket_in_scope(mode, limits, bucket, CLUSTER_SCOPE)
    }

    /// [`Self::with_bucket`] with the bucket keys under `scope` instead of
    /// the cluster's, so concurrent tests can share one Redis.
    pub fn with_bucket_in_scope(
        mode: RateLimitMode,
        limits: RateLimits,
        bucket: RequestRateBucket,
        scope: &str,
    ) -> Self {
        if mode == RateLimitMode::Off {
            return Self::disabled();
        }
        tracing::info!(
            default_rps = limits.default_rps,
            mode = mode.as_str(),
            "request rate limit default configured"
        );
        for limit in &limits.endpoints {
            tracing::info!(
                resource_name = %limit.route,
                rps = limit.rps,
                mode = mode.as_str(),
                "request rate limit configured"
            );
        }
        Self {
            limits: Some(Arc::new(Limits {
                mode,
                default_rps: limits.default_rps,
                endpoints: limits
                    .endpoints
                    .into_iter()
                    .map(|limit| (limit.route, limit.rps))
                    .collect(),
                bucket,
                scope: scope.to_string(),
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

    /// Take one token from the request's endpoint bucket, at its listed
    /// limit or the default. Refuses only in [`RateLimitMode::Enforce`] when it is spent; admits on
    /// any Redis error.
    pub async fn check(&self, request: &RateLimitRequest<'_>) -> Result<(), RateLimited> {
        let Some(limits) = &self.limits else {
            return Ok(());
        };
        let rps = limits
            .endpoints
            .get(request.route)
            .copied()
            .unwrap_or(limits.default_rps);
        let key = request_rate_key(&limits.scope, request.route);
        let (decision, refused) = match limits.bucket.take(&key, rps, burst(rps)).await {
            Ok(TokenOutcome::Admitted { .. }) => (metrics::Decision::Admitted, None),
            Ok(TokenOutcome::RateLimited { remaining }) => (
                metrics::Decision::Rejected,
                Some(RateLimited {
                    retry_after: rate_limited_retry_after(remaining, rps),
                }),
            ),
            Err(error) => {
                tracing::debug!(%error, resource_name = request.route, "request rate limit store unavailable; admitting");
                (metrics::Decision::StoreUnavailable, None)
            }
        };
        metrics::decision(request.route, limits.mode, decision);
        match (limits.mode, refused) {
            (RateLimitMode::Enforce, Some(refused)) => Err(refused),
            _ => Ok(()),
        }
    }
}

mod metrics {
    use pplx_space_metrics_emit::{counter, tag};

    use super::RateLimitMode;

    #[derive(Debug, Clone, Copy)]
    pub(super) enum Decision {
        Admitted,
        Rejected,
        StoreUnavailable,
    }

    pub(super) fn decision(route: &str, mode: RateLimitMode, decision: Decision) {
        let decision = match decision {
            Decision::Admitted => "admitted",
            Decision::Rejected => "rejected",
            Decision::StoreUnavailable => "store_unavailable",
        };
        counter(
            "sandbox.api.rate_limit.decision",
            1,
            &[
                tag("resource_name", route),
                tag("mode", mode.as_str()),
                tag("decision", decision),
            ],
        );
    }
}

#[cfg(test)]
mod tests;
