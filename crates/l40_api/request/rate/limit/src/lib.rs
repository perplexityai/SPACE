//! Cluster-wide request-rate limits, applied by one middleware in front of
//! every public route of a service so its handlers never see them. space-api
//! and space-data-plane each run one, with their own limits, mode and
//! buckets; [`RateLimitedService`] names which.
//!
//! A limit is one Datadog resource name and one number ([`RateLimit`]): a
//! limit of 400 on `post_/v2/sandboxes/_sandboxid_/connect` with a default
//! of 1000 caps connect at 400 requests per second across the whole
//! cluster, and every other endpoint at 1000 each. The resource name is the
//! one APM shows for the endpoint, the method and axum route template the
//! `http.server` span records; the span's own spelling
//! (`POST /v2/sandboxes/{sandboxID}/connect`) works too, since both are
//! normalized with [`normalize_route`], Datadog's tag rules. Every endpoint
//! not listed gets the `default` limit, [`DEFAULT_RPS`] unless the config
//! sets one, so every public endpoint is always capped and no limit can be
//! zero.
//!
//! Each limit is a token bucket in Redis, shared by every replica of the
//! service, so the cap holds however many replicas the autoscaler runs. The
//! bucket refills at the limit and holds at most one second of it, so short
//! bursts up to the limit pass and nothing above it does.
//!
//! # Scope
//!
//! A limit is per sandbox by default: a request that names a sandbox (in its
//! path, or an ECW sandbox host) charges a bucket of its own for that sandbox
//! and endpoint, so one sandbox's traffic cannot spend another's, and the keys
//! spread over the store's shards instead of one key per endpoint. A request
//! that names no sandbox, such as a create or a list, charges the endpoint's
//! cluster-wide bucket. A limit listed with `"scope": "cluster"` always
//! charges the cluster-wide bucket, so it caps the endpoint's total however
//! many sandboxes the requests name.
//!
//! The sandbox id is the caller's, read before auth, so a caller naming a new
//! id each time gets a new bucket each time. A per-sandbox limit bounds what
//! one sandbox sees; only a cluster limit bounds the endpoint's total.
//!
//! Limits are blunt: they don't look at what the request would do, so a
//! limit on connect also sheds connects to running sandboxes once it is
//! spent. Size them above normal peak traffic.
//!
//! Like the admission limiters it fails open at run time: on any store error,
//! or when a take exceeds [`TAKE_TIMEOUT`], it admits. A stalled shard costs
//! the requests whose keys it owns at most that timeout each.
//!
//! The resource name's method is the one axum dispatches: `HEAD` is charged
//! to `GET`, whose handler serves it, and any method outside the standard set
//! to `OTHER`, so a caller cannot mint a bucket per invented method.
//!
//! Each decision emits the service's decision counter
//! (`sandbox.api.rate_limit.decision` or `data_plane.rate_limit.decision`),
//! tagged `resource_name`, `scope` (`sandbox` or `cluster`, the bucket the
//! request charged), `mode` and `decision` (`admitted`, `rejected` or
//! `store_unavailable`).
//!
//! A per-tenant scope would add the tenant to [`RateLimitRequest`] and to the
//! bucket key; handlers don't change.

use std::{collections::HashMap, sync::Arc, time::Duration};

use pplx_space_sandbox_admission_store::{RequestRateBucket, TokenOutcome, request_rate_key};
pub use pplx_space_sandbox_model::SandboxId;

use rand::RngExt as _;

/// The service a limiter guards. It picks the service's configuration
/// variables, the namespace of its bucket keys and its decision metric, so
/// space-api and space-data-plane limit independently over one store.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RateLimitedService {
    /// space-api's public routes.
    Api,
    /// space-data-plane's routes: envd and Native files, process and session
    /// traffic, and sandbox service-port proxying.
    DataPlane,
}

impl RateLimitedService {
    /// The service segment of its bucket keys.
    const fn key_namespace(self) -> &'static str {
        match self {
            Self::Api => "api",
            Self::DataPlane => "data_plane",
        }
    }

    const fn decision_metric(self) -> &'static str {
        match self {
            Self::Api => "sandbox.api.rate_limit.decision",
            Self::DataPlane => "data_plane.rate_limit.decision",
        }
    }
}

/// Bound on one bucket take. Every public request waits on it, so a stalled
/// store must cost little before the request is admitted anyway; an
/// in-region take is well under a millisecond.
pub const TAKE_TIMEOUT: Duration = Duration::from_millis(50);

/// The method a request's bucket is charged to: the one axum dispatches it
/// to. `HEAD` runs the `GET` handler; a method outside the standard set
/// reaches only the method fallback, and axum matches methods
/// case-sensitively, so `get` is one of them. Those share `OTHER`.
pub fn limit_method(method: &str) -> &'static str {
    match method {
        "GET" | "HEAD" => "GET",
        "POST" => "POST",
        "PUT" => "PUT",
        "PATCH" => "PATCH",
        "DELETE" => "DELETE",
        "OPTIONS" => "OPTIONS",
        _ => "OTHER",
    }
}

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
}

/// Which bucket a limit charges.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum LimitScope {
    /// One bucket per sandbox and endpoint when the request names a sandbox;
    /// the endpoint's cluster-wide bucket when it names none.
    #[default]
    Sandbox,
    /// One bucket per endpoint for the whole cluster, whatever sandbox the
    /// request names.
    Cluster,
}

impl LimitScope {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Sandbox => "sandbox",
            Self::Cluster => "cluster",
        }
    }
}

/// Each endpoint's limit when neither it nor `default` is listed.
pub const DEFAULT_RPS: f64 = 1000.0;
const _: () = assert!(DEFAULT_RPS > 0.0, "the default must not shut endpoints");

/// One endpoint's cap: `rps` requests per second for the normalized resource
/// name `route`, per sandbox or across the cluster as `scope` says.
#[derive(Debug, Clone, PartialEq)]
pub struct RateLimit {
    pub route: String,
    pub rps: f64,
    pub scope: LimitScope,
}

/// Every endpoint's limit: its own when listed, `default_rps` per sandbox
/// otherwise.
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

/// What the limiter knows about a request. Per-tenant scopes add the tenant
/// here.
#[derive(Debug, Clone, Copy)]
pub struct RateLimitRequest<'a> {
    /// The request's Datadog resource name, already passed through
    /// [`normalize_route`], such as `post_/v2/sandboxes/_sandboxid_/connect`.
    pub route: &'a str,
    /// The sandbox the request names, if it names one. Unverified: it is read
    /// before auth.
    pub sandbox_id: Option<SandboxId>,
}

/// The request was refused: retry no sooner than `retry_after`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RateLimited {
    pub retry_after: Duration,
}

struct Limits {
    service: RateLimitedService,
    mode: RateLimitMode,
    default_rps: f64,
    /// Listed limits by normalized resource name.
    endpoints: HashMap<String, (f64, LimitScope)>,
    bucket: RequestRateBucket,
    /// Prefix of the bucket keys' scope segment; empty in service, and each
    /// test's own so tests can share a Redis.
    key_prefix: String,
}

/// The bucket one request charges.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BucketScope {
    Cluster,
    Sandbox(SandboxId),
}

impl BucketScope {
    pub const fn limit_scope(self) -> LimitScope {
        match self {
            Self::Cluster => LimitScope::Cluster,
            Self::Sandbox(_) => LimitScope::Sandbox,
        }
    }
}

#[derive(Clone)]
pub struct RequestRateLimiter {
    limits: Option<Arc<Limits>>,
}

impl RequestRateLimiter {
    /// Limits over `bucket`.
    pub fn with_bucket(
        service: RateLimitedService,
        mode: RateLimitMode,
        limits: RateLimits,
        bucket: RequestRateBucket,
    ) -> Self {
        Self::with_bucket_and_key_prefix(service, mode, limits, bucket, "")
    }

    /// [`Self::with_bucket`] with every bucket key's scope segment prefixed
    /// by `key_prefix`, so concurrent tests can share one Redis.
    pub fn with_bucket_and_key_prefix(
        service: RateLimitedService,
        mode: RateLimitMode,
        limits: RateLimits,
        bucket: RequestRateBucket,
        key_prefix: &str,
    ) -> Self {
        if mode == RateLimitMode::Off {
            return Self::disabled();
        }
        tracing::info!(
            service = service.key_namespace(),
            default_rps = limits.default_rps,
            mode = mode.as_str(),
            "request rate limit default configured"
        );
        for limit in &limits.endpoints {
            tracing::info!(
                service = service.key_namespace(),
                resource_name = %limit.route,
                rps = limit.rps,
                scope = limit.scope.as_str(),
                mode = mode.as_str(),
                "request rate limit configured"
            );
        }
        Self {
            limits: Some(Arc::new(Limits {
                service,
                mode,
                default_rps: limits.default_rps,
                endpoints: limits
                    .endpoints
                    .into_iter()
                    .map(|limit| (limit.route, (limit.rps, limit.scope)))
                    .collect(),
                bucket,
                key_prefix: key_prefix.to_string(),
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

    /// Take one token from the bucket the request charges: its sandbox's for
    /// the endpoint under a per-sandbox limit when it names a sandbox, the
    /// endpoint's cluster-wide one otherwise, at the endpoint's listed limit or
    /// the default. Refuses only in [`RateLimitMode::Enforce`] when it is
    /// spent; admits on any store error or timeout.
    pub async fn check(&self, request: &RateLimitRequest<'_>) -> Result<(), RateLimited> {
        let Some(limits) = &self.limits else {
            return Ok(());
        };
        let (rps, scope) = limits
            .endpoints
            .get(request.route)
            .copied()
            .unwrap_or((limits.default_rps, LimitScope::Sandbox));
        let bucket = match (scope, request.sandbox_id) {
            (LimitScope::Sandbox, Some(sandbox_id)) => BucketScope::Sandbox(sandbox_id),
            _ => BucketScope::Cluster,
        };
        let key = bucket_key(limits.service, &limits.key_prefix, bucket, request.route);
        let (decision, refused) = match limits.bucket.take(&key, rps, burst(rps)).await {
            Ok(TokenOutcome::Admitted { .. }) => (metrics::Decision::Admitted, None),
            Ok(TokenOutcome::RateLimited { remaining }) => (
                metrics::Decision::Rejected,
                Some(RateLimited {
                    retry_after: retry_after(remaining, rps),
                }),
            ),
            Err(error) => {
                tracing::debug!(%error, resource_name = request.route, "request rate limit store unavailable; admitting");
                (metrics::Decision::StoreUnavailable, None)
            }
        };
        metrics::decision(
            limits.service,
            request.route,
            bucket.limit_scope(),
            limits.mode,
            decision,
        );
        match (limits.mode, refused) {
            (RateLimitMode::Enforce, Some(refused)) => Err(refused),
            _ => Ok(()),
        }
    }
}

/// The Redis key of `service`'s bucket for `route` in `scope`, such as
/// `space:data_plane:rate_limit:cluster:post_/files` or
/// `space:api:rate_limit:sandbox:<uuid>:post_/v2/sandboxes/_sandboxid_/connect`.
/// `key_prefix` is empty in service.
pub fn bucket_key(
    service: RateLimitedService,
    key_prefix: &str,
    scope: BucketScope,
    route: &str,
) -> String {
    let scope = match scope {
        BucketScope::Cluster => format!("{key_prefix}cluster"),
        BucketScope::Sandbox(sandbox_id) => format!("{key_prefix}sandbox:{sandbox_id}"),
    };
    request_rate_key(service.key_namespace(), &scope, route)
}

/// Smallest `Retry-After` the header can carry: delay-seconds is an integer.
pub const RETRY_AFTER_FLOOR: Duration = Duration::from_secs(1);
/// Largest wait a refusal names before its jitter, for limits under one
/// token an hour.
const RETRY_AFTER_CAP: Duration = Duration::from_secs(60 * 60);
/// Upper end of the whole-second jitter added to every refusal, so callers
/// shed together don't retry together.
pub const RETRY_AFTER_JITTER: Duration = Duration::from_secs(4);

/// The `Retry-After` for a refusal by a bucket left with `remaining` tokens
/// that refills at `rps`: the first whole second the missing token exists,
/// floored at [`RETRY_AFTER_FLOOR`] and capped at an hour, plus 0 to
/// [`RETRY_AFTER_JITTER`] of jitter, drawn per refusal.
fn retry_after(remaining: f64, rps: f64) -> Duration {
    let wait = (1.0 - remaining) / rps;
    let earliest = if wait <= 0.0 {
        0
    } else {
        // Round a partial second up so the hint doesn't fall due before the
        // token exists. NaN, infinity or a wait too long for a `Duration`
        // saturate to the cap.
        Duration::try_from_secs_f64(wait)
            .map(|wait| wait.as_secs() + u64::from(wait.subsec_nanos() > 0))
            .unwrap_or(u64::MAX)
    };
    let earliest = earliest.clamp(RETRY_AFTER_FLOOR.as_secs(), RETRY_AFTER_CAP.as_secs());
    let jitter = rand::rng().random_range(0..=RETRY_AFTER_JITTER.as_secs());
    Duration::from_secs(earliest + jitter)
}

mod metrics {
    use pplx_space_metrics_emit::{counter, tag};

    use super::{LimitScope, RateLimitMode, RateLimitedService};

    #[derive(Debug, Clone, Copy)]
    pub(super) enum Decision {
        Admitted,
        Rejected,
        StoreUnavailable,
    }

    pub(super) fn decision(
        service: RateLimitedService,
        route: &str,
        scope: LimitScope,
        mode: RateLimitMode,
        decision: Decision,
    ) {
        let decision = match decision {
            Decision::Admitted => "admitted",
            Decision::Rejected => "rejected",
            Decision::StoreUnavailable => "store_unavailable",
        };
        counter(
            service.decision_metric(),
            1,
            &[
                tag("resource_name", route),
                tag("scope", scope.as_str()),
                tag("mode", mode.as_str()),
                tag("decision", decision),
            ],
        );
    }
}

mod config;

pub use config::{
    DEFAULT_KEY, MIN_RPS, RateLimitConfigError, RequestRateLimitConfig, parse_limits,
};

#[cfg(test)]
mod tests;
