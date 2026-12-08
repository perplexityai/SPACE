//! Cluster-wide request-rate limits, applied by one middleware in front of
//! every public route of a service so its handlers never see them. space-api
//! and space-data-plane each run one, with their own limits, mode and
//! buckets; [`RateLimitedService`] names which.
//!
//! A limit is one Datadog resource name and one number:
//!
//! ```text
//! SPACE_API_RATE_LIMITS='{"default": 1000, "post_/v2/sandboxes/_sandboxid_/connect": 400}'
//! ```
//!
//! Connect is then capped at 400 requests per second across the whole
//! cluster, and every other endpoint at 1000 each. The resource name is the
//! one APM shows for the endpoint, the method and axum route template the
//! `http.server` span records; the span's own spelling
//! (`POST /v2/sandboxes/{sandboxID}/connect`) works too, since both are
//! normalized with [`normalize_route`], Datadog's tag rules. Every endpoint
//! not listed gets the `default` limit, [`DEFAULT_RPS`] unless the config
//! sets one, so every public endpoint is always capped and no limit can be
//! zero.
//!
//! Each endpoint is one token bucket in Redis, shared by every replica of
//! the service, so the cap holds however many replicas the autoscaler runs.
//! The bucket refills at the limit and holds at most one second of it, so
//! short bursts up to the limit pass and nothing above it does.
//!
//! Limits are blunt: they don't look at what the request would do, so a
//! limit on connect also sheds connects to running sandboxes once it is
//! spent. Size them above normal peak traffic.
//!
//! # Configuration
//!
//! Each service reads its own two variables, `SPACE_API_*` for space-api and
//! `SPACE_DATA_PLANE_*` for space-data-plane (see [`RateLimitedService`]):
//!
//! - `SPACE_API_RATE_LIMITS` / `SPACE_DATA_PLANE_RATE_LIMITS`: a JSON object
//!   from resource name to requests per second, plus an optional `default`
//!   for every endpoint not listed. Unset or empty means the built-in default
//!   for every endpoint; so does an invalid value, which is logged.
//! - `SPACE_API_RATE_LIMIT_MODE` / `SPACE_DATA_PLANE_RATE_LIMIT_MODE`:
//!   `observe`, `enforce` or `off`. Unset, space-api observes and
//!   space-data-plane is off: its service-port traffic would charge one key
//!   on one shard, so it starts only when set. `observe` charges the
//!   buckets and reports what it would refuse, but admits everything, so a
//!   limit can be checked against real traffic before it is enforced.
//!   Because it charges exactly as `enforce` would, its rejected count is the
//!   count `enforce` would refuse.
//! - `SPACE_SHARED_VALKEY_URL`, shared by both: the buckets' store, the
//!   cluster-mode-enabled shared Valkey, through its configuration endpoint.
//!   Each endpoint's bucket is one key, so the endpoints spread across its
//!   shards, and the two services' keys never collide. Unset means no limits.
//!
//! Like the admission limiters it fails open: with no usable store, on any
//! store error, or when a take exceeds [`TAKE_TIMEOUT`], it admits. After
//! [`BREAKER_FAILURES`] such failures in a row it stops asking the store for
//! [`BREAKER_OPEN`] and admits at once, so a stalled shard neither adds the
//! take timeout to every request nor gets a queue of takes it cannot serve.
//!
//! The resource name's method is the one axum dispatches: `HEAD` is charged
//! to `GET`, whose handler serves it, and any method outside the standard set
//! to `OTHER`, so a caller cannot mint a bucket per invented method.
//!
//! Each decision emits the service's decision counter
//! (`sandbox.api.rate_limit.decision` or `data_plane.rate_limit.decision`),
//! tagged `resource_name`, `mode` and `decision` (`admitted`, `rejected` or
//! `store_unavailable`).
//!
//! Every limit is cluster-wide today. A per-tenant cap would add the tenant
//! to [`RateLimitRequest`] and to the bucket key; handlers don't change.

use std::{
    collections::{BTreeMap, HashMap},
    sync::{
        Arc, LazyLock,
        atomic::{AtomicU32, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use pplx_space_sandbox_admission_store::{RequestRateBucket, TokenOutcome, request_rate_key};

use rand::RngExt as _;

const STORE_URL_ENV: &str = "SPACE_SHARED_VALKEY_URL";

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
    pub const fn limits_env(self) -> &'static str {
        match self {
            Self::Api => "SPACE_API_RATE_LIMITS",
            Self::DataPlane => "SPACE_DATA_PLANE_RATE_LIMITS",
        }
    }

    pub const fn mode_env(self) -> &'static str {
        match self {
            Self::Api => "SPACE_API_RATE_LIMIT_MODE",
            Self::DataPlane => "SPACE_DATA_PLANE_RATE_LIMIT_MODE",
        }
    }

    /// The service segment of its bucket keys.
    const fn key_namespace(self) -> &'static str {
        match self {
            Self::Api => "api",
            Self::DataPlane => "data_plane",
        }
    }

    /// The mode when its variable is unset. space-data-plane's service-port
    /// traffic charges one key, which one shard serves, so it must be turned
    /// on deliberately.
    const fn default_mode(self) -> RateLimitMode {
        match self {
            Self::Api => RateLimitMode::Observe,
            Self::DataPlane => RateLimitMode::Off,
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

/// Store failures in a row, timeouts included, that open the breaker.
pub const BREAKER_FAILURES: u32 = 3;
/// How long an open breaker admits without asking the store. The first take
/// after it probes the store again.
pub const BREAKER_OPEN: Duration = Duration::from_secs(1);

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

    fn parse(env: &str, value: Option<&str>, unset: Self) -> Self {
        match value.map(str::trim).filter(|value| !value.is_empty()) {
            None => unset,
            Some("observe") => Self::Observe,
            Some("enforce") => Self::Enforce,
            Some("off") => Self::Off,
            Some(other) => {
                tracing::warn!(
                    value = other,
                    env,
                    "unknown rate limit mode; rate limits run in observe mode"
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

/// The smallest limit accepted. A bucket's key lives for its refill time plus
/// ten seconds, and a slower limit would push that past what the store can
/// expire.
pub const MIN_RPS: f64 = 0.001;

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
    pub service: RateLimitedService,
    pub mode: RateLimitMode,
    pub limits: RateLimits,
    pub redis_url: Option<String>,
}

impl RequestRateLimitConfig {
    pub fn from_env(service: RateLimitedService) -> Self {
        let limits = std::env::var(service.limits_env()).ok();
        let limits = match parse_limits(limits.as_deref().unwrap_or_default()) {
            Ok(limits) => limits,
            Err(error) => {
                tracing::error!(
                    %error,
                    env = service.limits_env(),
                    "invalid rate limits; every endpoint gets the built-in default of {DEFAULT_RPS} rps"
                );
                RateLimits::default()
            }
        };
        Self {
            service,
            mode: RateLimitMode::parse(
                service.mode_env(),
                std::env::var(service.mode_env()).ok().as_deref(),
                service.default_mode(),
            ),
            limits,
            redis_url: std::env::var(STORE_URL_ENV)
                .ok()
                .map(|url| url.trim().to_string())
                .filter(|url| !url.is_empty()),
        }
    }
}

/// Parse `SPACE_API_RATE_LIMITS` or `SPACE_DATA_PLANE_RATE_LIMITS`: `{"default": <rps>, "<resource name>":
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
        if !(rps.is_finite() && rps >= MIN_RPS) {
            return Err(format!(
                "{listed}: the limit must be a number of at least {MIN_RPS}"
            ));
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
    service: RateLimitedService,
    mode: RateLimitMode,
    default_rps: f64,
    /// Listed limits by normalized resource name.
    endpoints: HashMap<String, f64>,
    bucket: RequestRateBucket,
    /// The bucket keys' scope segment; tests use their own to share a Redis.
    scope: String,
    breaker: Breaker,
}

/// Process start, the origin of [`Breaker::open_until`].
static EPOCH: LazyLock<Instant> = LazyLock::new(Instant::now);

fn now_nanos() -> u64 {
    u64::try_from(EPOCH.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

/// Stops asking a failing store: [`BREAKER_FAILURES`] failures in a row open
/// it for [`BREAKER_OPEN`]. One per limiter, so one per replica.
#[derive(Default)]
struct Breaker {
    failures: AtomicU32,
    /// While [`now_nanos`] is below this the breaker is open; 0 when closed.
    open_until: AtomicU64,
}

impl Breaker {
    fn is_open(&self) -> bool {
        now_nanos() < self.open_until.load(Ordering::Relaxed)
    }

    fn succeeded(&self) {
        self.failures.store(0, Ordering::Relaxed);
    }

    /// Records a failure; returns whether this one opened the breaker.
    fn failed(&self) -> bool {
        if self.failures.fetch_add(1, Ordering::Relaxed) + 1 < BREAKER_FAILURES {
            return false;
        }
        self.failures.store(0, Ordering::Relaxed);
        let open_for = u64::try_from(BREAKER_OPEN.as_nanos()).unwrap_or(u64::MAX);
        self.open_until
            .store(now_nanos().saturating_add(open_for), Ordering::Relaxed);
        true
    }
}

#[derive(Clone)]
pub struct RequestRateLimiter {
    limits: Option<Arc<Limits>>,
}

impl RequestRateLimiter {
    pub fn from_env(service: RateLimitedService) -> Self {
        Self::with_config(RequestRateLimitConfig::from_env(service))
    }

    pub fn with_config(config: RequestRateLimitConfig) -> Self {
        if config.mode == RateLimitMode::Off {
            return Self::disabled();
        }
        let Some(url) = config.redis_url else {
            tracing::warn!(
                service = config.service.key_namespace(),
                "{STORE_URL_ENV} is unset; request rate limits disabled"
            );
            return Self::disabled();
        };
        match RequestRateBucket::from_cluster_url(&url) {
            Ok(bucket) => Self::with_bucket(
                config.service,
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
    pub fn with_bucket(
        service: RateLimitedService,
        mode: RateLimitMode,
        limits: RateLimits,
        bucket: RequestRateBucket,
    ) -> Self {
        Self::with_bucket_in_scope(service, mode, limits, bucket, CLUSTER_SCOPE)
    }

    /// [`Self::with_bucket`] with the bucket keys under `scope` instead of
    /// the cluster's, so concurrent tests can share one Redis.
    pub fn with_bucket_in_scope(
        service: RateLimitedService,
        mode: RateLimitMode,
        limits: RateLimits,
        bucket: RequestRateBucket,
        scope: &str,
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
                    .map(|limit| (limit.route, limit.rps))
                    .collect(),
                bucket,
                scope: scope.to_string(),
                breaker: Breaker::default(),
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
        if limits.breaker.is_open() {
            metrics::decision(
                limits.service,
                request.route,
                limits.mode,
                metrics::Decision::StoreUnavailable,
            );
            return Ok(());
        }
        let key = bucket_key(limits.service, &limits.scope, request.route);
        let outcome = limits.bucket.take(&key, rps, burst(rps)).await;
        match &outcome {
            Ok(_) => limits.breaker.succeeded(),
            Err(error) => {
                if limits.breaker.failed() {
                    tracing::warn!(%error, open_for = ?BREAKER_OPEN, "request rate limit store keeps failing; admitting without it");
                }
            }
        }
        let (decision, refused) = match outcome {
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
        metrics::decision(limits.service, request.route, limits.mode, decision);
        match (limits.mode, refused) {
            (RateLimitMode::Enforce, Some(refused)) => Err(refused),
            _ => Ok(()),
        }
    }
}

/// The Redis key of `service`'s bucket for `route` within `scope`, such as
/// `space:data_plane:rate_limit:cluster:post_/files`.
pub fn bucket_key(service: RateLimitedService, scope: &str, route: &str) -> String {
    request_rate_key(service.key_namespace(), scope, route)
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

    use super::{RateLimitMode, RateLimitedService};

    #[derive(Debug, Clone, Copy)]
    pub(super) enum Decision {
        Admitted,
        Rejected,
        StoreUnavailable,
    }

    pub(super) fn decision(
        service: RateLimitedService,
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
            service.decision_metric(),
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
