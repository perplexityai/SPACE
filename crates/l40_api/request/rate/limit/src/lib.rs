//! Cluster-wide request-rate limits, applied by one middleware in front of
//! every public route of a service so its handlers never see them. space-api
//! and space-data-plane each run one, with their own limits, mode and
//! buckets; [`RateLimitedService`] names which.
//!
//! # Routes
//!
//! A limit is keyed by its route: the request's method and the router's
//! route template, the OpenTelemetry `http.route` the `http.server` span
//! already records, such as `POST /v2/sandboxes/{sandboxID}/connect`. The
//! template comes from the router (`axum::extract::MatchedPath` in both
//! services), never from the raw path, so the set of routes is fixed by the
//! code and a caller cannot mint one by probing paths. A request no route
//! matched is not limited at all. The method is the one axum dispatches
//! ([`limit_method`]). [`route_key`] builds the string; configuration lists
//! routes in that exact spelling and refuses anything else at startup.
//!
//! # Dimensions
//!
//! A route's limit ([`RouteLimit`]) sets requests per second along up to
//! three dimensions ([`LimitDimension`]), each its own token bucket:
//!
//! - `caller`: one bucket per route and credential ([`CallerKey`]), so one
//!   API key's burst cannot spend another's. The service picks the
//!   credential its route's auth checks. A request that presents none skips
//!   this dimension: a shared anonymous bucket would be one cluster-wide cap
//!   on every caller without a credential (public service-port traffic,
//!   console users signed in by the proxy), so one of them could shed all
//!   the others.
//! - `sandbox`: one bucket per route and sandbox the request names (in its
//!   path, or an ECW sandbox host). A request that names no sandbox skips
//!   this dimension.
//! - `cluster`: one bucket per route for the whole cluster, the backstop
//!   that bounds the route's total however many callers or sandboxes there
//!   are.
//!
//! A request must pass every dimension its route lists. They are taken most
//! specific first (caller, sandbox, cluster), and a refusal stops there, so
//! a caller over its own limit does not also drain the cluster bucket every
//! other caller shares. A dimension passed before a later one refused keeps
//! its charge; that only makes the refused caller's own buckets stricter.
//!
//! Every route not listed gets the `default` limit, a caller limit of
//! [`DEFAULT_RPS`] unless the config sets one, so every caller presenting a
//! credential is always capped and no limit can be zero. Requests without a
//! credential are capped only by the sandbox and cluster limits their route
//! lists.
//!
//! Each bucket lives in Redis, shared by every replica of the service, so
//! the cap holds however many replicas the autoscaler runs. A bucket refills
//! at its limit and holds at most one second of it, so short bursts up to
//! the limit pass and nothing above it does.
//!
//! # Identity
//!
//! The caller and the sandbox are read before auth, so they are unverified.
//! A caller presenting a new credential each time gets a new caller bucket
//! each time, as does one naming a new sandbox id; only the cluster
//! dimension bounds a route's total. List one on any route whose total
//! matters. The credential itself is never stored, logged or tagged: bucket
//! keys carry a 128-bit hash of it, and metrics and logs carry neither.
//!
//! Every distinct caller or sandbox is a key in the store until its bucket
//! is full again (one token's refill, at least a second), so a client
//! minting ids writes keys at its own request rate. Low sandbox or caller
//! limits keep each key longer: at the smallest, 0.001 rps, a key lives
//! about 1000 s.
//!
//! # Failure
//!
//! Like the admission limiters it fails open at run time: on any store
//! error, or when a take exceeds [`TAKE_TIMEOUT`], it admits without taking
//! the remaining dimensions. A dead store costs a request at most one
//! timeout; a slow one, up to one per dimension the route lists. After
//! [`BREAKER_FAILURES`] failures in a row the limiter stops asking the store
//! for [`BREAKER_OPEN`] and admits at once, so a stalled store does not add
//! the timeout to every request.
//!
//! Limits are blunt: they don't look at what the request would do, so a
//! limit on connect also sheds connects to running sandboxes once it is
//! spent. Size them above normal peak traffic.
//!
//! # Metrics
//!
//! Each bucket taken emits the service's decision counter
//! (`sandbox.api.rate_limit.decision` or `data_plane.rate_limit.decision`),
//! tagged `route` (the route key), `dimension`, `mode` and `decision`
//! (`admitted`, `rejected` or `store_unavailable`). Never the caller.

use std::{
    collections::HashMap,
    fmt,
    sync::{
        Arc, LazyLock,
        atomic::{AtomicU32, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use pplx_space_sandbox_admission_store::{RequestRateBucket, TokenOutcome, request_rate_key};
pub use pplx_space_sandbox_model::SandboxId;

use rand::RngExt as _;

/// The service a limiter guards. It picks the service's configuration
/// variables and its decision metric. The two share route-keyed buckets in
/// one store; no route template appears in both routers' limited routes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RateLimitedService {
    /// space-api's public routes.
    Api,
    /// space-data-plane's routes: envd and Native files, process and session
    /// traffic, and sandbox service-port proxying.
    DataPlane,
}

impl RateLimitedService {
    /// The service's name in logs.
    const fn name(self) -> &'static str {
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

/// The methods a route key can name: everything [`limit_method`] returns.
pub const LIMIT_METHODS: [&str; 7] = ["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "OTHER"];

/// The data plane's route key for traffic to a sandbox's own service port,
/// whatever its path. The sandbox app owns those paths, so one that happens
/// to match a data-plane route (`/files`) must not share that route's
/// bucket. It is the `route_class:service_port` that `data_plane.http.*`
/// metrics already tag.
pub const SERVICE_PORT_ROUTE: &str = "service_port";

/// The limits key that sets the limit for every route not listed. No route
/// key collides with it: they all start with the method.
pub const DEFAULT_KEY: &str = "default";

/// The route key of a request: `"{method} {route}"`, with the method as
/// [`limit_method`] charges it and `route` the router's template (the
/// OpenTelemetry `http.route`), such as
/// `POST /v2/sandboxes/{sandboxID}/connect`.
pub fn route_key(method: &str, route: &str) -> String {
    format!("{} {route}", limit_method(method))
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

/// One family of buckets a route's limit can charge.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LimitDimension {
    /// One bucket per route and caller credential.
    Caller,
    /// One bucket per route and sandbox the request names.
    Sandbox,
    /// One bucket per route for the whole cluster.
    Cluster,
}

impl LimitDimension {
    /// Every dimension, in the order a request is charged.
    pub const ALL: [Self; 3] = [Self::Caller, Self::Sandbox, Self::Cluster];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Caller => "caller",
            Self::Sandbox => "sandbox",
            Self::Cluster => "cluster",
        }
    }
}

/// Each route's caller limit when neither it nor `default` is listed.
pub const DEFAULT_RPS: f64 = 1000.0;
const _: () = assert!(DEFAULT_RPS > 0.0, "the default must not shut routes");

/// One route's limits in requests per second, per dimension. A dimension
/// left `None` is not charged; a listed route charges only what it lists.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct RouteLimit {
    pub caller: Option<f64>,
    pub sandbox: Option<f64>,
    pub cluster: Option<f64>,
}

impl RouteLimit {
    /// A limit of `rps` per caller only.
    pub const fn per_caller(rps: f64) -> Self {
        Self {
            caller: Some(rps),
            sandbox: None,
            cluster: None,
        }
    }

    pub const fn get(&self, dimension: LimitDimension) -> Option<f64> {
        match dimension {
            LimitDimension::Caller => self.caller,
            LimitDimension::Sandbox => self.sandbox,
            LimitDimension::Cluster => self.cluster,
        }
    }

    pub fn is_empty(&self) -> bool {
        LimitDimension::ALL
            .iter()
            .all(|dimension| self.get(*dimension).is_none())
    }
}

/// One listed route's limit. `route` is a [`route_key`] or a special key
/// the service defines.
#[derive(Debug, Clone, PartialEq)]
pub struct RateLimit {
    pub route: String,
    pub limit: RouteLimit,
}

/// Every route's limit: its own when listed, `default` otherwise.
#[derive(Debug, Clone, PartialEq)]
pub struct RateLimits {
    pub default: RouteLimit,
    pub routes: Vec<RateLimit>,
}

impl Default for RateLimits {
    fn default() -> Self {
        Self {
            default: RouteLimit::per_caller(DEFAULT_RPS),
            routes: Vec::new(),
        }
    }
}

/// The bucket holds one second of the limit, and at least one token.
fn burst(rps: f64) -> f64 {
    rps.max(1.0)
}

/// A caller's identity for its buckets: a 128-bit blake3 hash of the
/// credential it presented, so the credential itself never reaches the
/// store. The hash is unkeyed (its context is public), so anyone who can
/// read the store's keys can test a guessed credential against them; that
/// is safe only because credentials are high-entropy secrets. Unverified: it
/// is read before auth.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct CallerKey([u8; 16]);

impl CallerKey {
    /// Domain separation for the hash, so a caller key never equals a
    /// credential hash computed for any other purpose.
    const CONTEXT: &'static str = "pplx-space request-rate-limit caller 2026-12 v1";

    /// The key of `credential`, or `None` for an empty one.
    pub fn from_credential(credential: &str) -> Option<Self> {
        if credential.is_empty() {
            return None;
        }
        let hash = blake3::derive_key(Self::CONTEXT, credential.as_bytes());
        let mut key = [0; 16];
        key.copy_from_slice(&hash[..16]);
        Some(Self(key))
    }
}

impl fmt::Display for CallerKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for byte in self.0 {
            write!(f, "{byte:02x}")?;
        }
        Ok(())
    }
}

/// Opaque in debug output, so a log of a request never carries it.
impl fmt::Debug for CallerKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("CallerKey(..)")
    }
}

/// What the limiter knows about a request.
#[derive(Debug, Clone, Copy)]
pub struct RateLimitRequest<'a> {
    /// The request's route key: [`route_key`] of its method and matched
    /// route, or a special key the service defines.
    pub route: &'a str,
    /// The caller's credential key, if it presented one.
    pub caller: Option<CallerKey>,
    /// The sandbox the request names, if it names one.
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
    default: RouteLimit,
    /// Listed limits by route key.
    routes: HashMap<String, RouteLimit>,
    bucket: RequestRateBucket,
    /// Prefix of the bucket keys' scope segment; empty in service, and each
    /// test's own so tests can share a Redis.
    key_prefix: String,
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

/// The bucket one dimension of a request charges.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Bucket {
    /// The caller's.
    Caller(CallerKey),
    Sandbox(SandboxId),
    Cluster,
}

impl Bucket {
    pub const fn dimension(self) -> LimitDimension {
        match self {
            Self::Caller(_) => LimitDimension::Caller,
            Self::Sandbox(_) => LimitDimension::Sandbox,
            Self::Cluster => LimitDimension::Cluster,
        }
    }

    /// The bucket `request` charges in `dimension`, or `None` when the
    /// request has nothing to charge there: a caller limit on a request that
    /// presents no credential, or a sandbox limit on one that names no
    /// sandbox.
    fn of(dimension: LimitDimension, request: &RateLimitRequest<'_>) -> Option<Self> {
        match dimension {
            LimitDimension::Caller => request.caller.map(Self::Caller),
            LimitDimension::Sandbox => request.sandbox_id.map(Self::Sandbox),
            LimitDimension::Cluster => Some(Self::Cluster),
        }
    }
}

/// The Redis key of one bucket, such as
/// `space:rate_limit:cluster:POST /v2/sandboxes/<sandboxID>/connect`.
///
/// Its `Display` is the key. The route's `{`/`}` become `<`/`>`: Redis
/// Cluster hashes only the first `{...}` of a key when it has one, so a raw
/// template would pin every bucket of every route with a path parameter to
/// the one slot of `{sandboxID}`. The variable segments are bounded: a
/// caller is a fixed-length hash and a sandbox a uuid.
#[derive(Debug, Clone, Copy)]
pub struct RateLimitKey<'a> {
    /// Empty in service.
    pub key_prefix: &'a str,
    pub bucket: Bucket,
    pub route: &'a str,
}

impl fmt::Display for RateLimitKey<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let prefix = self.key_prefix;
        let scope = match self.bucket {
            Bucket::Caller(caller) => format!("{prefix}caller:{caller}"),
            Bucket::Sandbox(sandbox_id) => format!("{prefix}sandbox:{sandbox_id}"),
            Bucket::Cluster => format!("{prefix}cluster"),
        };
        let route = self.route.replace('{', "<").replace('}', ">");
        f.write_str(&request_rate_key(&scope, &route))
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
        let log = |route: &str, limit: &RouteLimit| {
            tracing::info!(
                service = service.name(),
                route,
                caller_rps = limit.caller,
                sandbox_rps = limit.sandbox,
                cluster_rps = limit.cluster,
                mode = mode.as_str(),
                "request rate limit configured"
            );
        };
        log(DEFAULT_KEY, &limits.default);
        for limit in &limits.routes {
            log(&limit.route, &limit.limit);
        }
        Self {
            limits: Some(Arc::new(Limits {
                service,
                mode,
                default: limits.default,
                routes: limits
                    .routes
                    .into_iter()
                    .map(|limit| (limit.route, limit.limit))
                    .collect(),
                bucket,
                key_prefix: key_prefix.to_string(),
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

    /// Take one token from each bucket the request's route limit charges,
    /// caller then sandbox then cluster, at the route's listed limit or the
    /// default. Stops at the first spent bucket, which refuses only in
    /// [`RateLimitMode::Enforce`]; stops and admits on any store error or
    /// timeout, and admits at once while the breaker is open.
    pub async fn check(&self, request: &RateLimitRequest<'_>) -> Result<(), RateLimited> {
        let Some(limits) = &self.limits else {
            return Ok(());
        };
        let limit = limits.routes.get(request.route).unwrap_or(&limits.default);
        for dimension in LimitDimension::ALL {
            let Some(rps) = limit.get(dimension) else {
                continue;
            };
            let Some(bucket) = Bucket::of(dimension, request) else {
                continue;
            };
            if limits.breaker.is_open() {
                metrics::decision(
                    limits.service,
                    request.route,
                    dimension,
                    limits.mode,
                    metrics::Decision::StoreUnavailable,
                );
                return Ok(());
            }
            let key = RateLimitKey {
                key_prefix: &limits.key_prefix,
                bucket,
                route: request.route,
            }
            .to_string();
            let outcome = limits.bucket.take(&key, rps, burst(rps)).await;
            match &outcome {
                Ok(_) => limits.breaker.succeeded(),
                Err(error) => {
                    if limits.breaker.failed() {
                        tracing::warn!(
                            %error,
                            open_for = ?BREAKER_OPEN,
                            "request rate limit store keeps failing; admitting without it"
                        );
                    }
                }
            }
            let decision = match &outcome {
                Ok(TokenOutcome::Admitted { .. }) => metrics::Decision::Admitted,
                Ok(TokenOutcome::RateLimited { .. }) => metrics::Decision::Rejected,
                Err(_) => metrics::Decision::StoreUnavailable,
            };
            metrics::decision(
                limits.service,
                request.route,
                dimension,
                limits.mode,
                decision,
            );
            match outcome {
                Ok(TokenOutcome::Admitted { .. }) => {}
                Ok(TokenOutcome::RateLimited { remaining }) => {
                    return match limits.mode {
                        RateLimitMode::Enforce => Err(RateLimited {
                            retry_after: retry_after(remaining, rps),
                        }),
                        _ => Ok(()),
                    };
                }
                Err(error) => {
                    tracing::debug!(
                        %error,
                        route = request.route,
                        dimension = dimension.as_str(),
                        "request rate limit store unavailable; admitting"
                    );
                    return Ok(());
                }
            }
        }
        Ok(())
    }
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

    use super::{LimitDimension, RateLimitMode, RateLimitedService};

    #[derive(Debug, Clone, Copy)]
    pub(super) enum Decision {
        Admitted,
        Rejected,
        StoreUnavailable,
    }

    pub(super) fn decision(
        service: RateLimitedService,
        route: &str,
        dimension: LimitDimension,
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
                tag("route", route),
                tag("dimension", dimension.as_str()),
                tag("mode", mode.as_str()),
                tag("decision", decision),
            ],
        );
    }
}

mod config;

pub use config::{MIN_RPS, RateLimitConfigError, RequestRateLimitConfig, parse_limits};

#[cfg(test)]
mod tests;
