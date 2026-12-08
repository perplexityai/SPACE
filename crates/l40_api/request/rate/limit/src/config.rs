//! Reading a service's limiter from its environment.
//!
//! Each service reads its own two variables, `SPACE_API_*` for space-api and
//! `SPACE_DATA_PLANE_*` for space-data-plane (see [`RateLimitedService`]):
//!
//! - `SPACE_API_RATE_LIMITS` / `SPACE_DATA_PLANE_RATE_LIMITS`: a JSON object
//!   from route key to limit, plus an optional `default` for every route not
//!   listed. A route key is the method and the router's route template,
//!   exactly as the `http.server` span's `http.route` spells it
//!   (`POST /v2/sandboxes/{sandboxID}/connect`), or (data plane only)
//!   `service_port`. A limit is a number of requests per second
//!   per caller, or `{"caller": N, "sandbox": N, "cluster": N}` with any
//!   non-empty subset. Unset or empty means the built-in default for every
//!   route. An invalid value fails startup.
//! - `SPACE_API_RATE_LIMIT_MODE` / `SPACE_DATA_PLANE_RATE_LIMIT_MODE`:
//!   `observe`, `enforce` or `off`; anything else fails startup. Unset is
//!   `off`, so each cluster turns its limits on deliberately. `observe`
//!   charges the buckets and reports what it would refuse, but admits everything, so a
//!   limit can be checked against real traffic before it is enforced.
//!   Because it charges exactly as `enforce` would, its rejected count is the
//!   count `enforce` would refuse.
//! - `SPACE_SHARED_VALKEY_URL`, shared by both: the buckets' store, the
//!   cluster-mode-enabled shared Valkey, through its configuration endpoint.
//!   Each bucket is one key, so the buckets spread across its shards. Unset means no limits; a URL the
//!   client cannot use fails startup.

use std::collections::BTreeSet;

use pplx_space_sandbox_admission_store::{AdmissionStoreError, RequestRateBucket};

use crate::{
    DEFAULT_KEY, LIMIT_METHODS, LimitDimension, RateLimit, RateLimitMode, RateLimitedService,
    RateLimits, RequestRateLimiter, RouteLimit, SERVICE_PORT_ROUTE, TAKE_TIMEOUT,
};

const STORE_URL_ENV: &str = "SPACE_SHARED_VALKEY_URL";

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

    /// The mode when its variable is unset: off, so a cluster that already
    /// has `SPACE_SHARED_VALKEY_URL` only charges buckets once it is turned
    /// on, one cluster at a time.
    const fn default_mode(self) -> RateLimitMode {
        RateLimitMode::Off
    }
}

impl RateLimitMode {
    fn parse(
        env: &'static str,
        value: Option<&str>,
        unset: Self,
    ) -> Result<Self, RateLimitConfigError> {
        match value.map(str::trim).filter(|value| !value.is_empty()) {
            None => Ok(unset),
            Some("observe") => Ok(Self::Observe),
            Some("enforce") => Ok(Self::Enforce),
            Some("off") => Ok(Self::Off),
            Some(other) => Err(RateLimitConfigError::Mode {
                env,
                value: other.to_string(),
            }),
        }
    }
}

impl RateLimitedService {
    /// The route keys besides `"{method} {route}"` the service charges.
    const fn special_routes(self) -> &'static [&'static str] {
        match self {
            Self::Api => &[],
            Self::DataPlane => &[SERVICE_PORT_ROUTE],
        }
    }
}

/// A configuration the service must not start with.
#[derive(Debug, thiserror::Error)]
pub enum RateLimitConfigError {
    #[error("{env}: {reason}")]
    Limits { env: &'static str, reason: String },
    #[error("{env}: unknown rate limit mode {value:?}; expected observe, enforce or off")]
    Mode { env: &'static str, value: String },
    #[error("{STORE_URL_ENV}: the request rate limit store client could not be built")]
    Store {
        #[source]
        source: AdmissionStoreError,
    },
}

/// The smallest limit accepted. A bucket's key lives until the bucket is
/// full again, about 1000 s for one token at this rate; slower limits would
/// keep every caller's or sandbox's key for longer still.
pub const MIN_RPS: f64 = 0.001;

/// The limiter's settings.
#[derive(Debug, Clone, PartialEq)]
pub struct RequestRateLimitConfig {
    pub service: RateLimitedService,
    pub mode: RateLimitMode,
    pub limits: RateLimits,
    pub redis_url: Option<String>,
}

impl RequestRateLimitConfig {
    /// Read `service`'s configuration. An invalid limit or mode is an error,
    /// for the service to refuse to start with, never a silent fallback.
    pub fn from_env(service: RateLimitedService) -> Result<Self, RateLimitConfigError> {
        let limits = std::env::var(service.limits_env()).ok();
        let limits =
            parse_limits(service, limits.as_deref().unwrap_or_default()).map_err(|reason| {
                RateLimitConfigError::Limits {
                    env: service.limits_env(),
                    reason,
                }
            })?;
        Ok(Self {
            service,
            mode: RateLimitMode::parse(
                service.mode_env(),
                std::env::var(service.mode_env()).ok().as_deref(),
                service.default_mode(),
            )?,
            limits,
            redis_url: std::env::var(STORE_URL_ENV)
                .ok()
                .map(|url| url.trim().to_string())
                .filter(|url| !url.is_empty()),
        })
    }
}

/// Parse `SPACE_API_RATE_LIMITS` or `SPACE_DATA_PLANE_RATE_LIMITS` for
/// `service`: `{"default": <limit>, "<route key>": <limit>, ...}`, where a
/// limit is `<rps>` (per caller) or `{"caller": <rps>, "sandbox": <rps>,
/// "cluster": <rps>}` with at least one of them. Blank, or no `default`,
/// leaves [`DEFAULT_RPS`](crate::DEFAULT_RPS) per caller for unlisted
/// routes. A listed route replaces the default outright: it charges only the
/// dimensions it lists. Every limit must be at least [`MIN_RPS`], so no
/// route can be configured shut.
///
/// A route key must be spelled as one the service can charge: `METHOD /path`,
/// with a method [`limit_method`](crate::limit_method) returns (so not
/// `HEAD`, which is charged to `GET`) and a path with no query, `?`
/// placeholder or trailing slash, or one of the service's special keys.
/// Other spellings, such as a Datadog resource name, are refused. This
/// checks the spelling only, not that the router has the route: a key
/// naming no route (a typo, a wrong parameter name, the wrong mount) passes
/// and never matches, so its traffic gets `default`. A key listed twice is
/// refused rather than letting the last one win.
pub fn parse_limits(service: RateLimitedService, raw: &str) -> Result<RateLimits, String> {
    if raw.trim().is_empty() {
        return Ok(RateLimits::default());
    }
    let UniqueKeys(specs) = serde_json::from_str(raw).map_err(|error| error.to_string())?;
    let mut limits = RateLimits::default();
    for (listed, spec) in specs {
        let limit = parse_spec(&listed, &spec)?;
        if listed == DEFAULT_KEY {
            limits.default = limit;
            continue;
        }
        check_route_key(service, &listed)?;
        limits.routes.push(RateLimit {
            route: listed,
            limit,
        });
    }
    limits.routes.sort_by(|a, b| a.route.cmp(&b.route));
    Ok(limits)
}

/// Refuse a route key the service never charges.
fn check_route_key(service: RateLimitedService, listed: &str) -> Result<(), String> {
    if service.special_routes().contains(&listed) {
        return Ok(());
    }
    let expected = || {
        format!(
            "route {listed:?} is not \"METHOD /path\" with METHOD one of {} (HEAD is charged \
             to GET), nor one of {:?}; spell it as the http.server span's http.route, such as \
             \"POST /v2/sandboxes/{{sandboxID}}/connect\"",
            LIMIT_METHODS.join(", "),
            service.special_routes(),
        )
    };
    let (method, path) = listed.split_once(' ').ok_or_else(expected)?;
    if !LIMIT_METHODS.contains(&method)
        || !path.starts_with('/')
        || (path.len() > 1 && path.ends_with('/'))
        || path
            .chars()
            .any(|c| c.is_whitespace() || matches!(c, '?' | '#'))
    {
        return Err(expected());
    }
    Ok(())
}

/// A JSON object's entries in order, refusing a key listed twice:
/// `serde_json` would otherwise keep the last silently.
struct UniqueKeys(Vec<(String, serde_json::Value)>);

impl<'de> serde::Deserialize<'de> for UniqueKeys {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = UniqueKeys;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("an object of route limits")
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Self::Value, A::Error> {
                let mut seen = BTreeSet::new();
                let mut entries = Vec::new();
                while let Some((key, value)) = map.next_entry::<String, serde_json::Value>()? {
                    if !seen.insert(key.clone()) {
                        return Err(serde::de::Error::custom(format!("{key:?} is listed twice")));
                    }
                    entries.push((key, value));
                }
                Ok(UniqueKeys(entries))
            }
        }
        deserializer.deserialize_map(Visitor)
    }
}

/// One listed limit: a number of requests per second per caller, or an
/// object of per-dimension limits.
fn parse_spec(listed: &str, spec: &serde_json::Value) -> Result<RouteLimit, String> {
    match spec {
        serde_json::Value::Number(_) => Ok(RouteLimit::per_caller(parse_rps(listed, spec)?)),
        serde_json::Value::Object(fields) => {
            let mut limit = RouteLimit::default();
            for (field, value) in fields {
                let dimension = LimitDimension::ALL
                    .into_iter()
                    .find(|dimension| dimension.as_str() == field)
                    .ok_or_else(|| {
                        format!(
                            "{listed}: unknown field {field:?}; expected caller, sandbox or cluster"
                        )
                    })?;
                let rps = Some(parse_rps(&format!("{listed}.{field}"), value)?);
                match dimension {
                    LimitDimension::Caller => limit.caller = rps,
                    LimitDimension::Sandbox => limit.sandbox = rps,
                    LimitDimension::Cluster => limit.cluster = rps,
                }
            }
            if limit.is_empty() {
                return Err(format!(
                    "{listed}: lists no limit; give at least one of caller, sandbox or cluster"
                ));
            }
            Ok(limit)
        }
        other => Err(format!(
            "{listed}: expected a number or {{\"caller\": ..., \"sandbox\": ..., \"cluster\": ...}}, not {other}"
        )),
    }
}

fn parse_rps(listed: &str, value: &serde_json::Value) -> Result<f64, String> {
    match value.as_f64() {
        Some(rps) if rps.is_finite() && rps >= MIN_RPS => Ok(rps),
        _ => Err(format!(
            "{listed}: the limit must be a number of at least {MIN_RPS}"
        )),
    }
}

impl RequestRateLimiter {
    /// The limiter `service`'s environment configures, or the error it must
    /// not start with.
    pub fn from_env(service: RateLimitedService) -> Result<Self, RateLimitConfigError> {
        Self::with_config(RequestRateLimitConfig::from_env(service)?)
    }

    pub fn with_config(config: RequestRateLimitConfig) -> Result<Self, RateLimitConfigError> {
        if config.mode == RateLimitMode::Off {
            return Ok(Self::disabled());
        }
        let Some(url) = config.redis_url else {
            tracing::warn!(
                service = config.service.name(),
                "{STORE_URL_ENV} is unset; request rate limits disabled"
            );
            return Ok(Self::disabled());
        };
        let bucket = RequestRateBucket::from_cluster_url(&url)
            .map_err(|source| RateLimitConfigError::Store { source })?;
        Ok(Self::with_bucket(
            config.service,
            config.mode,
            config.limits,
            bucket.with_timeout(TAKE_TIMEOUT),
        ))
    }
}

#[cfg(test)]
mod tests;
