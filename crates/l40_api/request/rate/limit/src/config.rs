//! Reading a service's limiter from its environment.
//!
//! Each service reads its own two variables, `SPACE_API_*` for space-api and
//! `SPACE_DATA_PLANE_*` for space-data-plane (see [`RateLimitedService`]):
//!
//! - `SPACE_API_RATE_LIMITS` / `SPACE_DATA_PLANE_RATE_LIMITS`: a JSON object
//!   from resource name to requests per second, or to `{"rps": N, "scope":
//!   "sandbox" | "cluster"}`, plus an optional `default` for every endpoint
//!   not listed (per sandbox). Unset or empty means the built-in default for
//!   every endpoint. An invalid value fails startup.
//! - `SPACE_API_RATE_LIMIT_MODE` / `SPACE_DATA_PLANE_RATE_LIMIT_MODE`:
//!   `observe`, `enforce` or `off`; anything else fails startup. Unset is
//!   `off`, so each cluster turns its limits on deliberately. `observe` charges the
//!   buckets and reports what it would refuse, but admits everything, so a
//!   limit can be checked against real traffic before it is enforced.
//!   Because it charges exactly as `enforce` would, its rejected count is the
//!   count `enforce` would refuse.
//! - `SPACE_SHARED_VALKEY_URL`, shared by both: the buckets' store, the
//!   cluster-mode-enabled shared Valkey, through its configuration endpoint.
//!   Each endpoint's bucket is one key, so the endpoints spread across its
//!   shards, and the two services' keys never collide. Unset means no limits;
//!   a URL the client cannot use fails startup.

use std::collections::BTreeMap;

use pplx_space_sandbox_admission_store::{AdmissionStoreError, RequestRateBucket};

use crate::{
    LimitScope, RateLimit, RateLimitMode, RateLimitedService, RateLimits, RequestRateLimiter,
    TAKE_TIMEOUT, normalize_route,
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

impl LimitScope {
    fn parse(value: &str) -> Option<Self> {
        match value {
            "sandbox" => Some(Self::Sandbox),
            "cluster" => Some(Self::Cluster),
            _ => None,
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

/// The `SPACE_API_RATE_LIMITS` key that sets the limit for every endpoint
/// not listed. No resource name collides with it: they all start with the
/// method.
pub const DEFAULT_KEY: &str = "default";

/// The smallest limit accepted. A bucket's key lives for its refill time plus
/// ten seconds, and a slower limit would push that past what the store can
/// expire.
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
        let limits = parse_limits(limits.as_deref().unwrap_or_default()).map_err(|reason| {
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

/// Parse `SPACE_API_RATE_LIMITS` or `SPACE_DATA_PLANE_RATE_LIMITS`:
/// `{"default": <rps>, "<resource name>": <rps> | {"rps": <rps>, "scope":
/// "sandbox" | "cluster"}, ...}`. A bare number is per sandbox. Blank, or no
/// `default`, leaves [`DEFAULT_RPS`](crate::DEFAULT_RPS) for unlisted endpoints. Every limit must
/// be at least [`MIN_RPS`], so no endpoint can be configured shut. Two
/// spellings of one resource name are refused rather than one silently
/// winning.
pub fn parse_limits(raw: &str) -> Result<RateLimits, String> {
    if raw.trim().is_empty() {
        return Ok(RateLimits::default());
    }
    let specs: BTreeMap<String, serde_json::Value> =
        serde_json::from_str(raw).map_err(|error| error.to_string())?;
    let mut limits = RateLimits::default();
    let mut endpoints = BTreeMap::new();
    for (listed, spec) in specs {
        let (rps, scope) = parse_spec(&listed, &spec)?;
        if listed == DEFAULT_KEY {
            if scope != LimitScope::default() {
                return Err(format!(
                    "{DEFAULT_KEY}: takes a number; it applies per sandbox"
                ));
            }
            limits.default_rps = rps;
            continue;
        }
        let route = normalize_route(&listed);
        if route.is_empty() {
            return Err(format!("resource name {listed:?} is empty"));
        }
        if endpoints.insert(route.clone(), (rps, scope)).is_some() {
            return Err(format!("{route} is listed twice"));
        }
    }
    limits.endpoints = endpoints
        .into_iter()
        .map(|(route, (rps, scope))| RateLimit { route, rps, scope })
        .collect();
    Ok(limits)
}

/// One listed limit: a number of requests per second, per sandbox, or
/// `{"rps": <number>, "scope": "sandbox" | "cluster"}`.
fn parse_spec(listed: &str, spec: &serde_json::Value) -> Result<(f64, LimitScope), String> {
    let (rps, scope) = match spec {
        serde_json::Value::Number(rps) => (rps.as_f64(), LimitScope::default()),
        serde_json::Value::Object(fields) => {
            if let Some(unknown) = fields
                .keys()
                .find(|key| !matches!(key.as_str(), "rps" | "scope"))
            {
                return Err(format!("{listed}: unknown field {unknown:?}"));
            }
            let scope = match fields.get("scope") {
                None => LimitScope::default(),
                Some(serde_json::Value::String(scope)) => {
                    LimitScope::parse(scope).ok_or_else(|| {
                        format!("{listed}: scope must be \"sandbox\" or \"cluster\", not {scope:?}")
                    })?
                }
                Some(other) => {
                    return Err(format!("{listed}: scope must be a string, not {other}"));
                }
            };
            (fields.get("rps").and_then(serde_json::Value::as_f64), scope)
        }
        other => {
            return Err(format!(
                "{listed}: expected a number or {{\"rps\": ..., \"scope\": ...}}, not {other}"
            ));
        }
    };
    match rps {
        Some(rps) if rps.is_finite() && rps >= MIN_RPS => Ok((rps, scope)),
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
                service = config.service.key_namespace(),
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
