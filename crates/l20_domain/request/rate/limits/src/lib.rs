//! space-api's request-rate limits: what they are and how they are written.
//!
//! Each route has one cluster-wide limit in requests per second, shared by
//! every caller and every replica. A route is keyed by its method and route
//! template, as the `http.server` span records `http.route`, such as
//! `POST /v2/sandboxes/{sandboxID}/connect`. Routes not listed get the
//! document's `default`, or [`DEFAULT_RPS`].
//!
//! [`RequestRateLimits::parse`] reads the limits document, and
//! [`RequestRateLimitConfig`] reads the process's settings from its
//! environment. Charging the buckets is `pplx-space-rate-limit`'s; storing
//! them is the caller's.

use std::collections::HashMap;

use pplx_space_rate_limit::Quota;

pub use config::{
    LIMITS_ENV, MODE_ENV, RequestRateLimitConfig, RequestRateLimitConfigError, STORE_URL_ENV,
};

mod config;

/// The limit of every route a limits document doesn't list, when it has no
/// `default`.
pub const DEFAULT_RPS: f64 = 1000.0;

/// The smallest limit: a bucket's key lives about 1/rps seconds, so the
/// floor keeps it sane.
pub const MIN_RPS: f64 = 0.001;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RateLimitMode {
    /// No limiting.
    #[default]
    Off,
    /// Charge the buckets and report refusals, but admit everything.
    Observe,
    /// Refuse a request whose bucket is empty.
    Enforce,
}

impl RateLimitMode {
    /// `off` (or blank), `observe` or `enforce`.
    pub fn parse(raw: &str) -> Result<Self, String> {
        match raw.trim() {
            "" | "off" => Ok(Self::Off),
            "observe" => Ok(Self::Observe),
            "enforce" => Ok(Self::Enforce),
            other => Err(format!(
                "unknown mode {other:?}; expected off, observe or enforce"
            )),
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Observe => "observe",
            Self::Enforce => "enforce",
        }
    }
}

/// Cluster-wide limits in requests per second, by route key, and the limit
/// of every route not listed.
#[derive(Debug, Clone, PartialEq)]
pub struct RequestRateLimits {
    pub default: f64,
    pub routes: HashMap<String, f64>,
}

impl Default for RequestRateLimits {
    fn default() -> Self {
        Self {
            default: DEFAULT_RPS,
            routes: HashMap::new(),
        }
    }
}

impl RequestRateLimits {
    /// Parse a limits document: a JSON object from route key to that
    /// route's limit, plus an optional `default`, every limit a number of at
    /// least [`MIN_RPS`], such as
    /// `{"default": 1000, "POST /v1/sandboxes": 200}`.
    pub fn parse(document: &str) -> Result<Self, String> {
        let mut routes: HashMap<String, f64> =
            serde_json::from_str(document).map_err(|error| error.to_string())?;
        if let Some((route, _)) = routes
            .iter()
            .find(|(_, rps)| !(rps.is_finite() && **rps >= MIN_RPS))
        {
            return Err(format!("{route}: every limit must be at least {MIN_RPS}"));
        }
        Ok(Self {
            default: routes.remove("default").unwrap_or(DEFAULT_RPS),
            routes,
        })
    }

    /// The bucket one request to `route` is charged to,
    /// `<prefix>:cluster:<rps>:<route>`, and its quota: one second of the
    /// route's limit, and at least one token so a limit under 1 rps can ever
    /// admit. The limit is part of the key so that while replicas that read
    /// different limits serve together, as during the rollout after a save,
    /// each limit has its own bucket: an old replica's requests can't refill
    /// a tightened route's bucket at the old rate.
    pub fn bucket(&self, prefix: &str, route: &str) -> (String, Quota) {
        let rps = self.routes.get(route).copied().unwrap_or(self.default);
        (
            format!("{prefix}:cluster:{rps}:{route}"),
            Quota {
                rate: rps,
                burst: rps.max(1.0),
            },
        )
    }
}

#[cfg(test)]
mod tests;
