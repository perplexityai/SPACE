//! space-api's request-rate limits: what they are and how they are written.
//!
//! Each route has one cluster-wide limit in requests per second, shared by
//! every caller and every replica. A route is keyed by its method and route
//! template, as the `http.server` span records `http.route`, such as
//! `POST /v2/sandboxes/{sandboxID}/connect`. Routes not listed get the
//! document's `default`, or [`DEFAULT_RPS`].
//!
//! This crate is the one place request-rate limit settings are parsed.
//! [`RequestRateLimits::parse`] reads the limits document, for space-api at
//! startup and for the admin API's editor before it stores one, and
//! `config` reads every setting from the environment: space-api's
//! ([`RequestRateLimitConfig`]) and the editor's ([`LimitsStoreConfig`]).
//! Charging the buckets is `pplx-space-rate-limit`'s; storing them is the
//! caller's.

use std::collections::HashMap;

use pplx_space_rate_limit::Quota;

pub use config::{
    CONFIGMAP_ENV, DEFAULT_DEPLOYMENTS, DEPLOYMENTS_ENV, LIMITS_ENV, LimitsStoreConfig, MODE_ENV,
    RequestRateLimitConfig, RequestRateLimitConfigError, STORE_URL_ENV,
};

mod config;

/// The limit of every route a limits document doesn't list, when it has no
/// `default`.
pub const DEFAULT_RPS: f64 = 1000.0;

/// The smallest limit: a bucket's key lives about 1/rps seconds, so the
/// floor keeps it sane.
pub const MIN_RPS: f64 = 0.001;

/// The largest limits document. A process reads the document as one
/// environment variable, which Linux caps at 128 KiB, so a bigger one could
/// stop it starting.
pub const MAX_DOCUMENT_BYTES: usize = 64 * 1024;

/// How space-api applies the limits. Reads from `off` (or blank), `observe`
/// or `enforce` with [`str::parse`], and displays as the same word.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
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
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Observe => "observe",
            Self::Enforce => "enforce",
        }
    }
}

impl std::fmt::Display for RateLimitMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for RateLimitMode {
    type Err = ParseRateLimitModeError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        match raw.trim() {
            "" | "off" => Ok(Self::Off),
            "observe" => Ok(Self::Observe),
            "enforce" => Ok(Self::Enforce),
            other => Err(ParseRateLimitModeError {
                raw: other.to_owned(),
            }),
        }
    }
}

/// A mode that is not `off`, `observe` or `enforce`.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("unknown mode {raw:?}; expected off, observe or enforce")]
pub struct ParseRateLimitModeError {
    /// The trimmed value that didn't parse.
    pub raw: String,
}

/// Why a limits document was refused.
#[derive(Debug, thiserror::Error)]
pub enum ParseLimitsError {
    #[error("the document is over {MAX_DOCUMENT_BYTES} bytes")]
    TooLarge { bytes: usize },
    #[error("the document is not a JSON object of limits: {source}")]
    Json {
        #[source]
        source: serde_json::Error,
    },
    #[error("{route}: every limit must be at least {MIN_RPS}, not {rps}")]
    BelowMinimum { route: String, rps: f64 },
}

/// Cluster-wide limits in requests per second, by route key, and the limit
/// of every route not listed. Every limit is finite and at least
/// [`MIN_RPS`]: the fields are private so only [`Self::new`] and
/// [`Self::parse`], which check that, build one.
#[derive(Debug, Clone, PartialEq)]
pub struct RequestRateLimits {
    default: f64,
    routes: HashMap<String, f64>,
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
    /// Limits of `default` for every route not in `routes`, refused if any
    /// limit is under [`MIN_RPS`] or not finite.
    pub fn new(default: f64, routes: HashMap<String, f64>) -> Result<Self, ParseLimitsError> {
        check("default", default)?;
        for (route, rps) in &routes {
            check(route, *rps)?;
        }
        Ok(Self { default, routes })
    }

    /// Parse a limits document: a JSON object from route key to that
    /// route's limit, plus an optional `default`, every limit a number of at
    /// least [`MIN_RPS`], such as
    /// `{"default": 1000, "POST /v1/sandboxes": 200}`. A blank document is
    /// the default limits; one over [`MAX_DOCUMENT_BYTES`] is an error.
    ///
    /// Every reader and writer of the document goes through this, so a
    /// document the editor stores is one space-api starts with.
    pub fn parse(document: &str) -> Result<Self, ParseLimitsError> {
        if document.len() > MAX_DOCUMENT_BYTES {
            return Err(ParseLimitsError::TooLarge {
                bytes: document.len(),
            });
        }
        if document.trim().is_empty() {
            return Ok(Self::default());
        }
        let mut routes: HashMap<String, f64> =
            serde_json::from_str(document).map_err(|source| ParseLimitsError::Json { source })?;
        let default = routes.remove("default").unwrap_or(DEFAULT_RPS);
        Self::new(default, routes)
    }

    /// The limit of every route not listed.
    pub fn default_rps(&self) -> f64 {
        self.default
    }

    /// How many routes have their own limit.
    pub fn route_count(&self) -> usize {
        self.routes.len()
    }

    /// `route`'s limit: its own, or [`Self::default_rps`].
    pub fn rps(&self, route: &str) -> f64 {
        self.routes.get(route).copied().unwrap_or(self.default)
    }

    /// The bucket one request to `route` is charged to, `<prefix>:cluster:<route>`,
    /// and its quota: one second of the route's limit, and at least one
    /// token so a limit under 1 rps can ever admit.
    pub fn bucket(&self, prefix: &str, route: &str) -> (String, Quota) {
        let rps = self.rps(route);
        (
            format!("{prefix}:cluster:{route}"),
            Quota {
                rate: rps,
                burst: rps.max(1.0),
            },
        )
    }
}

fn check(route: &str, rps: f64) -> Result<(), ParseLimitsError> {
    if rps.is_finite() && rps >= MIN_RPS {
        Ok(())
    } else {
        Err(ParseLimitsError::BelowMinimum {
            route: route.to_owned(),
            rps,
        })
    }
}

#[cfg(test)]
mod tests;
