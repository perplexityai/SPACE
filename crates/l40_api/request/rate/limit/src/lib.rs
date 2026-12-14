//! Per-route request-rate limits for space-api, applied by one middleware in
//! front of the public routes. The buckets live in the shared Valkey, so a
//! limit holds however many replicas run.
//!
//! A limit is keyed by route: the method and the router's route template, as
//! the `http.server` span records `http.route`, such as
//! `POST /v2/sandboxes/{sandboxID}/connect`. A route can have a bucket per
//! caller (a hash of the credential it presented), one bucket for the whole
//! cluster, or both. Routes not listed get `default`. The caller bucket is
//! taken first, and a refusal there leaves the cluster bucket alone.
//!
//! The caller is read before auth, so it is unverified: only `cluster`
//! bounds a route's total.
//!
//! The limiter fails open: on a store error, or when a take exceeds
//! [`TAKE_TIMEOUT`], it admits. Each bucket taken emits
//! `sandbox.api.rate_limit.decision`, tagged `route`, `mode` and `decision`.

use std::{collections::HashMap, sync::Arc, time::Duration};

use pplx_space_sandbox_admission_store::{RequestRateBucket, TokenOutcome, request_rate_key};

/// Bound on one bucket take. A stalled store costs a request at most this.
pub const TAKE_TIMEOUT: Duration = Duration::from_millis(50);

/// The per-caller limit of every route not listed, unless configured.
pub const DEFAULT_RPS: f64 = 1000.0;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RateLimitMode {
    /// No limiting.
    Off,
    /// Charge the buckets and count refusals, but admit everything.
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

/// A route's limits in requests per second. `None` means no bucket.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct RouteLimit {
    pub caller: Option<f64>,
    pub cluster: Option<f64>,
}

impl RouteLimit {
    pub const fn per_caller(rps: f64) -> Self {
        Self {
            caller: Some(rps),
            cluster: None,
        }
    }
}

/// Limits by route key, and the limit of every route not listed.
#[derive(Debug, Clone, PartialEq)]
pub struct RateLimits {
    pub default: RouteLimit,
    pub routes: HashMap<String, RouteLimit>,
}

impl Default for RateLimits {
    fn default() -> Self {
        Self {
            default: RouteLimit::per_caller(DEFAULT_RPS),
            routes: HashMap::new(),
        }
    }
}

/// A refused request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RateLimited {
    pub retry_after: Duration,
}

struct Limiter {
    mode: RateLimitMode,
    limits: RateLimits,
    bucket: RequestRateBucket,
}

#[derive(Clone)]
pub struct RequestRateLimiter {
    limiter: Option<Arc<Limiter>>,
}

impl RequestRateLimiter {
    pub fn new(mode: RateLimitMode, limits: RateLimits, bucket: RequestRateBucket) -> Self {
        if mode == RateLimitMode::Off {
            return Self::disabled();
        }
        tracing::info!(
            mode = mode.as_str(),
            ?limits,
            "request rate limits configured"
        );
        Self {
            limiter: Some(Arc::new(Limiter {
                mode,
                limits,
                bucket,
            })),
        }
    }

    pub fn disabled() -> Self {
        Self { limiter: None }
    }

    pub fn is_enabled(&self) -> bool {
        self.limiter.is_some()
    }

    /// Charge `route`'s buckets for one request. `credential` is the caller's
    /// raw credential; without one the request skips the caller bucket.
    pub async fn check(&self, route: &str, credential: Option<&str>) -> Result<(), RateLimited> {
        let Some(limiter) = &self.limiter else {
            return Ok(());
        };
        let limit = limiter
            .limits
            .routes
            .get(route)
            .unwrap_or(&limiter.limits.default);
        let caller = credential
            .filter(|credential| !credential.is_empty())
            .map(|credential| format!("caller:{}", blake3::hash(credential.as_bytes()).to_hex()));
        let buckets = [
            (limit.caller, caller),
            (limit.cluster, Some("cluster".to_string())),
        ];
        for (rps, scope) in buckets {
            let (Some(rps), Some(scope)) = (rps, scope) else {
                continue;
            };
            // The bucket holds one second of the limit, and at least one token
            // so a limit under 1 rps can ever admit.
            let outcome = limiter
                .bucket
                .take(&bucket_key(&scope, route), rps, rps.max(1.0))
                .await;
            let decision = match &outcome {
                Ok(TokenOutcome::Admitted { .. }) => "admitted",
                Ok(TokenOutcome::RateLimited { .. }) => "rejected",
                Err(_) => "store_unavailable",
            };
            pplx_space_metrics_emit::counter(
                "sandbox.api.rate_limit.decision",
                1,
                &[
                    pplx_space_metrics_emit::tag("route", route),
                    pplx_space_metrics_emit::tag("mode", limiter.mode.as_str()),
                    pplx_space_metrics_emit::tag("decision", decision),
                ],
            );
            match outcome {
                Ok(TokenOutcome::Admitted { .. }) => {}
                Ok(TokenOutcome::RateLimited { remaining }) => {
                    if limiter.mode != RateLimitMode::Enforce {
                        return Ok(());
                    }
                    return Err(RateLimited {
                        retry_after: retry_after(remaining, rps),
                    });
                }
                Err(error) => {
                    tracing::debug!(%error, route, "request rate limit store unavailable; admitting");
                    return Ok(());
                }
            }
        }
        Ok(())
    }
}

/// The Valkey key of `scope`'s bucket for `route`. Redis Cluster hashes only
/// a key's first `{...}`, so the template's braces are written `<`/`>` to
/// keep routes from all landing on one slot.
fn bucket_key(scope: &str, route: &str) -> String {
    request_rate_key(scope, &route.replace('{', "<").replace('}', ">"))
}

/// Seconds until the missing token refills, at least one.
fn retry_after(remaining: f64, rps: f64) -> Duration {
    Duration::from_secs_f64(((1.0 - remaining) / rps).ceil().clamp(1.0, 3600.0))
}

#[cfg(test)]
mod tests;
