//! A blunt, cluster-wide request-rate cap on space-api's restore-capable
//! routes (ECW connect and resume).
//!
//! Every request to a capped route takes one token from a shared Redis bucket
//! before any handler work: no auth lookup, no sandbox read, no claim. An
//! empty bucket returns 429 with a jittered `Retry-After`, whatever the
//! request would have done. It is deliberately state-blind, so it also sheds
//! connects to running sandboxes once the cap is reached; size the cap above
//! normal peak traffic so it only binds in a storm.
//!
//! It sits in front of the per-client concurrency limiter and the cluster
//! activation limiter, which keep deciding everything it admits.
//!
//! Off unless `SPACE_API_RESTORE_ROUTE_RATE_CAP_RPS` is set to a positive
//! rate. `SPACE_API_RESTORE_ROUTE_RATE_CAP_BURST` defaults to twice the rate.
//! Like the other admission limiters it fails open: with no usable
//! `SPACE_REDIS_URL`, or on any Redis error, it admits.

use std::time::Duration;

use pplx_space_env_vars::parse_positive_f64_env;
use pplx_space_sandbox_admission_store::{RequestRateBucket, TokenOutcome};

use crate::cluster_admission::rate_limited_retry_after;

const RPS_ENV: &str = "SPACE_API_RESTORE_ROUTE_RATE_CAP_RPS";
const BURST_ENV: &str = "SPACE_API_RESTORE_ROUTE_RATE_CAP_BURST";
const REDIS_URL_ENV: &str = "SPACE_REDIS_URL";

/// The cap's settings. `rps: None` turns the cap off.
#[derive(Debug, Clone, PartialEq)]
pub struct RestoreRouteRateCapConfig {
    pub rps: Option<f64>,
    pub burst: f64,
    pub redis_url: Option<String>,
}

impl RestoreRouteRateCapConfig {
    pub fn from_env() -> Self {
        let rps = parse_positive_f64_env(RPS_ENV, 0.0);
        let rps = (rps > 0.0).then_some(rps);
        Self {
            rps,
            burst: parse_positive_f64_env(BURST_ENV, rps.map_or(1.0, |rps| rps * 2.0)),
            redis_url: std::env::var(REDIS_URL_ENV)
                .ok()
                .map(|url| url.trim().to_string())
                .filter(|url| !url.is_empty()),
        }
    }
}

/// The request was refused: retry no sooner than `retry_after`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RestoreRouteRateLimited {
    pub retry_after: Duration,
}

#[derive(Clone)]
pub struct RestoreRouteRateCap {
    limit: Option<(f64, f64, RequestRateBucket)>,
}

impl RestoreRouteRateCap {
    pub fn from_env() -> Self {
        Self::with_config(RestoreRouteRateCapConfig::from_env())
    }

    pub fn with_config(config: RestoreRouteRateCapConfig) -> Self {
        let Some(rps) = config.rps else {
            return Self::disabled();
        };
        let burst = config.burst.max(1.0);
        let Some(url) = config.redis_url else {
            tracing::warn!(
                rps,
                "restore route rate cap is configured but SPACE_REDIS_URL is unset; cap disabled"
            );
            return Self::disabled();
        };
        match RequestRateBucket::from_url(&url) {
            Ok(bucket) => {
                tracing::info!(rps, burst, "restore route rate cap enabled");
                Self {
                    limit: Some((rps, burst, bucket)),
                }
            }
            Err(error) => {
                tracing::warn!(%error, "restore route rate cap could not build its Redis pool; cap disabled");
                Self::disabled()
            }
        }
    }

    /// A cap that admits everything.
    pub fn disabled() -> Self {
        Self { limit: None }
    }

    /// A cap over `bucket` at `rps` and `burst`, for tests.
    #[cfg(any(test, feature = "test-support"))]
    pub fn with_bucket(rps: f64, burst: f64, bucket: RequestRateBucket) -> Self {
        Self {
            limit: Some((rps, burst, bucket)),
        }
    }

    /// Take one request token, or refuse when the cluster-wide bucket is
    /// empty. Admits when the cap is off and on any Redis error.
    pub async fn check(&self) -> Result<(), RestoreRouteRateLimited> {
        let Some((rps, burst, bucket)) = &self.limit else {
            return Ok(());
        };
        match bucket.take(*rps, *burst).await {
            Ok(TokenOutcome::Admitted { .. }) => {
                metrics::decision(metrics::Decision::Admitted);
                Ok(())
            }
            Ok(TokenOutcome::RateLimited { remaining }) => {
                metrics::decision(metrics::Decision::Rejected);
                Err(RestoreRouteRateLimited {
                    retry_after: rate_limited_retry_after(remaining, *rps),
                })
            }
            Err(error) => {
                tracing::debug!(%error, "restore route rate cap store unavailable; admitting");
                metrics::decision(metrics::Decision::StoreUnavailable);
                Ok(())
            }
        }
    }
}

mod metrics {
    use pplx_space_metrics_emit::{counter, tag};

    #[derive(Debug, Clone, Copy)]
    pub(super) enum Decision {
        Admitted,
        Rejected,
        StoreUnavailable,
    }

    pub(super) fn decision(decision: Decision) {
        let value = match decision {
            Decision::Admitted => "admitted",
            Decision::Rejected => "rejected",
            Decision::StoreUnavailable => "store_unavailable",
        };
        counter(
            "sandbox.api.restore_route_rate_cap.decision",
            1,
            &[tag("decision", value)],
        );
    }
}

#[cfg(test)]
mod tests;
