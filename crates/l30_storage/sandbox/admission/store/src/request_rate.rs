use std::time::Duration;

use pplx_space_rate_limit::{Quota, Taken, TokenBucket};
use pplx_space_redis_limiter::token_bucket::{ConsumeOutcome, RedisTokenBucket};

use crate::AdmissionStoreError;

/// Request-rate token buckets, shared by every replica of a service that
/// points at the same Redis. Unlike [`crate::ActivationBucket`] a bucket is
/// charged once per request, whatever the request turns out to do. The keys
/// are the caller's.
#[derive(Clone)]
pub struct RequestRateBucket {
    bucket: RedisTokenBucket,
}

impl RequestRateBucket {
    /// Build a lazy connection pool from a `redis://` / `rediss://` URL.
    /// Connections are created on first use, so this does not fail when Redis
    /// is unreachable.
    pub fn from_url(url: &str) -> Result<Self, AdmissionStoreError> {
        let bucket = RedisTokenBucket::from_url(url).map_err(AdmissionStoreError::from_inner)?;
        Ok(Self { bucket })
    }

    /// Like [`Self::from_url`], for a cluster-mode-enabled Valkey/Redis
    /// reached through its configuration endpoint. Each bucket key lives on
    /// the shard owning its slot, so different keys spread across shards.
    pub fn from_cluster_url(url: &str) -> Result<Self, AdmissionStoreError> {
        let bucket =
            RedisTokenBucket::from_cluster_url(url).map_err(AdmissionStoreError::from_inner)?;
        Ok(Self { bucket })
    }

    /// The same bucket with each take bounded by `timeout`.
    pub fn with_timeout(self, timeout: Duration) -> Self {
        Self {
            bucket: self.bucket.with_timeout(timeout),
        }
    }
}

impl TokenBucket for RequestRateBucket {
    type Error = AdmissionStoreError;

    async fn take(&self, key: &str, quota: Quota, cost: f64) -> Result<Taken, AdmissionStoreError> {
        // Checked before Redis: the script divides by `rate` after it writes.
        if !(quota.rate.is_finite() && quota.rate > 0.0) {
            return Err(invalid("rate must be positive and finite"));
        }
        if !(quota.burst.is_finite() && quota.burst > 0.0) {
            return Err(invalid("burst must be positive and finite"));
        }
        if !(cost.is_finite() && cost >= 0.0) {
            return Err(invalid("cost must be non-negative and finite"));
        }
        // The balance never exceeds `burst`, so no wait would admit this.
        if cost > quota.burst {
            return Ok(Taken::Refused {
                wait: Duration::MAX,
            });
        }
        let outcome = self
            .bucket
            .consume(&redis_key(key), quota.rate, quota.burst, cost)
            .await
            .map_err(AdmissionStoreError::from_inner)?;
        Ok(match outcome {
            ConsumeOutcome::Admitted { .. } => Taken::Admitted,
            ConsumeOutcome::RateLimited { remaining } => Taken::Refused {
                wait: Duration::try_from_secs_f64(((cost - remaining) / quota.rate).max(0.0))
                    .unwrap_or(Duration::MAX),
            },
        })
    }
}

fn invalid(reason: &'static str) -> AdmissionStoreError {
    AdmissionStoreError(crate::error::Inner::InvalidTake(reason))
}

/// Redis Cluster hashes only a key's first `{...}`, so braces in a key, such
/// as a route template's, are percent-encoded to keep keys from all landing
/// on one slot. `%` is encoded too, so distinct keys stay distinct.
pub(crate) fn redis_key(key: &str) -> String {
    let mut out = String::with_capacity(key.len());
    for c in key.chars() {
        match c {
            '%' => out.push_str("%25"),
            '{' => out.push_str("%7B"),
            '}' => out.push_str("%7D"),
            c => out.push(c),
        }
    }
    out
}

#[cfg(test)]
mod tests;
