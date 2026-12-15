use pplx_space_redis_limiter::token_bucket::{ConsumeOutcome, RedisTokenBucket};
use pplx_space_request_rate_limit::{Taken, TokenBucket};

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
    pub fn with_timeout(self, timeout: std::time::Duration) -> Self {
        Self {
            bucket: self.bucket.with_timeout(timeout),
        }
    }
}

impl TokenBucket for RequestRateBucket {
    type Error = AdmissionStoreError;

    async fn take(&self, key: &str, rps: f64, burst: f64) -> Result<Taken, AdmissionStoreError> {
        let outcome = self
            .bucket
            .consume(key, rps, burst, 1.0)
            .await
            .map_err(AdmissionStoreError::from_inner)?;
        Ok(match outcome {
            ConsumeOutcome::Admitted { .. } => Taken::Admitted,
            ConsumeOutcome::RateLimited { remaining } => Taken::Refused { remaining },
        })
    }
}
