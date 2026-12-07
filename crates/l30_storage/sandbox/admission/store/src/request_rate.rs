use pplx_space_redis_limiter::token_bucket::{ConsumeOutcome, RedisTokenBucket};

use crate::{AdmissionStoreError, TokenOutcome};

/// The Redis key of `service`'s request-rate bucket for `limit` within
/// `scope`, such as `space:api:rate_limit:cluster:post_/v1/sandboxes`. Every
/// replica that names the same service, scope and limit shares the bucket;
/// the `rate_limit` segment keeps them apart from the activation bucket, so
/// the two never charge each other.
pub fn request_rate_key(service: &str, scope: &str, limit: &str) -> String {
    format!("space:{service}:rate_limit:{scope}:{limit}")
}

/// Request-rate token buckets, shared by every replica of a service that
/// points at the same Redis. Unlike [`crate::ActivationBucket`] a bucket is
/// charged once per request, whatever the request turns out to do.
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

    /// Atomically refill the bucket at `key` at `refill_rps` up to `burst`,
    /// then take one token if it holds one. `refill_rps` and `burst` must be
    /// positive.
    pub async fn take(
        &self,
        key: &str,
        refill_rps: f64,
        burst: f64,
    ) -> Result<TokenOutcome, AdmissionStoreError> {
        let outcome = self
            .bucket
            .consume(key, refill_rps, burst, 1.0)
            .await
            .map_err(AdmissionStoreError::from_inner)?;
        Ok(match outcome {
            ConsumeOutcome::Admitted { remaining } => TokenOutcome::Admitted { remaining },
            ConsumeOutcome::RateLimited { remaining } => TokenOutcome::RateLimited { remaining },
        })
    }

    /// Delete the bucket at `key` so a test starts from a full one.
    #[cfg(feature = "test-support")]
    pub async fn clear(&self, key: &str) -> Result<(), AdmissionStoreError> {
        self.bucket
            .clear(key)
            .await
            .map_err(AdmissionStoreError::from_inner)
    }
}
