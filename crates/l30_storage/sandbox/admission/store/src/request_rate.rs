use pplx_space_redis_limiter::token_bucket::{ConsumeOutcome, RedisTokenBucket};

use crate::{AdmissionStoreError, TokenOutcome};

/// Redis key for the cluster-wide request-rate cap on space-api's
/// restore-capable routes. Namespaced apart from the activation bucket so the
/// two never charge each other.
const RESTORE_ROUTE_REQUEST_BUCKET: &str = "space:api:restore_route_requests";

/// The cluster-wide request token bucket for space-api's restore-capable
/// routes, shared by every replica that points at the same Redis. Unlike
/// [`crate::ActivationBucket`] it is charged once per request, whatever the
/// request turns out to do.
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

    /// Atomically refill the bucket at `refill_rps` up to `burst`, then take
    /// one token if it holds one. `refill_rps` and `burst` must be positive.
    pub async fn take(
        &self,
        refill_rps: f64,
        burst: f64,
    ) -> Result<TokenOutcome, AdmissionStoreError> {
        let outcome = self
            .bucket
            .consume(RESTORE_ROUTE_REQUEST_BUCKET, refill_rps, burst, 1.0)
            .await
            .map_err(AdmissionStoreError::from_inner)?;
        Ok(match outcome {
            ConsumeOutcome::Admitted { remaining } => TokenOutcome::Admitted { remaining },
            ConsumeOutcome::RateLimited { remaining } => TokenOutcome::RateLimited { remaining },
        })
    }

    /// Delete the bucket so a test starts from a full one.
    #[cfg(feature = "test-support")]
    pub async fn clear(&self) -> Result<(), AdmissionStoreError> {
        self.bucket
            .clear(RESTORE_ROUTE_REQUEST_BUCKET)
            .await
            .map_err(AdmissionStoreError::from_inner)
    }
}
