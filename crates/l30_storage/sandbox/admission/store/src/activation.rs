use pplx_space_redis_limiter::token_bucket::{ConsumeOutcome, RedisTokenBucket};

use crate::AdmissionStoreError;

/// Redis key for the shared cluster activation bucket. Namespaced so it never
/// collides with other SPACE keys in a shared Redis.
const SANDBOX_ACTIVATION_BUCKET: &str = "space:cluster_admission:sandbox_activation";

/// What one consume did, and the tokens left in the bucket after it.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum TokenOutcome {
    Admitted { remaining: f64 },
    RateLimited { remaining: f64 },
}

/// The cluster-wide sandbox activation token bucket, shared by every replica
/// that points at the same Redis.
#[derive(Clone)]
pub struct ActivationBucket {
    bucket: RedisTokenBucket,
}

impl ActivationBucket {
    /// Build a lazy connection pool from a `redis://` / `rediss://` URL.
    /// Connections are created on first use, so this does not fail when Redis
    /// is unreachable.
    pub fn from_url(url: &str) -> Result<Self, AdmissionStoreError> {
        let bucket = RedisTokenBucket::from_url(url).map_err(AdmissionStoreError::from_inner)?;
        Ok(Self { bucket })
    }

    /// Atomically refill the bucket at `refill_rps` up to `burst`, then take
    /// `requested` tokens if it holds them. `refill_rps` and `burst` must be
    /// positive.
    pub async fn consume(
        &self,
        refill_rps: f64,
        burst: f64,
        requested: f64,
    ) -> Result<TokenOutcome, AdmissionStoreError> {
        let outcome = self
            .bucket
            .consume(SANDBOX_ACTIVATION_BUCKET, refill_rps, burst, requested)
            .await
            .map_err(AdmissionStoreError::from_inner)?;
        Ok(match outcome {
            ConsumeOutcome::Admitted { remaining } => TokenOutcome::Admitted { remaining },
            ConsumeOutcome::RateLimited { remaining } => TokenOutcome::RateLimited { remaining },
        })
    }

    /// The tokens the bucket holds once refilled at `refill_rps` up to
    /// `burst`, taking none. The refill it writes back is the one the next
    /// consume would apply anyway, so a peek never changes what any consume
    /// is granted. `refill_rps` and `burst` must be positive.
    pub async fn peek(&self, refill_rps: f64, burst: f64) -> Result<f64, AdmissionStoreError> {
        // A zero request always passes the script's `tokens >= requested`
        // check and subtracts nothing.
        Ok(match self.consume(refill_rps, burst, 0.0).await? {
            TokenOutcome::Admitted { remaining } | TokenOutcome::RateLimited { remaining } => {
                remaining
            }
        })
    }

    /// Delete the bucket so a test starts from a full one. Its key is fixed,
    /// not test-namespaced, so on a shared test Redis a retry of the same test
    /// would otherwise see the previous attempt's consumed tokens.
    #[cfg(feature = "test-support")]
    pub async fn clear(&self) -> Result<(), AdmissionStoreError> {
        self.bucket
            .clear(SANDBOX_ACTIVATION_BUCKET)
            .await
            .map_err(AdmissionStoreError::from_inner)
    }
}
