use pplx_space_redis_limiter::concurrency::RedisConcurrencyError;
use pplx_space_redis_limiter::token_bucket::BucketError;

use crate::live_pending::PendingSetError;

/// A failed call: the pool could not be built or checked out, Redis returned
/// an error or an unparseable reply, the call ran past its 500 ms bound, or a
/// request-rate take had a non-positive rate or burst or a negative cost.
/// Its message is the underlying error's.
#[derive(Debug, thiserror::Error)]
#[error(transparent)]
pub struct AdmissionStoreError(pub(crate) Inner);

#[derive(Debug, thiserror::Error)]
pub(crate) enum Inner {
    #[error(transparent)]
    Bucket(#[from] BucketError),
    #[error(transparent)]
    Slots(#[from] RedisConcurrencyError),
    #[error(transparent)]
    Pending(#[from] PendingSetError),
    /// A request-rate take whose quota or cost no bucket can serve.
    #[error("invalid request-rate take: {0}")]
    InvalidTake(&'static str),
}

impl AdmissionStoreError {
    pub(crate) fn from_inner(error: impl Into<Inner>) -> Self {
        Self(error.into())
    }
}
