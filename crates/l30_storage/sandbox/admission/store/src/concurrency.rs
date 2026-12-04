use std::fmt;
use std::time::Duration;

use pplx_space_redis_limiter::concurrency::RedisConcurrencyStore;

use crate::AdmissionStoreError;

#[cfg(test)]
mod tests;

/// Redis key prefix for the per-client concurrency ZSETs. Namespaced (and
/// versioned) so it never collides with other SPACE keys in a shared Redis and
/// a future encoding change can bump `v1`. Identified clients live under a
/// `:client:` sub-namespace and the anonymous bucket under a sibling
/// `:unspecified` leaf, so no client-supplied `X-Client-ID` value (not even the
/// literal `unspecified`) can collide with the anonymous bucket.
const KEY_PREFIX: &str = "space:api:client_concurrency:v1";

/// Which client bucket a slot counts against.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConcurrencyBucket<'a> {
    /// An identified client's own bucket.
    Client(&'a str),
    /// The one bucket every other request shares.
    Unspecified,
}

/// The Redis key of one client bucket. Its `Display` is the key itself.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlotKey(String);

impl SlotKey {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for SlotKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// The namespaced key for `bucket`. Identified clients are keyed under
/// `:client:<id>` and the shared bucket under `:unspecified`, so the two
/// namespaces are disjoint no matter what `<id>` is.
pub fn slot_key(bucket: ConcurrencyBucket<'_>) -> SlotKey {
    SlotKey(match bucket {
        ConcurrencyBucket::Client(id) => format!("{KEY_PREFIX}:client:{id}"),
        ConcurrencyBucket::Unspecified => format!("{KEY_PREFIX}:unspecified"),
    })
}

/// What one acquire did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SlotOutcome {
    /// A slot was added for this request, so it must later be released.
    Held {
        /// The bucket was already at (or over) its cap before this request,
        /// and `force` added the slot anyway.
        over_cap: bool,
        /// In-flight slot count for the bucket after this call.
        count: u64,
    },
    /// The bucket was at its cap and `force` was off: no slot was added.
    Refused,
}

/// Every client bucket's in-flight slots, shared by every replica that points
/// at the same Redis.
#[derive(Clone)]
pub struct ConcurrencySlots {
    store: RedisConcurrencyStore,
}

impl ConcurrencySlots {
    /// Build a lazy connection pool from a `redis://` / `rediss://` URL.
    /// Connections are created on first use, so this never blocks on Redis
    /// reachability.
    pub fn from_url(url: &str) -> Result<Self, AdmissionStoreError> {
        let store =
            RedisConcurrencyStore::from_url(url).map_err(AdmissionStoreError::from_inner)?;
        Ok(Self { store })
    }

    /// Atomically reclaim `key`'s slots past their deadline, count the rest,
    /// and add `member`'s slot, held for `hold`, unless the bucket is at `cap`
    /// and `force` is off. `member` must be unique per acquire; `key_ttl` is
    /// how long the bucket's key outlives its last acquire, in whole seconds,
    /// at least one.
    pub async fn acquire(
        &self,
        key: &SlotKey,
        cap: usize,
        hold: Duration,
        key_ttl: Duration,
        member: &str,
        force: bool,
    ) -> Result<SlotOutcome, AdmissionStoreError> {
        let outcome = self
            .store
            .acquire(key.as_str(), cap, hold, key_ttl, member, force)
            .await
            .map_err(AdmissionStoreError::from_inner)?;
        Ok(if outcome.added {
            SlotOutcome::Held {
                over_cap: outcome.over_cap,
                count: outcome.count,
            }
        } else {
            SlotOutcome::Refused
        })
    }

    /// Release `member`'s slot in `key`. Best-effort: a failure just leaves the
    /// slot to expire at its deadline.
    pub async fn release(&self, key: &SlotKey, member: &str) -> Result<(), AdmissionStoreError> {
        self.store
            .release(key.as_str(), member)
            .await
            .map_err(AdmissionStoreError::from_inner)
    }

    /// Delete a bucket outright. Test-only: production code only ever adds or
    /// reaps individual slots. The shared `unspecified` bucket's key is fixed
    /// by production semantics rather than test-namespaced, so a test
    /// exercising it must reset it first — otherwise a run against a
    /// shared/reused Redis (or a nextest retry of the same test) can see a
    /// leftover member from a prior attempt and misread the bucket as already
    /// over cap.
    #[cfg(feature = "test-support")]
    pub async fn clear(&self, key: &SlotKey) -> Result<(), AdmissionStoreError> {
        self.store
            .clear(key.as_str())
            .await
            .map_err(AdmissionStoreError::from_inner)
    }
}
