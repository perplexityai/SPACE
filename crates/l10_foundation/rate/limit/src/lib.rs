//! Charging requests against shared token buckets.
//!
//! A [`TokenBucket`] holds one bucket per key. [`charge`] takes a token from
//! each of a list of keys, each under its own [`Quota`], and reports how long
//! until there is capacity when one is empty. What the keys are, which quota
//! applies, whether a refusal is enforced and what a bucket error means are
//! all the caller's.

use std::{future::Future, time::Duration};

/// A bucket's refill rate, in tokens per second, and the most it holds.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Quota {
    pub rate: f64,
    pub burst: f64,
}

/// What a take found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Taken {
    Admitted,
    /// The bucket holds less than the cost; it will after `wait`.
    Refused {
        wait: Duration,
    },
}

/// A shared token bucket, one per key.
pub trait TokenBucket: Send + Sync {
    type Error;

    /// Refill the bucket at `key` under `quota`, then take `cost` tokens if
    /// it holds them. A refusal takes nothing.
    fn take(
        &self,
        key: &str,
        quota: Quota,
        cost: f64,
    ) -> impl Future<Output = Result<Taken, Self::Error>> + Send;
}

/// Charge one token to each key, in order; stop at the first refusal or
/// error. Keys before it keep the tokens they gave: a caller admitted by its
/// own bucket and refused by a later shared one has still spent a token.
/// No charges admit.
pub async fn charge<B: TokenBucket>(
    bucket: &B,
    charges: &[(&str, Quota)],
) -> Result<Taken, B::Error> {
    for &(key, quota) in charges {
        if let refused @ Taken::Refused { .. } = bucket.take(key, quota, 1.0).await? {
            return Ok(refused);
        }
    }
    Ok(Taken::Admitted)
}

#[cfg(test)]
mod tests;
