//! Redis-backed rate and concurrency limiters, and the OTel client span every
//! Redis round trip is wrapped in.
//!
//! [`token_bucket`] is a cluster-wide token bucket refilled and consumed in one
//! atomic script against the Redis server clock. [`concurrency`] is a
//! cluster-wide set of in-flight slots with deadlines, so a lost release frees
//! its slot once the deadline passes. [`span`] builds the `redis.client` span
//! and records its status. The caller chooses every key, and each call is
//! bounded by a 500 ms timeout so a stalled Redis surfaces as an error the
//! caller can fail open on.

pub mod concurrency;
pub mod span;
#[cfg(test)]
mod test_redis;
pub mod token_bucket;
