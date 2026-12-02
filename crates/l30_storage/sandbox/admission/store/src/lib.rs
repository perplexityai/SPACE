//! The sandbox admission limiters' state in Redis.
//!
//! [`ActivationBucket`] is the cluster-wide sandbox activation token bucket,
//! under one fixed key. [`ConcurrencySlots`] holds each client's in-flight
//! slots, under a key per client bucket that [`slot_key`] names.
//! [`LivePendingSet`] holds the sandboxes each client is starting, which the
//! per-client live cap counts before the substrate shows them, under one
//! hash-tagged prefix. The keys and their prefixes live here; what to admit,
//! and the `Retry-After` a refusal carries, is the caller's. Each type builds
//! its own lazy connection pool from the URL the caller passes, and every call
//! is bounded by 500 ms, so a stalled Redis surfaces as an
//! [`AdmissionStoreError`] the caller fails open on.

mod activation;
mod concurrency;
mod error;
mod live_pending;

pub use activation::{ActivationBucket, TokenOutcome};
pub use concurrency::{ConcurrencyBucket, ConcurrencySlots, SlotKey, SlotOutcome, slot_key};
pub use error::AdmissionStoreError;
pub use live_pending::{LivePendingSet, PendingOwners, PendingRead, ReserveVerdict};
