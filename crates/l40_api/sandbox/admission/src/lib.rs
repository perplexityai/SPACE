//! The sandbox admission engines: the cluster-wide activation limiter
//! ([`cluster_admission`]), the per-client concurrency limiter
//! ([`client_concurrency`]), the per-client live cap ([`client_live_cap`])
//! and the blunt request cap on restore-capable routes
//! ([`restore_route_rate_cap`]), with the flag attributes and liveness cadence
//! they share and the metric families they emit.
//!
//! Their state lives in `pplx-space-sandbox-admission-store`; what they read
//! from the running substrate comes through [`AdmissionSignals`].

pub mod client_concurrency;
pub mod client_live_cap;
pub mod cluster_admission;
#[cfg(test)]
mod direct_test_fixtures;
mod limiter_flags;
pub mod limiter_liveness;
pub mod metrics;
pub mod restore_route_rate_cap;
mod signals;

pub use signals::AdmissionSignals;
