//! Request-scoped state and shared types that substrate work uses across the
//! API: the wake-trace and retry-deferral task-locals ([`wake_trace`],
//! [`retry_deferral`]), the per-client live cap's reservation handles
//! ([`client_live_cap`]), and the `Retry-After` hints substrate refusals carry
//! ([`retry_after`]).

pub mod client_live_cap;
pub mod metrics;
pub mod retry_after;
pub mod retry_deferral;
pub mod wake_trace;
