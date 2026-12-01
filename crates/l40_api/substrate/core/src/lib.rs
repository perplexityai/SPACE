//! The substrate core: the contract and shared vocabulary for where and how a
//! sandbox executes, which each substrate implements.
//!
//! It holds the request-scoped state substrate work reads across detached
//! tasks ([`wake_trace`], [`retry_deferral`]), the per-client live cap's
//! reservation handles ([`client_live_cap`]), and the `Retry-After` hints
//! substrate refusals carry ([`GATEWAY_RETRY_AFTER`], [`cluster_admission`]).

use std::time::Duration;

pub mod client_live_cap;
pub mod cluster_admission;
pub mod metrics;
pub mod retry_deferral;
pub mod wake_trace;

/// `Retry-After` hint attached to the structured response returned when a wait
/// exhausts the budget. The node keeps converging in the background, so a
/// short delay is enough for a follow-up to reach a ready sandbox.
pub const GATEWAY_RETRY_AFTER: Duration = Duration::from_secs(5);
