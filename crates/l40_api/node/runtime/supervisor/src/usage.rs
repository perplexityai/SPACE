//! Sandbox usage accounting. The runtime supervisor is the only owner: it
//! writes the VM's limits and tears its cgroup down, so no second collector
//! can accrue for the same VM.
//!
//! Counters live in memory only and leave as observations: one per interval,
//! one at a resident pause and a final one when the epoch ends. Node-manager says when a VM was verified
//! running, paused or resumed; without those reports nothing is metered.

mod meter;
mod meters;
mod observation;
pub(crate) mod periodic;
pub(crate) mod relay;

pub(crate) use meters::{Fact, Transition, UsageMeters};
#[cfg(test)]
pub(crate) use observation::LogSink;
