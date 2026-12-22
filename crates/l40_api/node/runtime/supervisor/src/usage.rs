//! Sandbox usage accounting. The runtime supervisor is the only owner: it
//! writes the VM's limits and tears its cgroup down, so no second collector
//! can accrue for the same VM.
//!
//! Counters live in memory only. Node-manager says when a VM was verified
//! running, paused or resumed; without those reports nothing is metered.

mod meter;
mod meters;

pub(crate) use meters::{Fact, Transition, UsageMeters};
