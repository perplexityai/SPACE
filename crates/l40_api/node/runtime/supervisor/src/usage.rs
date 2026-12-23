//! Sandbox usage accounting. The runtime supervisor is the only owner: it
//! writes the VM's limits and tears its cgroup down, so no second collector
//! can accrue for the same VM.

mod meter;

pub use meter::{Baseline, CounterRegressed, Counters, Meter, Phase};
