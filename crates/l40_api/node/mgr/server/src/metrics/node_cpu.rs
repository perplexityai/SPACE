//! Per-node CPU pressure and parent sandbox cgroup throttling/usage gauges
//! recorded by node-manager.

use pplx_space_metrics_emit::{counter, gauge, tag};

/// Host CPU pressure (`some avg10`, 0..100%) from `/proc/pressure/cpu`.
pub fn pressure_some_avg10(avg10: f64) {
    gauge("node_cpu.pressure_some_avg10", avg10, &[]);
}

/// Parent sandbox cgroup CPU consumption rate in microseconds per second,
/// computed from `cpu.stat` `usage_usec` deltas (1,000,000 equals one busy
/// core).
pub fn space_cgroup_usage_usec_per_sec(rate: f64) {
    gauge("node_cpu.space_cgroup.usage_usec_per_sec", rate, &[]);
}

/// Parent sandbox cgroup throttled periods per second, computed from `cpu.stat`
/// `nr_throttled` deltas.
pub fn space_cgroup_nr_throttled_per_sec(rate: f64) {
    gauge("node_cpu.space_cgroup.nr_throttled_per_sec", rate, &[]);
}

/// Parent sandbox cgroup throttled CPU time in microseconds per second,
/// computed from `cpu.stat` `throttled_usec` deltas (1,000,000 equals one
/// core-second of throttling per wall-clock second).
pub fn space_cgroup_throttled_usec_per_sec(rate: f64) {
    gauge("node_cpu.space_cgroup.throttled_usec_per_sec", rate, &[]);
}

/// One configured-vCPU admission decision for a new lease, tagged `decision`
/// (`accepted` or `refused`) and `reason`. Recorded only while the bound is
/// configured.
pub fn vcpu_admission_decision(accepted: bool) {
    let (decision, reason) = if accepted {
        ("accepted", "capacity_available")
    } else {
        ("refused", "bound_exceeded")
    };
    counter(
        "node_cpu.vcpu_admission.decisions",
        1,
        &[tag("decision", decision), tag("reason", reason)],
    );
}

/// Configured vCPUs of the node's active leases, counted by the latest
/// configured-vCPU admission decision.
pub fn vcpu_admission_configured_vcpus(configured_vcpus: u64) {
    gauge(
        "node_cpu.vcpu_admission.configured_vcpus",
        configured_vcpus as f64,
        &[],
    );
}
