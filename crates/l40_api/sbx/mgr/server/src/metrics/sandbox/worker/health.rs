//! Sandbox health: probes, status, transitions, node-lease relaunch backoff, raw vsock
//! checks and evidence reports.

use super::*;

/// Count of local sandboxes by guest health category and node-local lifecycle.
/// Do not attach sandbox IDs or other per-sandbox identifiers to this gauge.
pub fn guest_health(value: usize, lifecycle: &str, health: &str) {
    gauge(
        "sandbox.guest.health",
        value as f64,
        &[tag("lifecycle", lifecycle), tag("health", health)],
    );
}

metric_vocabulary! {
    SandboxHealthComponent {
        Firecracker => "firecracker",
        SpacedHost => "spaced_host",
        SpacedGuest => "spaced_guest",
        NetGateway => "net_gateway",
    }
}

metric_vocabulary! {
    SandboxHealthProbeOutcome {
        Success => "success",
        Timeout => "timeout",
        Unavailable => "unavailable",
        UnexpectedState => "unexpected_state",
        NotApplicable => "not_applicable",
    }
}

metric_vocabulary! {
    SandboxHealthStatus {
        Unspecified => "unspecified",
        Initializing => "initializing",
        Healthy => "healthy",
        Degraded => "degraded",
    }
}

pub fn sandbox_health_probe(
    component: SandboxHealthComponent,
    outcome: SandboxHealthProbeOutcome,
    latency_micros: u64,
) {
    let tags = [
        tag("component", component.as_str()),
        tag("outcome", outcome.as_str()),
    ];
    counter("sandbox.health.probe", 1, &tags);
    timing_ms(
        "sandbox.health.probe.duration_ms",
        latency_micros as f64 / 1_000.0,
        &tags,
    );
}

pub fn sandbox_health_status(value: usize, lifecycle: &str, status: SandboxHealthStatus) {
    gauge(
        "sandbox.health.status",
        value as f64,
        &[tag("lifecycle", lifecycle), tag("status", status.as_str())],
    );
}

/// Sandboxes on this node whose VM runtime is alive and whose last sidecar
/// relaunch found no node-manager network lease, so the watchdog is backing
/// off relaunches (5 s doubling to 300 s). Set every watchdog sweep and drops
/// as each episode ends. `GetSandboxHealth` names the sandboxes; this gauge
/// carries no per-sandbox tags.
pub fn sandbox_health_node_lease_missing(value: usize) {
    gauge("sandbox.health.node_lease_missing", value as f64, &[]);
}

pub fn sandbox_health_transition(status: SandboxHealthStatus) {
    counter(
        "sandbox.health.transition",
        1,
        &[tag("status", status.as_str())],
    );
}

metric_vocabulary! {
    /// Result of the bare `CONNECT` handshake the sandbox manager sends to a VM's
    /// spaced-guest vsock port once per degrading health transition. It separates
    /// a guest kernel that still services vsock (`accepted`, `refused`) from one
    /// that does not (`timeout`).
    SandboxRawVsockCheckOutcome {
        /// Firecracker relayed the guest kernel's acceptance (`OK <port>`).
        Accepted => "accepted",
        /// The connection closed before an acknowledgement: the guest kernel
        /// reset it, so nothing accepts on the port or its backlog is full.
        Refused => "refused",
        /// Firecracker answered with something other than an acknowledgement.
        UnexpectedReply => "unexpected_reply",
        /// No answer within the check's deadline.
        Timeout => "timeout",
        /// The VM's host-side vsock socket could not be connected.
        HostSocketUnavailable => "host_socket_unavailable",
        /// The sandbox has no recorded vsock socket to check.
        NotAttempted => "not_attempted",
    }
}

/// One raw vsock check run for a sandbox whose composed or guest health just
/// degraded, tagged only by its outcome. Per-sandbox detail is in the
/// sandbox manager's health-transition log line, never in tags.
pub fn sandbox_health_raw_vsock_check(outcome: SandboxRawVsockCheckOutcome) {
    counter(
        "sandbox.health.raw_vsock_check",
        1,
        &[tag("outcome", outcome.as_str())],
    );
}

metric_vocabulary! {
    /// What became of the evidence report a degrading health transition asks the
    /// sandbox manager for. Each such transition counts exactly once: when its
    /// report is merged or dropped at admission, or when an admitted report is
    /// logged.
    SandboxHealthEvidenceOutcome {
        /// The sandbox already had a report waiting for a collector, which now
        /// also covers this transition.
        Merged => "merged",
        /// The evidence queue was full; only the transition line was logged.
        Dropped => "dropped",
        /// Collected in full before the collection deadline.
        Complete => "complete",
        /// The collection deadline expired; what was gathered was logged.
        Partial => "partial",
    }
}

/// One degrading health transition's evidence report, tagged only by its
/// outcome. A rising `dropped` or `partial` share means evidence is being
/// shed under correlated failures or slow host reads.
pub fn sandbox_health_evidence_report(outcome: SandboxHealthEvidenceOutcome) {
    counter(
        "sandbox.health.evidence_report",
        1,
        &[tag("outcome", outcome.as_str())],
    );
}
