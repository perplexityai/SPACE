use std::time::Instant;

use pplx_space_metrics_emit::{counter, elapsed_ms, tag, timing_ms};
use pplx_space_substrate::metrics::sandbox::api::{ClientClass, ClientIdTag};

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum ReconnectEntrypoint {
    Connect,
}

impl ReconnectEntrypoint {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Connect => "connect",
        }
    }
}

impl std::fmt::Display for ReconnectEntrypoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum ReconnectOutcome {
    Connected,
    WakeSubmitted,
    WakeInProgress,
    WakeFailed,
    Exhausted,
    Rejected,
}

impl ReconnectOutcome {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Connected => "connected",
            Self::WakeSubmitted => "wake_submitted",
            Self::WakeInProgress => "wake_in_progress",
            Self::WakeFailed => "wake_failed",
            Self::Exhausted => "exhausted",
            Self::Rejected => "rejected",
        }
    }
}

impl std::fmt::Display for ReconnectOutcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum ReconnectTerminalPhase {
    Ready,
    NoWake,
    Wake,
    Restore,
    PodNeverReady,
    ProxyUnreachable,
    GuestNotReady,
    Api,
}

impl ReconnectTerminalPhase {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Ready => "ready",
            Self::NoWake => "no_wake",
            Self::Wake => "wake",
            Self::Restore => "restore",
            Self::PodNeverReady => "pod_never_ready",
            Self::ProxyUnreachable => "proxy_unreachable",
            Self::GuestNotReady => "guest_not_ready",
            Self::Api => "api",
        }
    }
}

impl std::fmt::Display for ReconnectTerminalPhase {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum ReconnectReason {
    Ok,
    NoWakeNeeded,
    RestoreInFlight,
    /// Recovery has no verified state to materialize. Emitted with
    /// `outcome:wake_failed`; increasing the request budget cannot fix it.
    RestoreContextUnavailable,
    WaitBudget,
    PodNeverReady,
    ProxyUnreachable,
    GuestNotReady,
    Substrate,
    TerminalLifecycle,
    Conflict,
    Unavailable,
    Failed,
    Cancelled,
    NotFound,
    Unsupported,
    PostWakeCasLost,
    DrainBlocked,
    RateLimited,
    LockContention,
}

impl ReconnectReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::NoWakeNeeded => "no_wake_needed",
            Self::RestoreInFlight => "restore_in_flight",
            Self::RestoreContextUnavailable => "restore_context_unavailable",
            Self::WaitBudget => "wait_budget",
            Self::PodNeverReady => "pod_never_ready",
            Self::ProxyUnreachable => "proxy_unreachable",
            Self::GuestNotReady => "guest_not_ready",
            Self::Substrate => "substrate",
            Self::TerminalLifecycle => "terminal_lifecycle",
            Self::Conflict => "conflict",
            Self::Unavailable => "unavailable",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
            Self::NotFound => "not_found",
            Self::Unsupported => "unsupported",
            Self::PostWakeCasLost => "post_wake_cas_lost",
            Self::DrainBlocked => "drain_blocked",
            Self::RateLimited => "rate_limited",
            Self::LockContention => "lock_contention",
        }
    }
}

impl std::fmt::Display for ReconnectReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

pub struct ReconnectAttempt<'a> {
    pub entrypoint: ReconnectEntrypoint,
    pub outcome: ReconnectOutcome,
    pub initial_lifecycle: &'a str,
    pub terminal_phase: ReconnectTerminalPhase,
    pub reason: ReconnectReason,
    pub client_class: ClientClass,
    pub client_id: ClientIdTag,
    pub started_at: Instant,
}

pub fn reconnect_attempt(sample: ReconnectAttempt<'_>) {
    let counter_tags = [
        tag("entrypoint", sample.entrypoint),
        tag("outcome", sample.outcome),
        tag("initial_lifecycle", sample.initial_lifecycle),
        tag("terminal_phase", sample.terminal_phase),
        tag("reason", sample.reason),
        tag("client_class", sample.client_class),
        tag("client_id", sample.client_id.as_str()),
    ];
    counter("sandbox.reconnect.attempts", 1, &counter_tags);
    let duration_tags = [
        tag("entrypoint", sample.entrypoint),
        tag("outcome", sample.outcome),
        tag("terminal_phase", sample.terminal_phase),
        tag("client_id", sample.client_id.as_str()),
    ];
    timing_ms(
        "sandbox.reconnect.duration_ms",
        elapsed_ms(sample.started_at),
        &duration_tags,
    );
}
