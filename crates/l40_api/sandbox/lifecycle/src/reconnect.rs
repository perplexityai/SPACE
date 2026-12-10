use std::time::Duration;

use crate::DEFAULT_BLOCKING_WAIT_TIMEOUT;
use crate::metrics::reconnect::{
    ReconnectAttempt, ReconnectEntrypoint, ReconnectOutcome, ReconnectReason,
    ReconnectTerminalPhase,
};
use pplx_space_sandbox_model::SandboxLifecycle;
use pplx_space_substrate::ControllerError;
use pplx_space_substrate::metrics::sandbox::api::{SandboxApiMetricIdentity, SandboxApiSurface};
use pplx_space_substrate::{ActivationOptions, SubstrateError, WaitReadyTimeoutPhase};
use serde::Deserialize;

fn reconnect_entrypoint(identity: SandboxApiMetricIdentity) -> Option<ReconnectEntrypoint> {
    match (identity.surface, identity.op) {
        (SandboxApiSurface::Ecw, "connect") => Some(ReconnectEntrypoint::Connect),
        _ => None,
    }
}

fn parse_reconnect_lifecycle(lifecycle: &str) -> Option<SandboxLifecycle> {
    lifecycle
        .trim()
        .to_ascii_lowercase()
        .parse::<SandboxLifecycle>()
        .ok()
}

fn reconnect_initial_lifecycle_tag(lifecycle: &str) -> &'static str {
    parse_reconnect_lifecycle(lifecycle).map_or("unknown", SandboxLifecycle::as_str)
}

fn initial_lifecycle_terminal_phase(lifecycle: &str) -> ReconnectTerminalPhase {
    match parse_reconnect_lifecycle(lifecycle) {
        Some(
            SandboxLifecycle::Suspended
            | SandboxLifecycle::Suspending
            | SandboxLifecycle::Restoring,
        ) => ReconnectTerminalPhase::Restore,
        Some(
            SandboxLifecycle::Paused
            | SandboxLifecycle::Pausing
            | SandboxLifecycle::Resuming
            | SandboxLifecycle::Started
            | SandboxLifecycle::Starting,
        ) => ReconnectTerminalPhase::Wake,
        Some(
            SandboxLifecycle::Created
            | SandboxLifecycle::Creating
            | SandboxLifecycle::Stopping
            | SandboxLifecycle::Stopped
            | SandboxLifecycle::Deleting
            | SandboxLifecycle::Checkpointing
            | SandboxLifecycle::Quarantined
            | SandboxLifecycle::Failed,
        )
        | None => ReconnectTerminalPhase::Api,
    }
}

fn wait_ready_terminal_phase(phase: WaitReadyTimeoutPhase) -> ReconnectTerminalPhase {
    match phase {
        WaitReadyTimeoutPhase::PodNeverReady => ReconnectTerminalPhase::PodNeverReady,
        WaitReadyTimeoutPhase::ProxyUnreachable => ReconnectTerminalPhase::ProxyUnreachable,
        WaitReadyTimeoutPhase::GuestNotReady => ReconnectTerminalPhase::GuestNotReady,
    }
}

fn wait_ready_reason(phase: WaitReadyTimeoutPhase) -> ReconnectReason {
    match phase {
        WaitReadyTimeoutPhase::PodNeverReady => ReconnectReason::PodNeverReady,
        WaitReadyTimeoutPhase::ProxyUnreachable => ReconnectReason::ProxyUnreachable,
        WaitReadyTimeoutPhase::GuestNotReady => ReconnectReason::GuestNotReady,
    }
}

fn reconnect_timeout_phase_and_reason(
    initial_lifecycle: &str,
    err: &SubstrateError,
) -> (ReconnectTerminalPhase, ReconnectReason) {
    if let Some(phase) = err.wait_ready_timeout_phase() {
        return (wait_ready_terminal_phase(phase), wait_ready_reason(phase));
    }
    (
        initial_lifecycle_terminal_phase(initial_lifecycle),
        ReconnectReason::WaitBudget,
    )
}

fn reconnect_error_outcome(
    initial_lifecycle: &str,
    err: &SubstrateError,
) -> (ReconnectOutcome, ReconnectTerminalPhase, ReconnectReason) {
    match err {
        SubstrateError::RestoreInFlight { .. }
        | SubstrateError::RestoreSourcePending { .. }
        | SubstrateError::RestoreUploadSettling { .. }
        | SubstrateError::SuspendInFlight { .. }
        | SubstrateError::ActivationInFlight { .. } => (
            ReconnectOutcome::WakeInProgress,
            ReconnectTerminalPhase::Restore,
            ReconnectReason::RestoreInFlight,
        ),
        SubstrateError::RestoreContextUnavailable { .. } => (
            ReconnectOutcome::WakeFailed,
            initial_lifecycle_terminal_phase(initial_lifecycle),
            ReconnectReason::RestoreContextUnavailable,
        ),
        SubstrateError::Timeout { .. } => {
            let (phase, reason) = reconnect_timeout_phase_and_reason(initial_lifecycle, err);
            (ReconnectOutcome::Exhausted, phase, reason)
        }
        SubstrateError::Conflict { .. }
        | SubstrateError::FailedPrecondition { .. }
        | SubstrateError::InvalidRequest { .. }
        | SubstrateError::RetainedFilesystemOnlyCopy { .. }
        | SubstrateError::EvacuationClaimLost { .. } => (
            ReconnectOutcome::Rejected,
            ReconnectTerminalPhase::Api,
            ReconnectReason::Conflict,
        ),
        SubstrateError::NotFound { .. } => (
            ReconnectOutcome::Rejected,
            ReconnectTerminalPhase::Api,
            ReconnectReason::NotFound,
        ),
        // A deferred restore claim's cluster-activation charge was rejected
        // (429/backpressure) — the same control-plane-saturation signature as a
        // direct-wake admission 429. Classify it identically (exhausted/
        // wait_budget) so restore-path and direct-wake admission rejections land
        // on one outcome/reason series instead of being split across
        // `rejected/unavailable` vs `exhausted/wait_budget`.
        // A client at its live cap is a per-client refusal, recorded like the
        // concurrency limiter's rather than as cluster saturation.
        SubstrateError::AdmissionRejected { live_cap: true, .. } => (
            ReconnectOutcome::Rejected,
            ReconnectTerminalPhase::Api,
            ReconnectReason::RateLimited,
        ),
        SubstrateError::AdmissionRejected { .. } => (
            ReconnectOutcome::Exhausted,
            ReconnectTerminalPhase::Api,
            ReconnectReason::WaitBudget,
        ),
        // A node a drain sealed refused the wake before any VM work: a drain
        // refusal, as the drain gate's own is, with the same 503.
        SubstrateError::NodeSealed { .. } => (
            ReconnectOutcome::Rejected,
            ReconnectTerminalPhase::Api,
            ReconnectReason::DrainBlocked,
        ),
        // Only suspend returns `SandboxNoPod` and only a Delete teardown
        // returns `NodeDeleteNotAdmitted`, so a wake never sees either; they
        // share `Unavailable`'s arm, as they share its 503.
        SubstrateError::Unavailable { .. }
        | SubstrateError::KubeApiUnavailable { .. }
        | SubstrateError::SandboxNoPod { .. }
        | SubstrateError::Unschedulable { .. }
        | SubstrateError::GpuCapacityUnavailable { .. }
        | SubstrateError::NodeDeleteNotAdmitted { .. } => (
            ReconnectOutcome::WakeFailed,
            initial_lifecycle_terminal_phase(initial_lifecycle),
            ReconnectReason::Unavailable,
        ),
        // Not `wake_failed`: a lost lock race wrote nothing and the identical
        // request succeeds on retry, so counting it as a wake fault would put
        // the database's contention into the series that says the sandbox path
        // is broken. `exhausted` for the same reason `AdmissionRejected` uses
        // it — control-plane saturation shed this attempt — but with its own
        // reason, because "the bound is firing" is the signal the per-
        // environment `lock_timeout` rollout watches, and folding it into
        // `wait_budget` would hide it behind restore-budget exhaustion.
        SubstrateError::LockContention { .. } => (
            ReconnectOutcome::Exhausted,
            initial_lifecycle_terminal_phase(initial_lifecycle),
            ReconnectReason::LockContention,
        ),
        SubstrateError::Failed { .. } => (
            ReconnectOutcome::WakeFailed,
            initial_lifecycle_terminal_phase(initial_lifecycle),
            ReconnectReason::Failed,
        ),
        SubstrateError::Cancelled { .. } => (
            ReconnectOutcome::WakeFailed,
            initial_lifecycle_terminal_phase(initial_lifecycle),
            ReconnectReason::Cancelled,
        ),
        SubstrateError::Unsupported { .. } | SubstrateError::NodeTombstoned { .. } => (
            ReconnectOutcome::Rejected,
            ReconnectTerminalPhase::Api,
            ReconnectReason::Unsupported,
        ),
    }
}

/// Classify a wake that activation admission refused. The only caller, the
/// `Wake` / `ImplicitWake` admission check in `SandboxController::action`,
/// passes what `admit_action_cluster_activation` returns: a live-cap refusal,
/// or a cluster-activation 429. That check never runs the cold-create capacity
/// gates, so `NoFreeSlot` and `UnscheduledPodBacklog` 503s don't arrive here.
pub fn reconnect_admission_refusal_outcome(
    err: &ControllerError,
) -> (ReconnectOutcome, ReconnectTerminalPhase, ReconnectReason) {
    // A client at its live cap is a per-client refusal, recorded like the
    // concurrency limiter's. Without this its bare 429 and `Retry-After` read
    // as `wait_budget`, the cluster-saturation tag.
    if err.is_live_cap_refusal() {
        return (
            ReconnectOutcome::Rejected,
            ReconnectTerminalPhase::Api,
            ReconnectReason::RateLimited,
        );
    }
    // Cluster-activation backpressure: the rate-limited case carries a
    // `ClusterActivationAdmission` cause, and the empty-cluster (zero-capacity)
    // case is a bare 429 with only a Retry-After header. Both are admission
    // exhaustion, not a substrate failure — classify them the same so a
    // capacity outage isn't misattributed on the retry-storm dashboard.
    if err.status() == axum::http::StatusCode::TOO_MANY_REQUESTS {
        return (
            ReconnectOutcome::Exhausted,
            ReconnectTerminalPhase::Api,
            ReconnectReason::WaitBudget,
        );
    }
    (
        ReconnectOutcome::WakeFailed,
        ReconnectTerminalPhase::Api,
        ReconnectReason::Substrate,
    )
}

#[derive(Clone, Copy)]
struct ReconnectAttemptTags {
    entrypoint: ReconnectEntrypoint,
    outcome: ReconnectOutcome,
    initial_lifecycle: &'static str,
    terminal_phase: ReconnectTerminalPhase,
    reason: ReconnectReason,
}

fn reconnect_attempt_tags(
    identity: SandboxApiMetricIdentity,
    initial_lifecycle: &str,
    outcome: ReconnectOutcome,
    terminal_phase: ReconnectTerminalPhase,
    reason: ReconnectReason,
) -> Option<ReconnectAttemptTags> {
    Some(ReconnectAttemptTags {
        entrypoint: reconnect_entrypoint(identity)?,
        outcome,
        initial_lifecycle: reconnect_initial_lifecycle_tag(initial_lifecycle),
        terminal_phase,
        reason,
    })
}

pub fn record_reconnect_attempt(
    identity: SandboxApiMetricIdentity,
    initial_lifecycle: &str,
    outcome: ReconnectOutcome,
    terminal_phase: ReconnectTerminalPhase,
    reason: ReconnectReason,
    started_at: std::time::Instant,
) {
    let Some(tags) =
        reconnect_attempt_tags(identity, initial_lifecycle, outcome, terminal_phase, reason)
    else {
        return;
    };
    crate::metrics::reconnect::reconnect_attempt(ReconnectAttempt {
        entrypoint: tags.entrypoint,
        outcome: tags.outcome,
        initial_lifecycle: tags.initial_lifecycle,
        terminal_phase: tags.terminal_phase,
        reason: tags.reason,
        // The identity flows unchanged from the connect entrypoint, so the
        // client class and bounded client id stamped there ride through every
        // downstream reconnect emission (route rejections and the controller
        // wake path).
        client_class: identity.client_class,
        client_id: identity.client_id,
        started_at,
    });
}

pub fn record_reconnect_substrate_error(
    identity: SandboxApiMetricIdentity,
    initial_lifecycle: &str,
    err: &SubstrateError,
    started_at: std::time::Instant,
) {
    let (outcome, terminal_phase, reason) = reconnect_error_outcome(initial_lifecycle, err);
    record_reconnect_attempt(
        identity,
        initial_lifecycle,
        outcome,
        terminal_phase,
        reason,
        started_at,
    );
}

#[derive(Debug, Clone, Copy, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SandboxActivationRequest {
    #[serde(default)]
    pub blocking: Option<bool>,
    #[serde(default)]
    pub ready_timeout_secs: Option<u32>,
}

pub fn resolve_activation_options(
    request: Option<&SandboxActivationRequest>,
    default_blocking: bool,
) -> Result<ActivationOptions, ControllerError> {
    let blocking = request
        .and_then(|request| request.blocking)
        .unwrap_or(default_blocking);
    let ready_timeout = match request.and_then(|request| request.ready_timeout_secs) {
        Some(0) => {
            return Err(ControllerError::bad_request(
                "ready_timeout_secs must be greater than 0",
            ));
        }
        // Clamp caller-supplied waits to the ALB-aware budget. Without this a
        // restore/wake/start caller that overrides `ready_timeout_secs` above
        // the budget would push the handler past the gateway ceiling and back
        // into the opaque 504 this bound exists to prevent.
        Some(timeout) => Duration::from_secs(u64::from(timeout)).min(DEFAULT_BLOCKING_WAIT_TIMEOUT),
        None => DEFAULT_BLOCKING_WAIT_TIMEOUT,
    };
    Ok(ActivationOptions {
        blocking,
        ready_timeout,
    })
}

#[cfg(test)]
mod tests;
