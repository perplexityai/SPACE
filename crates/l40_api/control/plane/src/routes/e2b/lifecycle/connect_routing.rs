use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
use pplx_space_sandbox_model::SandboxLifecycle;

use super::{
    AutoLifecycleTouchOutcome, E2bApiError, Sandbox, SandboxResponse, SandboxStateE2b,
    e2b_policy_for_refresh, translate_lifecycle_state, translate_sandbox_state,
};

/// Outcome of a best-effort ECW keepalive activity touch on a sandbox the API believed was
/// Running.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::routes::e2b) enum LiveKeepaliveTouchOutcome {
    /// The runtime was reached and either accepted the touch, did not need to mutate because the
    /// touch was already current, or did not need auto-lifecycle re-arming.
    Delivered,
    /// The API saw the sandbox as Running, reached the runtime, and sbxmgr reported the local
    /// sandbox is no longer Started.
    NotStarted,
    /// The API saw the sandbox as Running but could not obtain a reachable runtime client.
    RuntimeUnreachable,
    /// A concrete runtime returned a temporary transport error. Unlike a
    /// stale/unreachable route, this is evidence of an upstream outage; do
    /// not enqueue a wake that will join and park behind the same outage.
    TransportUnavailable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::routes::e2b) enum ConnectTouchRecovery {
    Continue,
    Wake,
    Retry,
    Timeout,
}

pub(in crate::routes::e2b) fn classify_touch(
    touch: Option<AutoLifecycleTouchOutcome>,
) -> LiveKeepaliveTouchOutcome {
    match touch {
        Some(AutoLifecycleTouchOutcome::RuntimeUnreachable) => {
            LiveKeepaliveTouchOutcome::RuntimeUnreachable
        }
        Some(AutoLifecycleTouchOutcome::TransportUnavailable) => {
            LiveKeepaliveTouchOutcome::TransportUnavailable
        }
        Some(AutoLifecycleTouchOutcome::NotStarted) => LiveKeepaliveTouchOutcome::NotStarted,
        Some(
            AutoLifecycleTouchOutcome::Applied
            | AutoLifecycleTouchOutcome::AlreadyCurrent
            | AutoLifecycleTouchOutcome::Disabled,
        )
        | None => LiveKeepaliveTouchOutcome::Delivered,
    }
}

pub(in crate::routes::e2b) fn should_wake_on_connect(
    sandbox: &Sandbox,
    native: &SandboxResponse,
) -> bool {
    // ECW presents an in-flight restore as running, but its pod may still be
    // unschedulable. Enter the owned restore path before probing the runtime
    // so retries can join the lease or recover an interrupted placement.
    matches!(sandbox.lifecycle.parse(), Ok(SandboxLifecycle::Restoring))
        || translate_sandbox_state(native) == Some(SandboxStateE2b::Paused)
        || translate_lifecycle_state(&sandbox.lifecycle) == Some(SandboxStateE2b::Paused)
}

pub(in crate::routes::e2b) fn can_retry_unreachable_connect_touch(
    native: &SandboxResponse,
    retries_remaining: usize,
) -> bool {
    retries_remaining > 0 && translate_sandbox_state(native) == Some(SandboxStateE2b::Running)
}

pub(in crate::routes::e2b) fn should_ensure_usable_pod_on_connect(
    native: &SandboxResponse,
) -> bool {
    translate_sandbox_state(native) == Some(SandboxStateE2b::Running)
}

pub(in crate::routes::e2b) fn should_touch_on_connect(
    current_policy: &AutoLifecyclePolicy,
    requested_timeout_secs: Option<u32>,
    native: &SandboxResponse,
) -> bool {
    legacy_connect_should_touch(current_policy, requested_timeout_secs)
        || should_ensure_usable_pod_on_connect(native)
}

fn legacy_connect_should_touch(
    current_policy: &AutoLifecyclePolicy,
    requested_timeout_secs: Option<u32>,
) -> bool {
    requested_timeout_secs.is_some() || e2b_policy_for_refresh(current_policy).is_some()
}

pub(in crate::routes::e2b) fn teardown_lifecycle_connect_error(
    sandbox: &Sandbox,
) -> Option<E2bApiError> {
    let lifecycle = sandbox.lifecycle.trim().to_ascii_lowercase();
    match lifecycle.parse::<SandboxLifecycle>() {
        Ok(SandboxLifecycle::Failed) => Some(E2bApiError::failed_to_place_sandbox()),
        Ok(SandboxLifecycle::Quarantined) => Some(E2bApiError::sandbox_quarantined()),
        Ok(SandboxLifecycle::Stopped) => Some(E2bApiError::not_found("Sandbox")),
        Ok(SandboxLifecycle::Stopping | SandboxLifecycle::Deleting) => {
            Some(E2bApiError::sandbox_not_ready())
        }
        Ok(_) => None,
        Err(_) if pplx_space_sandbox_model::is_tombstone(&lifecycle) => {
            Some(E2bApiError::not_found("Sandbox"))
        }
        Err(_) => None,
    }
}

fn connect_recovery_lifecycle_allows_wake(sandbox: &Sandbox) -> bool {
    teardown_lifecycle_connect_error(sandbox).is_none()
}

fn should_wake_after_missed_connect_touch(sandbox: &Sandbox, native: &SandboxResponse) -> bool {
    connect_recovery_lifecycle_allows_wake(sandbox)
        && (should_wake_on_connect(sandbox, native)
            || translate_sandbox_state(native) == Some(SandboxStateE2b::Running)
            || matches!(
                sandbox.lifecycle.parse::<SandboxLifecycle>(),
                Ok(SandboxLifecycle::Started | SandboxLifecycle::Restoring)
            ))
}

pub(in crate::routes::e2b) fn connect_touch_recovery(
    touch_outcome: LiveKeepaliveTouchOutcome,
    sandbox: &Sandbox,
    native: &SandboxResponse,
    retries_remaining: usize,
) -> ConnectTouchRecovery {
    match touch_outcome {
        LiveKeepaliveTouchOutcome::Delivered => ConnectTouchRecovery::Continue,
        LiveKeepaliveTouchOutcome::TransportUnavailable => ConnectTouchRecovery::Timeout,
        LiveKeepaliveTouchOutcome::RuntimeUnreachable
            if connect_recovery_lifecycle_allows_wake(sandbox)
                && should_wake_on_connect(sandbox, native) =>
        {
            ConnectTouchRecovery::Wake
        }
        LiveKeepaliveTouchOutcome::RuntimeUnreachable
            if can_retry_unreachable_connect_touch(native, retries_remaining) =>
        {
            ConnectTouchRecovery::Retry
        }
        LiveKeepaliveTouchOutcome::NotStarted | LiveKeepaliveTouchOutcome::RuntimeUnreachable
            if should_wake_after_missed_connect_touch(sandbox, native) =>
        {
            ConnectTouchRecovery::Wake
        }
        LiveKeepaliveTouchOutcome::NotStarted | LiveKeepaliveTouchOutcome::RuntimeUnreachable => {
            ConnectTouchRecovery::Timeout
        }
    }
}
