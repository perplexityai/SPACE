//! Restore target and lifecycle policy: which lifecycles a restore or wake
//! may target or recover from, and how a target maps onto the wire.

use super::*;

pub(crate) fn should_join_started_recovery(
    lifecycle: SandboxLifecycle,
    target_state: SandboxLifecycle,
) -> bool {
    lifecycle == SandboxLifecycle::Started && target_state == SandboxLifecycle::Started
}

pub(super) fn parse_sandbox_lifecycle(lifecycle: &str) -> Result<SandboxLifecycle, SubstrateError> {
    normalize_lifecycle(lifecycle)
        .parse::<SandboxLifecycle>()
        .map_err(|err| SubstrateError::Conflict {
            message: format!("invalid sandbox lifecycle for recovery: {err}"),
        })
}

/// Map a `SandboxLifecycle` target into the proto `WakeTargetState`
/// wire enum that sbx-mgr's `Wake` and `Start` accept. `Started`, `Paused`
/// and `Stopped` are the restore targets; anything else is a caller bug (and
/// the substrate-trait `restore_execution` enforces `Started` at its boundary,
/// so the user-API path is unaffected). `Stopped` is the drain's re-placement
/// of an evacuated stopped sandbox, which
/// [`KubernetesSubstrate::restore_execution_inner`] admits for evacuation
/// restores only.
pub(super) fn sandbox_lifecycle_to_wake_target_proto(
    lifecycle: SandboxLifecycle,
) -> Result<i32, SubstrateError> {
    use pplx_space_sbx_mgr_client::proto::WakeTargetState;
    match restore_transition_target_state(lifecycle)? {
        SandboxTransitionTargetState::Started => Ok(WakeTargetState::Started as i32),
        SandboxTransitionTargetState::Paused => Ok(WakeTargetState::Paused as i32),
        SandboxTransitionTargetState::Stopped => Ok(WakeTargetState::Stopped as i32),
        other => Err(SubstrateError::Conflict {
            message: format!("restore target {other:?} has no wake target state"),
        }),
    }
}

/// The activation-attempt target a restore to `lifecycle` records, and the one
/// definition of which restore targets exist.
/// [`sandbox_lifecycle_to_wake_target_proto`] maps through it, and
/// [`KubernetesSubstrate::restore_execution_inner`] calls that before claiming.
pub(super) fn restore_transition_target_state(
    lifecycle: SandboxLifecycle,
) -> Result<SandboxTransitionTargetState, SubstrateError> {
    match lifecycle {
        SandboxLifecycle::Started => Ok(SandboxTransitionTargetState::Started),
        SandboxLifecycle::Paused => Ok(SandboxTransitionTargetState::Paused),
        SandboxLifecycle::Stopped => Ok(SandboxTransitionTargetState::Stopped),
        other => Err(SubstrateError::Conflict {
            message: format!(
                "restore target_state must be Started, Paused or Stopped, got {other}"
            ),
        }),
    }
}

pub(crate) fn ensure_wake_recovery_lifecycle(sandbox: &Sandbox) -> Result<(), SubstrateError> {
    let lifecycle = parse_sandbox_lifecycle(&sandbox.lifecycle)?;
    if lifecycle == SandboxLifecycle::Suspending {
        Err(SubstrateError::suspend_in_flight(sandbox.id))
    } else if is_wake_recovery_lifecycle(&sandbox.lifecycle) {
        Ok(())
    } else {
        Err(SubstrateError::Conflict {
            message: format!(
                "sandbox cannot be woken while lifecycle is {}",
                sandbox.lifecycle
            ),
        })
    }
}
