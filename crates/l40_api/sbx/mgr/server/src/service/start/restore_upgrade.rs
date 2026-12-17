//! A suspended restore that upgrades its execution environment.
//!
//! An upgrading restore is an ordinary suspended restore that cold-boots the
//! selected checkpoint's disk under a newer execution environment instead of
//! loading the checkpoint's memory and VM state. Only sandbox-manager sets
//! [`RestoreUpgradeTarget`]; it's never read from a `StartRequest` field.
#![expect(
    dead_code,
    reason = "the upgrading restore adopts it in a later change"
)]

use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_sandbox_model::SandboxActivationAttemptId;
use tonic::Status;

use crate::state::SandboxState;

/// The environment an upgrading restore boots the checkpoint's disk under,
/// and the activation attempt that owns its working disk.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::service) struct RestoreUpgradeTarget {
    pub(in crate::service) target_environment: EnvironmentReference,
    pub(in crate::service) activation_attempt_id: SandboxActivationAttemptId,
}

/// Refuse an upgrade target the restore can't honor before anything on the
/// node changes: it boots only into `Started`, and its attempt must be the
/// route identity's activation attempt, the one the restore's claim records.
pub(super) fn validate_restore_upgrade_target(
    target: &RestoreUpgradeTarget,
    target_state: SandboxState,
    route_activation_attempt_id: Option<SandboxActivationAttemptId>,
) -> Result<(), Status> {
    if target_state != SandboxState::Started {
        return Err(Status::failed_precondition(
            "a restore upgrade boots only into the started lifecycle",
        ));
    }
    if route_activation_attempt_id != Some(target.activation_attempt_id) {
        return Err(Status::failed_precondition(
            "a restore upgrade's attempt isn't the route identity's activation attempt",
        ));
    }
    Ok(())
}
