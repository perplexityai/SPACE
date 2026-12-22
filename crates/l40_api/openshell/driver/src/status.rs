//! Translation of SPACE sandbox state into the status OpenShell reads.

use pplx_space_openshell_protocol::openshell::compute::v1::{
    DriverCondition, DriverSandbox, DriverSandboxStatus,
};
use pplx_space_public_api::{PublicSandbox, SandboxLifecycleState};

use crate::binding::BoundSandbox;

const READY_CONDITION: &str = "Ready";
const CONDITION_TRUE: &str = "True";
const CONDITION_FALSE: &str = "False";

// The Gateway reads a false `Ready` condition as still provisioning only for
// reasons on its own short list; any other reason marks the sandbox failed.
/// A Gateway-recognized reason: the sandbox is still coming up.
const REASON_STARTING: &str = "Starting";
/// A Gateway-recognized reason: the sandbox waits on something outside it.
const REASON_DEPENDENCIES_NOT_READY: &str = "DependenciesNotReady";
const REASON_RUNNING: &str = "Running";
const REASON_FAILED: &str = "SandboxFailed";
const REASON_NOT_RUNNING: &str = "SandboxNotRunning";
const REASON_DELETING: &str = "Deleting";

#[derive(Clone, Debug, Default)]
pub enum Admission {
    #[default]
    Pending,
    Accepted,
    Rejected(String),
}

/// The sandbox OpenShell sees for a bound SPACE sandbox.
#[must_use]
pub fn driver_sandbox(bound: &BoundSandbox, admission: &Admission) -> DriverSandbox {
    DriverSandbox {
        id: bound.binding.sandbox_id.as_str().to_owned(),
        name: bound.binding.name.clone(),
        namespace: String::new(),
        spec: None,
        status: Some(driver_status(
            &bound.binding.name,
            &bound.sandbox,
            admission,
        )),
        workspace: bound.binding.workspace.clone(),
    }
}

/// Reports the SPACE sandbox ID as the instance and a single `Ready`
/// condition.
fn driver_status(
    name: &str,
    sandbox: &PublicSandbox,
    admission: &Admission,
) -> DriverSandboxStatus {
    use SandboxLifecycleState as State;

    let (status, reason, message) = match &sandbox.state {
        State::Running => match admission {
            Admission::Pending => (
                CONDITION_FALSE,
                REASON_DEPENDENCIES_NOT_READY,
                "Waiting for network policy update and gateway admission".to_owned(),
            ),
            Admission::Accepted => (
                CONDITION_TRUE,
                REASON_RUNNING,
                "SPACE policy operation succeeded and gateway configuration was accepted"
                    .to_owned(),
            ),
            Admission::Rejected(message) => (CONDITION_FALSE, "PolicyRejected", message.clone()),
        },
        State::Creating
        | State::Starting
        | State::Resuming
        | State::Restoring
        | State::Migrating => (
            CONDITION_FALSE,
            REASON_STARTING,
            format!("SPACE sandbox is {}", sandbox.state.as_str()),
        ),
        State::Failed => (
            CONDITION_FALSE,
            REASON_FAILED,
            match &sandbox.failure_code {
                Some(code) => format!("SPACE sandbox failed: {}", code.as_str()),
                None => "SPACE sandbox failed".to_owned(),
            },
        ),
        // The driver does not restart a sandbox that stopped; it has to be
        // deleted and created again.
        State::Stopping
        | State::Stopped
        | State::Pausing
        | State::Paused
        | State::Suspending
        | State::Suspended => (
            CONDITION_FALSE,
            REASON_NOT_RUNNING,
            format!("SPACE sandbox is {}", sandbox.state.as_str()),
        ),
        State::Deleting | State::Deleted => (
            CONDITION_FALSE,
            REASON_DELETING,
            format!("SPACE sandbox is {}", sandbox.state.as_str()),
        ),
        // A state this driver predates says nothing about failure, so keep
        // the sandbox provisioning rather than condemn it.
        State::Other(_) => (
            CONDITION_FALSE,
            REASON_DEPENDENCIES_NOT_READY,
            format!(
                "SPACE sandbox is in unrecognized state {}",
                sandbox.state.as_str()
            ),
        ),
    };
    DriverSandboxStatus {
        name: name.to_owned(),
        instance_id: sandbox.id.to_string(),
        conditions: vec![DriverCondition {
            r#type: READY_CONDITION.to_owned(),
            status: status.to_owned(),
            reason: reason.to_owned(),
            message,
            transition_time: Some(prost_types::Timestamp {
                seconds: sandbox.updated_at.unix_timestamp(),
                nanos: i32::try_from(sandbox.updated_at.nanosecond()).unwrap_or(0),
            }),
        }],
        deleting: matches!(sandbox.state, State::Deleting | State::Deleted),
        ..DriverSandboxStatus::default()
    }
}

#[cfg(test)]
mod tests;
