use pplx_space_public_api::{SandboxFailureCode, SandboxLifecycleState};

use super::*;
use crate::test_support::{FakeSpace, binding};

#[derive(Debug, PartialEq, Eq)]
enum Phase {
    Provisioning,
    Ready,
    Error,
    Deleting,
}

/// How OpenShell Gateway v0.1.13 derives a sandbox phase from driver status
/// (`derive_phase` in `openshell-server/src/compute/mod.rs`).
fn gateway_phase(status: &DriverSandboxStatus) -> Phase {
    const TRANSIENT_REASONS: [&str; 8] = [
        "reconcilererror",
        "dependenciesnotready",
        "supervisornotconnected",
        "starting",
        "containerstarting",
        "containercreated",
        "healthcheckstarting",
        "inspectfailed",
    ];
    if status.deleting {
        return Phase::Deleting;
    }
    let Some(ready) = status.conditions.iter().find(|c| c.r#type == "Ready") else {
        return Phase::Provisioning;
    };
    if ready.status.eq_ignore_ascii_case("true") {
        Phase::Ready
    } else if ready.status.eq_ignore_ascii_case("false")
        && !TRANSIENT_REASONS.contains(&ready.reason.to_ascii_lowercase().as_str())
    {
        Phase::Error
    } else {
        Phase::Provisioning
    }
}

fn bound_sandbox(state: SandboxLifecycleState) -> BoundSandbox {
    let binding = binding("sb-1");
    let space = FakeSpace::new();
    let id = space.insert(binding.to_metadata());
    space.set_state(id, state);
    BoundSandbox {
        binding,
        sandbox: space.sandboxes().remove(0),
    }
}

#[test]
fn every_space_state_reaches_the_gateway_as_the_matching_phase() {
    use SandboxLifecycleState as State;
    let states = State::ALL
        .iter()
        .cloned()
        .chain([State::Other("warming".to_owned())]);
    for state in states {
        let expected = match &state {
            State::Creating
            | State::Starting
            | State::Resuming
            | State::Restoring
            | State::Migrating => Phase::Provisioning,
            // Demo shortcut: a running VM is Ready without confirmed policy
            // enforcement (PLA-8984 replaces this).
            State::Running => Phase::Ready,
            State::Other(_) => Phase::Provisioning,
            State::Failed
            | State::Stopping
            | State::Stopped
            | State::Pausing
            | State::Paused
            | State::Suspending
            | State::Suspended => Phase::Error,
            State::Deleting | State::Deleted => Phase::Deleting,
        };
        let status = driver_sandbox(&bound_sandbox(state.clone()))
            .status
            .unwrap();
        assert_eq!(gateway_phase(&status), expected, "{state:?}");
    }
}

#[test]
fn status_identifies_the_space_sandbox_and_explains_a_failure() {
    let mut bound = bound_sandbox(SandboxLifecycleState::Failed);
    bound.sandbox.failure_code = Some(SandboxFailureCode::RuntimeFailure);

    let sandbox = driver_sandbox(&bound);

    assert_eq!(sandbox.id, "sb-1");
    assert_eq!(sandbox.workspace, "team-a");
    let status = sandbox.status.unwrap();
    assert_eq!(status.instance_id, bound.sandbox.id.to_string());
    assert!(status.conditions[0].message.contains("runtime_failure"));
}
