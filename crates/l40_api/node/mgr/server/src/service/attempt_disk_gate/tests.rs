use std::ffi::OsStr;

use super::*;
use crate::service::tests::service_tests::{root_request, service_for_unit_tests};

const SANDBOX: &str = "0193d1f4-6a2b-7c3d-8e4f-5a6b7c8d9e0f";
const ATTEMPT: &str = "0193d1f4-6a2b-7c3d-8e4f-000000000001";
const DISABLED: &str = "attempt-disk launch is disabled on this node";

fn attempt_name() -> String {
    super::super::launch_source::AttemptDisk::parse(SANDBOX, ATTEMPT)
        .unwrap()
        .snapshot_name()
}

#[test]
fn a_closed_gate_refuses_only_attempt_work() {
    let gate = AttemptDiskGate::default();
    assert_eq!(gate.require_open(true).unwrap_err().message(), DISABLED);
    gate.require_open(false).unwrap();
    gate.set_open(true);
    gate.require_open(true).unwrap();
}

#[test]
fn an_attempt_disk_is_cloned_only_from_a_stopped_runtime() {
    let attempt = attempt_name();
    let refused = refuse_live_clone(OsStr::new(&attempt), || Ok(true)).unwrap_err();
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
    refuse_live_clone(OsStr::new(&attempt), || Ok(false)).unwrap();
    // An ordinary snapshot never asks about the runtime.
    refuse_live_clone(OsStr::new("d-manual-20260924T120000Z"), || {
        unreachable!("an ordinary name doesn't check liveness")
    })
    .unwrap();
}

/// The real handlers refuse attempt-disk work before any other check, and
/// only while the gate is closed.
#[tokio::test]
async fn the_handlers_refuse_new_attempt_work_while_the_gate_is_closed() {
    let service = service_for_unit_tests().await;
    let source = Some(crate::proto::LaunchDiskSource {
        attempt_id: ATTEMPT.into(),
    });
    let prepare = || crate::proto::PrepareSandboxRequest {
        sandbox_id: SANDBOX.into(),
        launch_disk_source: source.clone(),
        ..Default::default()
    };
    let launch = || crate::proto::LaunchSandboxRequest {
        sandbox_id: SANDBOX.into(),
        launch_disk_source: source.clone(),
        ..Default::default()
    };
    let snapshot = || crate::proto::CreateBtrfsSnapshotRequest {
        sandbox_id: SANDBOX.into(),
        snapshot_name: attempt_name(),
        writable: true,
        execution_fence: None,
    };
    let messages = || async {
        let prepare = Box::pin(service.prepare_sandbox(root_request(prepare()))).await;
        let launch = Box::pin(service.launch_sandbox(root_request(launch()))).await;
        let snapshot = Box::pin(service.create_btrfs_snapshot(root_request(snapshot()))).await;
        [
            prepare.unwrap_err(),
            launch.unwrap_err(),
            snapshot.unwrap_err(),
        ]
        .map(|error| error.message().to_owned())
    };

    assert_eq!(messages().await, [DISABLED; 3]);
    service.attempt_disk_gate.set_open(true);
    // Open, each reaches the handler's ordinary checks.
    for message in messages().await {
        assert_ne!(message, DISABLED);
    }
}

#[test]
fn an_encrypted_attempt_is_refused_before_it_can_block_ordinary_start() {
    let refused = refuse_encrypted_clone(true, true).unwrap_err();
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
    refuse_encrypted_clone(true, false).unwrap();
    refuse_encrypted_clone(false, true).unwrap();
    // The refusal comes before capture, so no attempt name exists and an
    // ordinary prepare or launch still passes the pending-trial check.
    let temp = tempfile::tempdir().unwrap();
    let snapshots = temp.path().join("snapshots");
    std::fs::create_dir(&snapshots).unwrap();
    super::super::launch_source::refuse_pending_trial_at(&snapshots).unwrap();
}
