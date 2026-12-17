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
use pplx_space_node_mgr_client::NodeManagerGrpcClient;
use pplx_space_node_mgr_client::proto::{
    AttemptDiskState, DeleteBtrfsSnapshotRequest, InspectAttemptDiskRequest,
};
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

/// Every attempt disk's snapshot name starts with this.
pub(in crate::service) const ATTEMPT_DISK_PREFIX: &str = "d-operation-restore-upgrade-";

/// The snapshot under `snapshots/` that holds `attempt`'s disk: a writable
/// copy of `instance/` before the commit, and the displaced `instance/`
/// after it.
pub(in crate::service) fn attempt_disk_name(attempt: SandboxActivationAttemptId) -> String {
    format!("{ATTEMPT_DISK_PREFIX}{}", attempt.as_uuid().hyphenated())
}

pub(in crate::service) fn attempt_id_wire(attempt: SandboxActivationAttemptId) -> String {
    attempt.as_uuid().hyphenated().to_string()
}

/// Delete `attempt`'s snapshot; an absent one is already deleted.
pub(in crate::service) async fn delete_attempt_disk(
    client: &mut NodeManagerGrpcClient,
    sandbox_id: &str,
    attempt: SandboxActivationAttemptId,
) -> Result<(), Status> {
    match client
        .delete_btrfs_snapshot(DeleteBtrfsSnapshotRequest {
            sandbox_id: sandbox_id.to_string(),
            snapshot_name: attempt_disk_name(attempt),
        })
        .await
    {
        Ok(_) => Ok(()),
        Err(status) if status.code() == tonic::Code::NotFound => Ok(()),
        Err(status) => Err(status),
    }
}

/// How `attempt`'s disk relates to `instance/`.
pub(in crate::service) async fn inspect_attempt_disk(
    client: &mut NodeManagerGrpcClient,
    sandbox_id: &str,
    attempt: SandboxActivationAttemptId,
) -> Result<AttemptDiskState, Status> {
    let state = client
        .inspect_attempt_disk(InspectAttemptDiskRequest {
            sandbox_id: sandbox_id.to_string(),
            attempt_id: attempt_id_wire(attempt),
        })
        .await?
        .into_inner()
        .state();
    match state {
        AttemptDiskState::Unspecified => Err(Status::internal(
            "node-manager answered an unspecified attempt disk state",
        )),
        state => Ok(state),
    }
}

/// Delete `attempt`'s disk only while it's the uncommitted copy, and
/// confirm it's gone. `instance/` is never touched. The inspection and the
/// delete are two calls, so the caller must exclude a commit of the same
/// attempt between them: every sbx-mgr commit of an attempt disk runs under
/// the sandbox's artifact write lock, and so does every caller here.
pub(in crate::service) async fn discard_pending_attempt_disk(
    client: &mut NodeManagerGrpcClient,
    sandbox_id: &str,
    attempt: SandboxActivationAttemptId,
) -> Result<(), Status> {
    match inspect_attempt_disk(client, sandbox_id, attempt).await? {
        AttemptDiskState::Absent => return Ok(()),
        AttemptDiskState::Pending => {}
        state => {
            return Err(Status::failed_precondition(format!(
                "the attempt disk is {}, not a discardable copy",
                state.as_str_name()
            )));
        }
    }
    delete_attempt_disk(client, sandbox_id, attempt).await?;
    match inspect_attempt_disk(client, sandbox_id, attempt).await? {
        AttemptDiskState::Absent => Ok(()),
        state => Err(Status::internal(format!(
            "the attempt disk is still {} after its deletion",
            state.as_str_name()
        ))),
    }
}
