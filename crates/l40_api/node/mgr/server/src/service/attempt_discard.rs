//! Discard an attempt's disk clone only while it's still uncommitted. The
//! lineage check and the delete run as one operation under the same exclusion
//! as `CommitAttemptDisk`, so a discard delivered or retried after a commit is
//! refused rather than deleting the displaced original that now holds the
//! clone's name. Retiring that original stays with `DeleteBtrfsSnapshot`.
use std::fs::File;
use std::os::unix::fs::MetadataExt;

use pplx_space_sandbox_model::sandbox_storage::DiskFile;
use tonic::{Request, Response, Status};

use super::commit_exchange::{FileIdentity, file_identity, jail_rootfs};
use super::launch_source::{self, AttemptDisk, AttemptDiskState};
use super::{ALLOW_NODE_ADMIN_OR_SBXMGR, NodeManagerService, artifact_fs, trusted_paths};
use crate::clone_cleanup::{CloneDisposalError, remove_identified_at};
use crate::proto::{DiscardAttemptDiskRequest, DiscardAttemptDiskResponse};

const ROOTFS: &str = "rootfs.ext4";

/// A refusal whose message starts with the observed state, so it can be
/// matched in logs.
fn refuse(state: &str, name: &str, why: &str) -> Status {
    Status::failed_precondition(format!("{state}: attempt disk {name} {why}"))
}

/// Delete `disk`'s clone if it's a snapshot of the current `instance/` and
/// `booted` isn't its rootfs. Returns whether a clone was deleted. Every
/// other target is refused and left as it was.
pub(super) fn discard_in(
    sandbox: &File,
    disk: &AttemptDisk,
    booted: Option<FileIdentity>,
) -> Result<bool, Status> {
    let name = disk.snapshot_name();
    let Some((snapshots, instance, clone)) = launch_source::open_parts(sandbox, &name)? else {
        return Ok(false);
    };
    match launch_source::state_of(&instance, &clone) {
        Ok(AttemptDiskState::Pending) => {}
        Ok(AttemptDiskState::Committed) => {
            return Err(refuse(
                "COMMITTED",
                &name,
                "is committed, so its name holds the displaced original",
            ));
        }
        Ok(AttemptDiskState::Absent) => return Ok(false),
        Err(error) => return Err(refuse("UNRELATED", &name, error.message())),
    }
    if booted.is_some() && booted == file_identity(&clone, ROOTFS)? {
        return Err(refuse(
            "PENDING_BOOTED",
            &name,
            "is the running VM's rootfs",
        ));
    }
    for file in launch_source::ENCRYPTED_DISK_FILES {
        if artifact_fs::disk_file_at(&clone, file)? != DiskFile::Absent {
            return Err(refuse(
                "ENCRYPTED",
                &name,
                "holds an encrypted or pool disk, which this node-manager can't discard",
            ));
        }
    }
    let identity = clone.metadata().map_err(artifact_fs::error)?;
    remove_identified_at(
        &snapshots,
        name.as_ref(),
        Some((identity.dev(), identity.ino())),
    )
    .map_err(|error| match error {
        CloneDisposalError::RootIdentity => Status::aborted(format!(
            "attempt disk {name} changed during its discard; retry"
        )),
        error => artifact_fs::error(error),
    })
}

impl NodeManagerService {
    pub(super) async fn discard_attempt_disk(
        &self,
        request: Request<DiscardAttemptDiskRequest>,
    ) -> Result<Response<DiscardAttemptDiskResponse>, Status> {
        self.authorize_peer(&request, "DiscardAttemptDisk", ALLOW_NODE_ADMIN_OR_SBXMGR)?;
        let req = request.into_inner();
        let disk = AttemptDisk::parse(&req.sandbox_id, &req.attempt_id)?;
        if req.execution_fence.is_none() {
            return Err(Status::invalid_argument(
                "DiscardAttemptDisk needs an execution fence",
            ));
        }
        self.run_artifact_mutation(&req.sandbox_id, move |service| async move {
            let sandbox_id = disk.sandbox_id().to_string();
            let gate = service.lock_sandbox_cgroups(&sandbox_id).await;
            service
                .check_filesystem_execution(&sandbox_id, req.execution_fence.as_ref())
                .await?;
            service
                .off_runtime("discard attempt disk", move || {
                    let _gate = gate;
                    // Any rootfs still bound into the jail counts as booted,
                    // even without a running VM: fail closed.
                    let booted = jail_rootfs(&sandbox_id)?;
                    let was_present =
                        match trusted_paths::open_directory(disk.sandbox_dir().as_ref()) {
                            Ok(sandbox) => discard_in(&sandbox, &disk, booted)?,
                            Err(error) if error.code() == tonic::Code::NotFound => false,
                            Err(error) => return Err(error),
                        };
                    Ok(Response::new(DiscardAttemptDiskResponse { was_present }))
                })
                .await
        })
        .await
    }
}

#[cfg(test)]
mod tests;
