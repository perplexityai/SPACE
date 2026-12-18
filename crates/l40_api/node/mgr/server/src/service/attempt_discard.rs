//! Discard an attempt's disk clone only while it's still uncommitted. The
//! lineage check and the delete run as one operation under the same exclusion
//! as `CommitAttemptDisk`, so a discard delivered or retried after a commit is
//! refused rather than deleting the displaced original that now holds the
//! clone's name. That original now sits in node-manager's attempt namespace,
//! which only that sandbox's cleanup removes so far.
use std::fs::File;
use std::path::Path;

use pplx_space_sandbox_model::sandbox_storage::DiskFile;
use tonic::{Request, Response, Status};

use super::attempt_namespace::{AttemptDirs, AttemptRoot};
#[cfg(test)]
use super::commit_exchange::FileIdentity;
use super::commit_exchange::{BootedFiles, booted_files_at};
use super::launch_source::{self, AttemptDisk, AttemptDiskState};
use super::{ALLOW_NODE_ADMIN_OR_SBXMGR, NodeManagerService, artifact_fs};
use crate::clone_cleanup::{CloneDisposalError, commit_transaction, destroy_pinned_subvolume};
use crate::proto::{DiscardAttemptDiskRequest, DiscardAttemptDiskResponse};

/// The delete may be done but isn't known to be durable: retry to finish it.
fn uncommitted(error: std::io::Error) -> Status {
    Status::unavailable(format!(
        "attempt disk discard isn't committed yet; retry: {error}"
    ))
}

/// A refusal whose message starts with the observed state, so it can be
/// matched in logs.
fn refuse(state: &str, name: &str, why: &str) -> Status {
    Status::failed_precondition(format!("{state}: attempt disk {name} {why}"))
}

#[cfg(test)]
pub(super) fn discard_in(
    dirs: &AttemptDirs,
    disk: &AttemptDisk,
    booted: Option<FileIdentity>,
    live: bool,
) -> Result<bool, Status> {
    let f = || Ok(booted.map(BootedFiles::File));
    discard_in_booted(dirs, disk, f, || Ok(live))
}

/// Delete `disk`'s clone if it's a writable snapshot of the current
/// `instance/` that `booted`, the jail's rootfs, doesn't live on. With a
/// `live` VM, `booted` must be proven to live on `instance/`. Returns whether a clone was
/// deleted. Every other target is refused and left as it was. The delete goes
/// by ID through the descriptor lineage was proved on, so a name swapped in
/// meanwhile is never the one deleted.
fn discard_in_booted(
    dirs: &AttemptDirs,
    disk: &AttemptDisk,
    booted: impl FnOnce() -> Result<Option<BootedFiles>, Status>,
    live: impl FnOnce() -> Result<bool, Status>,
) -> Result<bool, Status> {
    let name = disk.snapshot_name();
    let sandbox = &dirs.sandbox;
    let Some((_, instance, clone)) = launch_source::open_parts(dirs, &name)? else {
        // A retry after a crash may find a delete that isn't committed yet.
        if artifact_fs::btrfs::is_on_btrfs(sandbox).map_err(artifact_fs::error)? {
            commit_transaction(sandbox).map_err(uncommitted)?;
        }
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
        Err(error) => return Err(refuse("UNPROVEN", &name, error.message())),
    }
    let booted = booted().map_err(|e| refuse("UNPROVEN", &name, e.message()))?;
    let live = live()?;
    // Each btrfs subvolume has its own st_dev, so this holds even after the
    // bound rootfs or COW is renamed or replaced inside the clone.
    let dev = |directory: &File| {
        nix::sys::stat::fstat(directory)
            .map(|stat| stat.st_dev)
            .map_err(|errno| artifact_fs::error(std::io::Error::from(errno)))
    };
    let clone_dev = dev(&clone)?;
    if booted.is_some_and(|booted| booted.matches_subvolume(clone_dev)) {
        return Err(refuse("PENDING_BOOTED", &name, "holds the jail's rootfs"));
    }
    // A running VM keeps its disk open even if its bind went away, so only
    // a bind whose every backing lives on instance/ clears it.
    let instance_dev = dev(&instance)?;
    if live && !booted.is_some_and(|booted| booted.all_on_subvolume(instance_dev)) {
        return Err(refuse(
            "RUNNING",
            &name,
            "may back the running VM, whose rootfs isn't proven to be instance/",
        ));
    }
    // Attempt clones are writable; a read-only one is an ordinary snapshot
    // under the attempt's name, not this attempt's disk.
    if artifact_fs::btrfs::is_readonly(&clone).map_err(artifact_fs::error)? {
        return Err(refuse(
            "READONLY",
            &name,
            "is read-only, so it isn't an attempt clone",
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
    match destroy_pinned_subvolume(&clone) {
        Ok(true) => {
            // Acknowledge only a delete that survives a host crash.
            commit_transaction(sandbox).map_err(uncommitted)?;
            Ok(true)
        }
        Ok(false) => Err(refuse("UNPROVEN", &name, "isn't a subvolume root")),
        Err(CloneDisposalError::Io(error)) if error.raw_os_error() == Some(libc::ENOTEMPTY) => {
            Err(refuse("NESTED", &name, "holds another subvolume"))
        }
        Err(error) => Err(artifact_fs::error(error)),
    }
}

/// The handler's work under its locks: confirm the sandbox and attempt clone
/// exist, then inspect `jail_root` and whether a VM is `live` before discarding.
/// A missing sandbox or already-removed clone is an idempotent no-op.
fn discard_at(
    root: &AttemptRoot,
    jail_root: &Path,
    disk: &AttemptDisk,
    live: impl FnOnce() -> Result<bool, Status>,
) -> Result<bool, Status> {
    match root.open(disk.sandbox_id()) {
        Ok(dirs) => discard_in_booted(&dirs, disk, || booted_files_at(jail_root), live),
        Err(error) if error.code() == tonic::Code::NotFound => Ok(false),
        Err(error) => Err(error),
    }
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
                    let jail_root = pplx_space_host_layout::paths::jail_root(&sandbox_id);
                    let live = || {
                        Ok(super::runtime::firecracker_before_jail_rebuild(&sandbox_id)?.is_some())
                    };
                    let was_present = discard_at(&AttemptRoot::node(), &jail_root, &disk, live)?;
                    Ok(Response::new(DiscardAttemptDiskResponse { was_present }))
                })
                .await
        })
        .await
    }
}

#[cfg(test)]
mod tests;
