//! Publish an attempt's disk clone as `instance/` while its VM runs. The
//! exchange swaps directory entries only: the VM's open rootfs, bound from the
//! clone at launch, keeps its inode, so it follows the clone into `instance/`.
//! The displaced `instance/` lands under the clone's name and is made
//! read-only, so nothing writes the protected disk in place.
use std::ffi::OsStr;
use std::fs::File;
use std::os::unix::fs::MetadataExt;
use std::path::Path;

use tonic::{Request, Response, Status};

use super::launch_source::{self, AttemptDisk, AttemptDiskState};
use super::{ALLOW_NODE_ADMIN_OR_SBXMGR, NodeManagerService, artifact_fs, trusted_paths};
use crate::proto::{
    CommitAttemptDiskRequest, CommitAttemptDiskResponse, InspectAttemptDiskRequest,
    InspectAttemptDiskResponse,
};

const ROOTFS: &str = "rootfs.ext4";
const SNAPSHOTS: &str = "snapshots";

/// A file's `(st_dev, st_ino)`. A bind mount reports its source's identity.
pub(super) type FileIdentity = (libc::dev_t, libc::ino_t);

pub(super) fn file_identity(directory: &File, name: &str) -> Result<Option<FileIdentity>, Status> {
    match nix::sys::stat::fstatat(directory, name, nix::fcntl::AtFlags::AT_SYMLINK_NOFOLLOW) {
        Ok(stat) => Ok(Some((stat.st_dev, stat.st_ino))),
        Err(nix::errno::Errno::ENOENT) => Ok(None),
        Err(errno) => Err(artifact_fs::error(std::io::Error::from(errno))),
    }
}

/// The identity of the rootfs bound into the sandbox's VM jail, if any.
pub(super) fn jail_rootfs(sandbox_id: &str) -> Result<Option<FileIdentity>, Status> {
    jail_rootfs_at(&pplx_space_host_layout::paths::jail_root(sandbox_id))
}

/// Only a confirmed absence means no VM: a lookup that fails for another
/// reason, such as EIO, is an error rather than "no jail".
pub(super) fn jail_rootfs_at(root: &Path) -> Result<Option<FileIdentity>, Status> {
    if !root.try_exists().map_err(artifact_fs::error)? {
        return Ok(None);
    }
    match trusted_paths::open_directory(root) {
        Ok(jail) => booted_identity(&jail),
        Err(error) if error.code() == tonic::Code::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

/// The jail rootfs's identity. A bound encrypted composite stands for the
/// origin file it reads ([`super::encrypted_attempt::booted_identity`]).
fn booted_identity(jail: &File) -> Result<Option<FileIdentity>, Status> {
    match nix::sys::stat::fstatat(jail, ROOTFS, nix::fcntl::AtFlags::AT_SYMLINK_NOFOLLOW) {
        Ok(stat) => super::encrypted_attempt::booted_identity(&stat).map(Some),
        Err(nix::errno::Errno::ENOENT) => Ok(None),
        Err(errno) => Err(artifact_fs::error(std::io::Error::from(errno))),
    }
}

/// Exchange a pending clone into `instance/`, or confirm an earlier exchange.
/// `booted` is the identity of the running VM's rootfs. Returns whether the
/// exchange had already happened.
pub(super) fn commit_in(
    sandbox: &File,
    disk: &AttemptDisk,
    booted: Option<FileIdentity>,
) -> Result<bool, Status> {
    let name = disk.snapshot_name();
    let Some((snapshots, instance, clone)) = launch_source::open_parts(sandbox, &name)? else {
        return Err(Status::not_found(format!("attempt disk {name} is absent")));
    };
    // The displaced copy is sealed through a descriptor that lineage already
    // validated, never by reopening its name, which a peer could replace.
    let (already_committed, displaced) = match launch_source::state_of(&instance, &clone)? {
        // `clone` names the displaced copy, for instance after a crash
        // between the exchange and the seal.
        AttemptDiskState::Committed => {
            if booted.is_some() && booted != file_identity(&instance, ROOTFS)? {
                return Err(Status::failed_precondition(format!(
                    "the running VM doesn't boot from committed attempt disk {name}"
                )));
            }
            (true, clone)
        }
        AttemptDiskState::Pending => {
            if booted.is_none() || booted != file_identity(&clone, ROOTFS)? {
                return Err(Status::failed_precondition(format!(
                    "the running VM doesn't boot from attempt disk {name}"
                )));
            }
            super::encrypted_attempt::require_booted_cow(disk.sandbox_id(), &clone)?;
            exchange_published(sandbox, &snapshots, &name, &instance, &clone)?;
            // The pre-exchange `instance/` is now the displaced copy.
            (false, instance)
        }
        AttemptDiskState::Absent => {
            return Err(Status::internal(format!("attempt disk {name} misread")));
        }
    };
    artifact_fs::btrfs::set_readonly(&displaced, true).map_err(artifact_fs::error)?;
    Ok(already_committed)
}

fn exchange(sandbox: &File, snapshots: &File, name: &str) -> Result<(), Status> {
    rustix::fs::renameat_with(
        snapshots,
        OsStr::new(name),
        sandbox,
        "instance",
        rustix::fs::RenameFlags::EXCHANGE,
    )
    .map_err(|error| artifact_fs::error(std::io::Error::from(error)))?;
    sandbox.sync_all().map_err(artifact_fs::error)?;
    snapshots.sync_all().map_err(artifact_fs::error)
}

/// Exchange `name` into `instance/`, then prove both names hold what's
/// expected. A name replaced after validation is swapped back only when the
/// name then holds the validated `instance`, and the reversal is proven the
/// same way. Anything unproven is left as found and reported as such.
fn exchange_published(
    sandbox: &File,
    snapshots: &File,
    name: &str,
    instance: &File,
    clone: &File,
) -> Result<(), Status> {
    let opened =
        |parent: &File, entry: &str| artifact_fs::directory(parent, OsStr::new(entry)).ok();
    let is = |held: &Option<File>, expected: &File| {
        held.as_ref()
            .is_some_and(|held| launch_source::same_subvolume(held, expected).unwrap_or(false))
    };
    let unproven = || {
        Status::internal(format!(
            "instance/ and attempt disk {name} are unproven after the exchange; left as found"
        ))
    };
    exchange(sandbox, snapshots, name)?;
    let (published, displaced) = (opened(sandbox, "instance"), opened(snapshots, name));
    if is(&published, clone) && is(&displaced, instance) {
        return Ok(());
    }
    let (Some(published), true) = (published, is(&displaced, instance)) else {
        return Err(unproven());
    };
    exchange(sandbox, snapshots, name)?;
    if !is(&opened(sandbox, "instance"), instance) || !is(&opened(snapshots, name), &published) {
        return Err(unproven());
    }
    Err(Status::aborted(format!(
        "attempt disk {name} was replaced before the exchange; reverted"
    )))
}

/// A launch retry may adopt a resident VM only if it already runs on the
/// requested attempt's disk, pending or committed, in the requested mode.
pub(super) async fn require_resident_boots(
    disk: AttemptDisk,
    encrypted: bool,
) -> Result<(), Status> {
    tokio::task::spawn_blocking(move || {
        let sandbox_id = disk.sandbox_id().to_string();
        resident_boots_from(&sandbox_dir(&disk)?, &disk, jail_rootfs(&sandbox_id)?)?;
        let jail = pplx_space_host_layout::paths::jail_root(&sandbox_id);
        resident_mode_matches(&trusted_paths::open_directory(&jail)?, encrypted)
    })
    .await
    .map_err(|error| Status::internal(format!("attempt disk check failed: {error}")))?
}

fn resident_boots_from(
    sandbox: &File,
    disk: &AttemptDisk,
    booted: Option<FileIdentity>,
) -> Result<(), Status> {
    let name = disk.snapshot_name();
    let expected = match launch_source::open_pair(sandbox, &name)? {
        Some((instance, clone)) => match launch_source::state_of(&instance, &clone)? {
            AttemptDiskState::Pending => file_identity(&clone, ROOTFS)?,
            AttemptDiskState::Committed => file_identity(&instance, ROOTFS)?,
            AttemptDiskState::Absent => None,
        },
        None => None,
    };
    if booted.is_none() || booted != expected {
        return Err(Status::failed_precondition(format!(
            "the resident VM doesn't boot from attempt disk {name}"
        )));
    }
    Ok(())
}

/// An encrypted VM's composite stands for the `rootfs.ext4` a plaintext VM
/// binds, so the mode is checked apart: a block device or a file.
fn resident_mode_matches(jail: &File, encrypted: bool) -> Result<(), Status> {
    let stat = nix::sys::stat::fstatat(jail, ROOTFS, nix::fcntl::AtFlags::AT_SYMLINK_NOFOLLOW)
        .map_err(|errno| artifact_fs::error(std::io::Error::from(errno)))?;
    if (stat.st_mode & libc::S_IFMT == libc::S_IFBLK) != encrypted {
        return Err(Status::failed_precondition(
            "the resident VM doesn't run in the requested encryption mode",
        ));
    }
    Ok(())
}

/// A snapshot directory checked not to hold the running VM's rootfs.
/// `identity` is `None` when it was absent then, so nothing is deleted.
#[derive(Debug)]
pub(super) struct CheckedSnapshot {
    dir: std::path::PathBuf,
    identity: Option<(u64, u64)>,
}

/// Refuse to delete a snapshot whose rootfs the sandbox's VM is running on.
/// btrfs deletes a subvolume even while a file in it is bind-mounted, which
/// would orphan the running disk. The checked directory is returned so the
/// delete can go through it, see [`remove_checked`].
pub(super) fn refuse_if_booted(
    sandbox_id: &str,
    snapshot_dir: &Path,
) -> Result<Option<CheckedSnapshot>, Status> {
    refuse_if_booted_from(jail_rootfs(sandbox_id)?, snapshot_dir)
}

fn refuse_if_booted_from(
    booted: Option<FileIdentity>,
    snapshot_dir: &Path,
) -> Result<Option<CheckedSnapshot>, Status> {
    if booted.is_none() {
        return Ok(None);
    }
    let snapshot = match trusted_paths::open_directory(snapshot_dir) {
        Ok(snapshot) => snapshot,
        Err(error) if error.code() == tonic::Code::NotFound => {
            return Ok(Some(CheckedSnapshot {
                dir: snapshot_dir.to_path_buf(),
                identity: None,
            }));
        }
        Err(error) => return Err(error),
    };
    if file_identity(&snapshot, ROOTFS)? == booted {
        return Err(Status::failed_precondition(
            "the running VM boots from this snapshot; commit or stop it first",
        ));
    }
    let checked = snapshot.metadata().map_err(artifact_fs::error)?;
    Ok(Some(CheckedSnapshot {
        dir: snapshot_dir.to_path_buf(),
        identity: Some((checked.dev(), checked.ino())),
    }))
}

/// DeleteBtrfsSnapshot's decision: refuse the running VM's disk, delete a
/// snapshot under a running VM only through its checked identity, and keep
/// everything when the jail lookup fails. Returns whether it deleted.
pub(super) fn delete_unless_booted(
    jail: &Path,
    snapshot: &Path,
    delete: impl FnOnce(&Path) -> Result<bool, Status>,
) -> Result<bool, Status> {
    let checked = refuse_if_booted_from(jail_rootfs_at(jail)?, snapshot)?;
    if !snapshot.try_exists().map_err(artifact_fs::error)? {
        return Ok(false);
    }
    match &checked {
        Some(checked) => remove_checked(checked, snapshot),
        None => delete(snapshot),
    }
}

/// [`refuse_if_booted`] for a generic cache-artifact delete, which can name
/// a snapshot, or a file inside one, under `CACHE_DIR/<sandbox>/snapshots/`.
pub(super) fn refuse_if_booted_artifact(
    sandbox_id: &str,
    path: &Path,
) -> Result<Option<CheckedSnapshot>, Status> {
    let snapshots = Path::new(super::CACHE_DIR).join(sandbox_id).join(SNAPSHOTS);
    match booted_candidate(&snapshots, path) {
        Some(dir) if attempt_directory(&dir, path)? => Err(Status::failed_precondition(
            "an attempt disk is deleted with DeleteBtrfsSnapshot",
        )),
        Some(snapshot) => refuse_if_booted(sandbox_id, &snapshot),
        None => Ok(None),
    }
}

/// Only an existing directory can be an attempt clone, whose device stack
/// DeleteBtrfsSnapshot closes first; a missing target stays a no-op.
fn attempt_directory(dir: &Path, path: &Path) -> Result<bool, Status> {
    if !launch_source::is_attempt_name(dir.file_name().unwrap_or_default()) {
        return Ok(false);
    }
    match std::fs::symlink_metadata(dir) {
        Ok(entry) => Ok(entry.is_dir() && path.try_exists().map_err(artifact_fs::error)?),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(artifact_fs::error(error)),
    }
}

/// Remove `path`, the checked snapshot or an entry inside it, only through
/// the snapshot directory [`refuse_if_booted`] checked. A replaced snapshot
/// is refused rather than deleted.
pub(super) fn remove_checked(checked: &CheckedSnapshot, path: &Path) -> Result<bool, Status> {
    let changed = || Status::aborted("the snapshot changed after its booted check; retry");
    let Some(identity) = checked.identity else {
        return Ok(false);
    };
    let (parent, name) = artifact_fs::parent(&checked.dir)?;
    let Ok(rest) = path.strip_prefix(&checked.dir) else {
        return Err(Status::invalid_argument(
            "path isn't inside the checked snapshot",
        ));
    };
    let mut names: Vec<&OsStr> = Vec::new();
    for component in rest.components() {
        let std::path::Component::Normal(part) = component else {
            return Err(Status::invalid_argument("path must be normalized"));
        };
        names.push(part);
    }
    let Some((leaf, ancestors)) = names.split_last() else {
        return crate::clone_cleanup::remove_identified_at(&parent, name, Some(identity)).map_err(
            |error| match error {
                crate::clone_cleanup::CloneDisposalError::RootIdentity => changed(),
                error => artifact_fs::error(error),
            },
        );
    };
    let mut directory = match open_child(&parent, name)? {
        Some(snapshot) if same_identity(&snapshot, identity)? => snapshot,
        Some(_) => return Err(changed()),
        None => return Ok(false),
    };
    for ancestor in ancestors {
        match open_child(&directory, ancestor)? {
            Some(child) => directory = child,
            None => return Ok(false),
        }
    }
    artifact_fs::remove_at(&directory, leaf)
}

fn open_child(parent: &File, name: &OsStr) -> Result<Option<File>, Status> {
    match nix::fcntl::openat(
        parent,
        name,
        artifact_fs::DIRECTORY,
        nix::sys::stat::Mode::empty(),
    ) {
        Ok(fd) => Ok(Some(File::from(fd))),
        Err(nix::errno::Errno::ENOENT) => Ok(None),
        Err(errno) => Err(artifact_fs::error(std::io::Error::from(errno))),
    }
}

fn same_identity(directory: &File, identity: (u64, u64)) -> Result<bool, Status> {
    let actual = directory.metadata().map_err(artifact_fs::error)?;
    Ok((actual.dev(), actual.ino()) == identity)
}

/// The snapshot under `snapshots` that holds `path`, if any.
fn booted_candidate(snapshots: &Path, path: &Path) -> Option<std::path::PathBuf> {
    let rest = path.strip_prefix(snapshots).ok()?;
    rest.components()
        .next()
        .map(|snapshot| snapshots.join(snapshot))
}

/// Refuse while the resident VM boots from a pending clone. A capture exports
/// `instance/`'s rootfs, which isn't the disk that VM writes, so its VM state
/// and disk wouldn't match. An ordinary launch adopting that VM would join a
/// trial it never opted into.
pub(super) async fn refuse_resident_trial(sandbox_id: &str) -> Result<(), Status> {
    let sandbox_id = sandbox_id.to_owned();
    tokio::task::spawn_blocking(move || {
        let jail = pplx_space_host_layout::paths::jail_root(&sandbox_id);
        let root = format!("{}/{sandbox_id}", super::CACHE_DIR);
        refuse_resident_trial_at(&jail, root.as_ref())
    })
    .await
    .map_err(|error| Status::internal(format!("attempt disk check failed: {error}")))?
}

pub(super) fn refuse_resident_trial_at(jail: &Path, root: &Path) -> Result<(), Status> {
    let Some(booted) = jail_rootfs_at(jail)? else {
        return Ok(());
    };
    match trusted_paths::open_directory(root) {
        Ok(sandbox) => refuse_resident_trial_in(&sandbox, booted),
        Err(error) if error.code() == tonic::Code::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

fn refuse_resident_trial_in(sandbox: &File, booted: FileIdentity) -> Result<(), Status> {
    // A VM booted from instance/ isn't running a pending trial, so an
    // ordinary capture doesn't depend on snapshots/ being readable.
    if let Ok(instance) = artifact_fs::directory(sandbox, "instance".as_ref())
        && matches!(file_identity(&instance, ROOTFS), Ok(Some(rootfs)) if rootfs == booted)
    {
        return Ok(());
    }
    let snapshots = match artifact_fs::directory(sandbox, SNAPSHOTS.as_ref()) {
        Ok(snapshots) => snapshots,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(artifact_fs::error(error)),
    };
    for name in artifact_fs::entries(&snapshots)? {
        if !launch_source::is_attempt_name(&name) {
            continue;
        }
        let clone = match artifact_fs::directory(&snapshots, &name) {
            Ok(clone) => clone,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(artifact_fs::error(error)),
        };
        if file_identity(&clone, ROOTFS)? == Some(booted) {
            return Err(Status::failed_precondition(format!(
                "the VM boots from pending attempt disk {}; commit or discard it first",
                name.to_string_lossy()
            )));
        }
    }
    Ok(())
}

/// No attempt-named subvolume is restored over `instance/`. A writable clone
/// is a trial disk, published only through [`commit_in`]. A sealed displaced
/// copy is the pre-commit disk, and an instance restored from it would still
/// read as that attempt's commit.
pub(super) fn refuse_restore_of_trial_clone(name: &str) -> Result<(), Status> {
    if launch_source::is_attempt_name(OsStr::new(name)) {
        return Err(Status::failed_precondition(format!(
            "attempt disk {name} can't be restored; commit or discard its trial instead"
        )));
    }
    Ok(())
}

fn sandbox_dir(disk: &AttemptDisk) -> Result<File, Status> {
    trusted_paths::open_directory(disk.sandbox_dir().as_ref())
}

impl NodeManagerService {
    pub(super) async fn commit_attempt_disk(
        &self,
        request: Request<CommitAttemptDiskRequest>,
    ) -> Result<Response<CommitAttemptDiskResponse>, Status> {
        self.authorize_peer(&request, "CommitAttemptDisk", ALLOW_NODE_ADMIN_OR_SBXMGR)?;
        let req = request.into_inner();
        let disk = AttemptDisk::parse(&req.sandbox_id, &req.attempt_id)?;
        self.run_artifact_mutation(&req.sandbox_id, move |service| async move {
            let sandbox_id = disk.sandbox_id().to_string();
            let gate = service.lock_sandbox_cgroups(&sandbox_id).await;
            service
                .check_filesystem_execution(&sandbox_id, req.execution_fence.as_ref())
                .await?;
            service
                .off_runtime("commit attempt disk", move || {
                    let _gate = gate;
                    let booted = match super::runtime::firecracker_before_jail_rebuild(&sandbox_id)?
                    {
                        Some(_) => jail_rootfs(&sandbox_id)?,
                        None => None,
                    };
                    let already_committed = commit_in(&sandbox_dir(&disk)?, &disk, booted)?;
                    Ok(Response::new(CommitAttemptDiskResponse {
                        already_committed,
                    }))
                })
                .await
        })
        .await
    }

    /// COMMITTED means exchanged. The displaced copy is sealed in the same
    /// commit call, so a recovery repeats CommitAttemptDisk to finish a seal.
    pub(super) async fn inspect_attempt_disk(
        &self,
        request: Request<InspectAttemptDiskRequest>,
    ) -> Result<Response<InspectAttemptDiskResponse>, Status> {
        use crate::proto::AttemptDiskState as Wire;
        self.authorize_peer(&request, "InspectAttemptDisk", ALLOW_NODE_ADMIN_OR_SBXMGR)?;
        let req = request.into_inner();
        let disk = AttemptDisk::parse(&req.sandbox_id, &req.attempt_id)?;
        self.off_runtime("inspect attempt disk", move || {
            let observed = match sandbox_dir(&disk) {
                Ok(sandbox) => launch_source::inspect(&sandbox, &disk)?,
                Err(error) if error.code() == tonic::Code::NotFound => AttemptDiskState::Absent,
                Err(error) => return Err(error),
            };
            let state = match observed {
                AttemptDiskState::Absent => Wire::Absent,
                AttemptDiskState::Pending => Wire::Pending,
                AttemptDiskState::Committed => Wire::Committed,
            };
            Ok(Response::new(InspectAttemptDiskResponse {
                state: state as i32,
            }))
        })
        .await
    }
}

#[cfg(test)]
mod tests;
