//! Attempt-keyed disk clones. A clone is a writable btrfs snapshot of a
//! sandbox's own `instance/` under `snapshots/`, named for one attempt. A
//! launch boots from the clone so `instance/` keeps its bytes until
//! [`super::commit_exchange`] publishes the clone. The clone's identity is its
//! btrfs lineage: before the commit its parent UUID is `instance/`'s UUID, and
//! after the exchange `instance/`'s parent UUID is the displaced copy's UUID.
use std::ffi::OsStr;
use std::fs::File;

use pplx_space_host_layout::paths::INTERNAL_OPERATION_SNAPSHOT_PREFIX;
use pplx_space_sandbox_model::SandboxId;
use tonic::Status;
use uuid::Uuid;

use super::{artifact_fs, trusted_paths};

/// The clone's name is this prefix and the attempt id. It's a `d-operation-`
/// snapshot, so user snapshot listing, pruning and rollback skip it.
const ATTEMPT_DISK_PREFIX: &str = "restore-upgrade-";
const SNAPSHOTS: &str = "snapshots";
const INSTANCE: &str = "instance";
const ROOTFS: &str = "rootfs.ext4";
/// Files that mark an encrypted disk. Its device stack is built over
/// `instance/` itself, so a clone of it can't be booted in isolation.
pub(super) const ENCRYPTED_DISK_FILES: [&str; 2] = [
    super::encrypted_volumes::ROOTFS_COW_FILE,
    crate::rootfs_dmcrypt::POOL_COW_FILE,
];

/// One sandbox's clone for one attempt, parsed from the wire.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct AttemptDisk {
    sandbox_id: SandboxId,
    attempt_id: Uuid,
}

/// How the clone relates to `instance/`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum AttemptDiskState {
    Absent,
    /// The clone is a snapshot of the current `instance/`.
    Pending,
    /// `instance/` is the clone, and its origin sits under the clone's name.
    Committed,
}

impl AttemptDisk {
    pub(super) fn parse(sandbox_id: &str, attempt_id: &str) -> Result<Self, Status> {
        let sandbox_id = trusted_paths::canonical_sandbox_id(sandbox_id).map_err(|error| {
            Status::invalid_argument(format!("sandbox_id: {}", error.message()))
        })?;
        let parsed = Uuid::try_parse(attempt_id)
            .map_err(|error| Status::invalid_argument(format!("attempt_id: {error}")))?;
        if parsed.hyphenated().to_string() != attempt_id {
            return Err(Status::invalid_argument(
                "attempt_id must use canonical UUID spelling",
            ));
        }
        Ok(Self {
            sandbox_id,
            attempt_id: parsed,
        })
    }

    pub(super) fn from_source(
        sandbox_id: &str,
        source: &crate::proto::LaunchDiskSource,
    ) -> Result<Self, Status> {
        Self::parse(sandbox_id, &source.attempt_id)
    }

    pub(super) fn sandbox_id(&self) -> &SandboxId {
        &self.sandbox_id
    }

    pub(super) fn snapshot_name(&self) -> String {
        format!(
            "{INTERNAL_OPERATION_SNAPSHOT_PREFIX}{ATTEMPT_DISK_PREFIX}{}",
            self.attempt_id.hyphenated()
        )
    }

    /// `<cache_root>/<sandbox>/snapshots/<name>`, which stands in for
    /// `instance/` in a preparation or launch.
    pub(super) fn clone_dir_in(&self, cache_root: &std::path::Path) -> String {
        format!(
            "{}/{}/{SNAPSHOTS}/{}",
            cache_root.display(),
            self.sandbox_id,
            self.snapshot_name()
        )
    }

    #[cfg(test)]
    pub(super) fn clone_dir(&self) -> String {
        self.clone_dir_in(std::path::Path::new(super::CACHE_DIR))
    }

    pub(super) fn sandbox_dir(&self) -> String {
        format!("{}/{}", super::CACHE_DIR, self.sandbox_id)
    }
}

/// Whether a `snapshots/` entry is an attempt disk's name: the prefix and a
/// canonical attempt id, the only form [`AttemptDisk::snapshot_name`] makes.
pub(super) fn is_attempt_name(name: &OsStr) -> bool {
    name.to_str().is_some_and(|name| {
        name.strip_prefix(INTERNAL_OPERATION_SNAPSHOT_PREFIX)
            .and_then(|rest| rest.strip_prefix(ATTEMPT_DISK_PREFIX))
            .and_then(|id| {
                Uuid::try_parse(id)
                    .ok()
                    .filter(|uuid| uuid.hyphenated().to_string() == id)
            })
            .is_some()
    })
}

/// Open the clone for booting, or refuse. `sandbox` is the sandbox's cache
/// directory. Returns the pinned clone directory, `instance/rootfs.ext4`'s
/// exact byte length (obtained via no-follow `fstatat`), and any validated
/// ready-handoff size in MiB.
pub(super) fn open_pending_clone(
    sandbox: &File,
    disk: &AttemptDisk,
) -> Result<(File, u64, Option<u32>), Status> {
    let name = disk.snapshot_name();
    let (instance, clone) = match open_pair(sandbox, &name)? {
        Some(pair) => pair,
        None => return Err(Status::not_found(format!("attempt disk {name} is absent"))),
    };
    if state_of(&instance, &clone)? != AttemptDiskState::Pending {
        return Err(Status::failed_precondition(format!(
            "attempt disk {name} isn't a pending clone of this sandbox's instance"
        )));
    }
    if artifact_fs::btrfs::is_readonly(&clone).map_err(artifact_fs::error)? {
        return Err(Status::failed_precondition(format!(
            "attempt disk {name} is read-only"
        )));
    }
    require_plaintext_rootfs(&clone, &name)?;
    let (origin_bytes, instance_ready_mib) =
        super::prepared_rootfs::reject_active_or_invalid_handoff_and_rootfs_in(
            &instance,
            std::path::Path::new("instance"),
        )?;
    let clone_ready_mib = super::prepared_rootfs::reject_active_or_invalid_handoff_in(
        &clone,
        std::path::Path::new(&name),
    )?;
    if let Some(clone_mib) = clone_ready_mib {
        let clone_ready_bytes = u64::from(clone_mib)
            .checked_mul(1024 * 1024)
            .ok_or_else(|| Status::failed_precondition("attempt disk ready size overflows"))?;
        if clone_ready_bytes != origin_bytes {
            return Err(Status::failed_precondition(format!(
                "attempt disk {name} ready handoff size {clone_mib} MiB disagrees with instance size {origin_bytes} bytes"
            )));
        }
    }
    Ok((clone, origin_bytes, clone_ready_mib.or(instance_ready_mib)))
}

fn validate_clone_rootfs_fd(
    rootfs: &File,
    name: &str,
    origin_bytes: u64,
    ready_mib: Option<u32>,
) -> Result<(), Status> {
    if let Some(size_mib) = ready_mib {
        super::prepared_rootfs::validate_ready_rootfs_fd(
            rootfs,
            &std::path::Path::new(name).join(ROOTFS),
            size_mib,
        )?;
    }
    let stat = nix::sys::stat::fstat(rootfs)
        .map_err(|errno| artifact_fs::error(std::io::Error::from(errno)))?;
    let is_regular = (stat.st_mode & libc::S_IFMT) == libc::S_IFREG;
    if !is_regular || stat.st_nlink != 1 {
        return Err(Status::failed_precondition(format!(
            "attempt disk {name} rootfs isn't an unshared regular file"
        )));
    }
    let actual_bytes = u64::try_from(stat.st_size).unwrap_or(0);
    pplx_space_sandbox_model::sandbox_storage::validate_rootfs_bytes(actual_bytes)
        .map_err(|error| Status::failed_precondition(error.to_string()))?;
    if actual_bytes != origin_bytes {
        return Err(Status::failed_precondition(format!(
            "attempt disk {name} rootfs size {actual_bytes} bytes disagrees with instance size {origin_bytes} bytes"
        )));
    }
    Ok(())
}

/// Report the clone's state without changing anything.
/// A commit can land between opening the two names, so both name the same
/// subvolume. That torn read is retried rather than reported as unrelated.
pub(super) fn inspect(sandbox: &File, disk: &AttemptDisk) -> Result<AttemptDiskState, Status> {
    for _ in 0..3 {
        let Some((instance, clone)) = open_pair(sandbox, &disk.snapshot_name())? else {
            return Ok(AttemptDiskState::Absent);
        };
        if !same_subvolume(&instance, &clone)? {
            return state_of(&instance, &clone);
        }
    }
    Err(Status::unavailable(
        "attempt disk is changing under inspection; retry",
    ))
}

pub(super) fn same_subvolume(left: &File, right: &File) -> Result<bool, Status> {
    let uuid = |directory: &File| {
        artifact_fs::btrfs::info(directory)
            .map(|(_, info)| info.uuid)
            .map_err(|error| {
                Status::failed_precondition(format!("attempt disk isn't a subvolume: {error}"))
            })
    };
    Ok(uuid(left)?.is_some() && uuid(left)? == uuid(right)?)
}

/// `instance/` and the subvolume under the clone's name, or `None` when the
/// name is absent. Both must be btrfs subvolume roots.
pub(super) fn open_pair(sandbox: &File, name: &str) -> Result<Option<(File, File)>, Status> {
    Ok(open_parts(sandbox, name)?.map(|(_, instance, clone)| (instance, clone)))
}

/// `open_pair` plus the pinned `snapshots/` directory that holds the clone.
pub(super) fn open_parts(sandbox: &File, name: &str) -> Result<Option<(File, File, File)>, Status> {
    let snapshots = match artifact_fs::directory(sandbox, SNAPSHOTS.as_ref()) {
        Ok(snapshots) => snapshots,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(artifact_fs::error(error)),
    };
    let clone = match artifact_fs::directory(&snapshots, OsStr::new(name)) {
        Ok(clone) => clone,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(artifact_fs::error(error)),
    };
    let instance = artifact_fs::directory(sandbox, INSTANCE.as_ref()).map_err(|error| {
        Status::failed_precondition(format!("attempt disk has no instance: {error}"))
    })?;
    Ok(Some((snapshots, instance, clone)))
}

/// Classify by lineage. Anything else, such as a clone of an older instance
/// or a subvolume planted under the name, is refused rather than guessed at.
pub(super) fn state_of(instance: &File, clone: &File) -> Result<AttemptDiskState, Status> {
    let info = |directory: &File| {
        artifact_fs::btrfs::info(directory)
            .map(|(_, info)| info)
            .map_err(|error| {
                Status::failed_precondition(format!("attempt disk isn't a subvolume: {error}"))
            })
    };
    let (instance, clone) = (info(instance)?, info(clone)?);
    match (instance.uuid, clone.uuid) {
        (Some(instance_uuid), Some(_)) if clone.parent_uuid == Some(instance_uuid) => {
            Ok(AttemptDiskState::Pending)
        }
        (Some(_), Some(clone_uuid)) if instance.parent_uuid == Some(clone_uuid) => {
            Ok(AttemptDiskState::Committed)
        }
        _ => Err(Status::failed_precondition(
            "attempt disk isn't related to this sandbox's instance",
        )),
    }
}

fn require_plaintext_rootfs(clone: &File, name: &str) -> Result<(), Status> {
    use pplx_space_sandbox_model::sandbox_storage::DiskFile;
    for file in ENCRYPTED_DISK_FILES {
        if artifact_fs::disk_file_at(clone, file)? != DiskFile::Absent {
            return Err(Status::failed_precondition(format!(
                "attempt disk {name} holds an encrypted disk, which can't boot from a clone"
            )));
        }
    }
    if artifact_fs::disk_file_at(clone, ROOTFS)? != DiskFile::Present {
        return Err(Status::failed_precondition(format!(
            "attempt disk {name} has no rootfs"
        )));
    }
    Ok(())
}

/// The launch's attempt disk. It's a cold boot of a plaintext disk, so it's
/// refused alongside an encrypted rootfs device or a memory restore.
pub(super) fn launch_disk(
    req: &crate::proto::LaunchSandboxRequest,
) -> Result<Option<AttemptDisk>, Status> {
    let Some(source) = req.launch_disk_source.as_ref() else {
        return Ok(None);
    };
    if req
        .rootfs_block_device_path
        .as_deref()
        .is_some_and(|path| !path.is_empty())
    {
        return Err(Status::failed_precondition(
            "an encrypted rootfs can't boot from an attempt disk",
        ));
    }
    if req.snapshot_restore {
        return Err(Status::failed_precondition(
            "a memory restore can't boot from an attempt disk",
        ));
    }
    AttemptDisk::from_source(&req.sandbox_id, source).map(Some)
}

/// Validate the clone and open its rootfs through the pinned clone directory,
/// so the file bound into the jail is the one validated here.
pub(super) fn open_clone_rootfs(disk: &AttemptDisk) -> Result<File, Status> {
    let sandbox = trusted_paths::open_directory(disk.sandbox_dir().as_ref())?;
    open_clone_rootfs_in(&sandbox, disk)
}

pub(super) fn open_clone_rootfs_in(sandbox: &File, disk: &AttemptDisk) -> Result<File, Status> {
    let (clone, origin_bytes, ready_mib) = open_pending_clone(sandbox, disk)?;
    // The shared VM config was prepared for the one writable trial.
    refuse_other_trial_clones(sandbox, disk)?;
    let rootfs = trusted_paths::open_regular_file(&clone, ROOTFS.as_ref())?;
    validate_clone_rootfs_fd(&rootfs, &disk.snapshot_name(), origin_bytes, ready_mib)?;
    Ok(rootfs)
}

/// Launch's rootfs bind. The source opens before the jail is touched, so a
/// refused source leaves no bind target, mount or open descriptor behind.
pub(super) fn bind_rootfs(
    source: impl FnOnce() -> Result<File, Status>,
    jail_dir: &std::path::Path,
) -> Result<(), Status> {
    let source = source()?;
    let jail = trusted_paths::open_directory(jail_dir)?;
    let target = trusted_paths::open_bind_target(&jail, std::ffi::OsStr::new("rootfs.ext4"))?;
    trusted_paths::bind_pinned_files(&source, &target)
}

/// Resolve and validate a request's launch source off the async runtime.
/// Returns the attempt disk whose clone replaces `instance/`.
pub(super) async fn resolve_clone_dir_in(
    cache_root: &std::path::Path,
    sandbox_id: &str,
    source: Option<&crate::proto::LaunchDiskSource>,
) -> Result<Option<AttemptDisk>, Status> {
    let Some(source) = source else {
        return Ok(None);
    };
    let disk = AttemptDisk::from_source(sandbox_id, source)?;
    let sandbox_dir = cache_root.join(disk.sandbox_id().to_string());
    tokio::task::spawn_blocking(move || {
        let sandbox = trusted_paths::open_directory(&sandbox_dir)?;
        let (clone, origin_bytes, ready_mib) = open_pending_clone(&sandbox, &disk)?;
        refuse_other_trial_clones(&sandbox, &disk)?;
        let rootfs = trusted_paths::open_regular_file(&clone, ROOTFS.as_ref())?;
        validate_clone_rootfs_fd(&rootfs, &disk.snapshot_name(), origin_bytes, ready_mib)?;
        Ok(Some(disk))
    })
    .await
    .map_err(|error| Status::internal(format!("attempt disk check failed: {error}")))?
}

/// Preparation's changes to an attempt clone. The clone is validated again
/// and then reowned only through its pinned descriptors, so a name replaced
/// after validation can't redirect them. It's never resized: it keeps its
/// origin's size. One trial disk per sandbox keeps the shared VM config bound
/// to the disk it was prepared for.
pub(super) fn prepare_pinned_clone_in_dir(
    sandbox_dir: &std::path::Path,
    disk: &AttemptDisk,
    uid: u32,
) -> Result<(), Status> {
    let sandbox = trusted_paths::open_directory(sandbox_dir)?;
    prepare_pinned_clone_in(&sandbox, disk, uid)
}

pub(super) fn prepare_pinned_clone_in(
    sandbox: &File,
    disk: &AttemptDisk,
    uid: u32,
) -> Result<(), Status> {
    let (clone, origin_bytes, ready_mib) = open_pending_clone(sandbox, disk)?;
    refuse_other_trial_clones(sandbox, disk)?;
    let parent = clone.try_clone().map_err(artifact_fs::error)?;
    let rootfs = crate::device_backing::Backing::open_pinned(parent, OsStr::new(ROOTFS))
        .map_err(artifact_fs::error)?;
    validate_clone_rootfs_fd(&rootfs.file, &disk.snapshot_name(), origin_bytes, ready_mib)?;
    trusted_paths::reown(&rootfs.file, uid)?;
    trusted_paths::reown(&clone, uid)?;
    trusted_paths::set_permissions(&clone, Some(super::gids::SPACE_CACHE_RW), 0o2710)
}

/// Refuse while another attempt's writable clone exists for this sandbox.
/// A sealed displaced copy doesn't count: it's never booted.
pub(super) fn refuse_other_trial_clones(sandbox: &File, disk: &AttemptDisk) -> Result<(), Status> {
    let snapshots =
        artifact_fs::directory(sandbox, SNAPSHOTS.as_ref()).map_err(artifact_fs::error)?;
    refuse_trial_clones_except(&snapshots, Some(&disk.snapshot_name()))
}

/// An ordinary preparation rewrites the sandbox's shared VM config, so it's
/// refused while a trial clone is pending: the trial's launch would read it.
pub(super) async fn refuse_pending_trial(sandbox_id: &str) -> Result<(), Status> {
    refuse_pending_trial_in(format!("{}/{sandbox_id}/{SNAPSHOTS}", super::CACHE_DIR)).await
}

pub(super) async fn refuse_pending_trial_in(snapshots: String) -> Result<(), Status> {
    tokio::task::spawn_blocking(move || refuse_pending_trial_at(snapshots.as_ref()))
        .await
        .map_err(|error| Status::internal(format!("attempt disk check failed: {error}")))?
}

/// Only a confirmed absence of `snapshots/` passes: a lookup that fails for
/// another reason, such as EIO, refuses instead of reading as "no trial".
pub(super) fn refuse_pending_trial_at(snapshots: &std::path::Path) -> Result<(), Status> {
    if !snapshots.try_exists().map_err(artifact_fs::error)? {
        return Ok(());
    }
    match trusted_paths::open_directory(snapshots) {
        Ok(snapshots) => refuse_trial_clones_except(&snapshots, None),
        Err(error) if error.code() == tonic::Code::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

pub(super) fn refuse_trial_clones_except(
    snapshots: &File,
    own: Option<&str>,
) -> Result<(), Status> {
    for name in artifact_fs::entries(snapshots)? {
        if !is_attempt_name(&name) || own.is_some_and(|own| name == OsStr::new(own)) {
            continue;
        }
        let other = match artifact_fs::directory(snapshots, &name) {
            Ok(other) => other,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(artifact_fs::error(error)),
        };
        if !artifact_fs::btrfs::is_readonly(&other).map_err(artifact_fs::error)? {
            return Err(Status::failed_precondition(format!(
                "attempt disk {} is still pending; commit or discard it first",
                name.to_string_lossy()
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
