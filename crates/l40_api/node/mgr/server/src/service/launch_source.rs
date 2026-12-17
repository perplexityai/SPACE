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
/// Files that mark an encrypted disk, which boots only through its composite.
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

    /// `CACHE_DIR/<sandbox>/snapshots/<name>`, which stands in for
    /// `instance/` in a preparation or launch.
    pub(super) fn clone_dir(&self) -> String {
        format!(
            "{}/{}/{SNAPSHOTS}/{}",
            super::CACHE_DIR,
            self.sandbox_id,
            self.snapshot_name()
        )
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

/// The disk a pending clone must hold for its use.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum CloneDisk {
    /// Booted as a file: no encrypted disk files.
    Plaintext,
    /// Booted through an encrypted composite: a LUKS COW and no pool COW.
    /// `staged` allows an absent COW that a restore is about to stage. A
    /// trial never formats a fresh COW, so one of the two must hold.
    Encrypted { staged: bool },
    /// Prepared, which changes neither disk file: either shape.
    Any,
}

/// Open the clone for booting as a plaintext file, or refuse. `sandbox` is
/// the sandbox's cache directory. The returned directory is the pinned clone.
pub(super) fn open_pending_clone(sandbox: &File, disk: &AttemptDisk) -> Result<File, Status> {
    open_pending_clone_as(sandbox, disk, CloneDisk::Plaintext)
}

/// [`open_pending_clone`] for a clone that must hold `kind`.
pub(super) fn open_pending_clone_as(
    sandbox: &File,
    disk: &AttemptDisk,
    kind: CloneDisk,
) -> Result<File, Status> {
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
    require_disk(&clone, &name, kind)?;
    Ok(clone)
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
    lineage(instance, clone)?.ok_or_else(|| {
        Status::failed_precondition("attempt disk isn't related to this sandbox's instance")
    })
}

/// `None` only for two subvolumes with UUIDs outside one lineage; else an error.
fn lineage(instance: &File, clone: &File) -> Result<Option<AttemptDiskState>, Status> {
    let info = |directory: &File| {
        artifact_fs::btrfs::info(directory)
            .map(|(_, info)| info)
            .map_err(|error| {
                Status::failed_precondition(format!("attempt disk isn't a subvolume: {error}"))
            })
    };
    let (instance, clone) = (info(instance)?, info(clone)?);
    Ok(match (instance.uuid, clone.uuid) {
        (Some(instance_uuid), Some(_)) if clone.parent_uuid == Some(instance_uuid) => {
            Some(AttemptDiskState::Pending)
        }
        (Some(_), Some(clone_uuid)) if instance.parent_uuid == Some(clone_uuid) => {
            Some(AttemptDiskState::Committed)
        }
        (Some(_), Some(_)) => None,
        _ => return Err(Status::failed_precondition("attempt disk lacks a UUID")),
    })
}

fn require_disk(clone: &File, name: &str, kind: CloneDisk) -> Result<(), Status> {
    use pplx_space_sandbox_model::sandbox_storage::DiskFile::{Absent, Present};
    let [luks, pool] = ENCRYPTED_DISK_FILES.map(|file| artifact_fs::disk_file_at(clone, file));
    let (luks, pool) = (luks?, pool?);
    let refusal = match kind {
        CloneDisk::Plaintext if luks != Absent || pool != Absent => {
            Some("holds an encrypted disk, which boots only through its encrypted composite")
        }
        CloneDisk::Encrypted { staged }
            if pool != Absent || !(luks == Present || staged && luks == Absent) =>
        {
            Some("has no encrypted COW to open, and a trial never formats one")
        }
        _ => None,
    };
    if let Some(refusal) = refusal {
        return Err(Status::failed_precondition(format!(
            "attempt disk {name} {refusal}"
        )));
    }
    if artifact_fs::disk_file_at(clone, ROOTFS)? != Present {
        return Err(Status::failed_precondition(format!(
            "attempt disk {name} has no rootfs"
        )));
    }
    Ok(())
}

/// The launch's attempt disk. It's a cold boot, so it's refused alongside a
/// memory restore. An encrypted rootfs device is checked against the clone
/// when it's bound ([`super::encrypted_attempt::open_clone_device`]).
pub(super) fn launch_disk(
    req: &crate::proto::LaunchSandboxRequest,
) -> Result<Option<AttemptDisk>, Status> {
    let Some(source) = req.launch_disk_source.as_ref() else {
        return Ok(None);
    };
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
    let clone = open_pending_clone(sandbox, disk)?;
    // The shared VM config was prepared for the one writable trial.
    refuse_other_trial_clones(sandbox, disk)?;
    trusted_paths::open_regular_file(&clone, ROOTFS.as_ref())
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
pub(super) async fn resolve_clone_dir(
    sandbox_id: &str,
    source: Option<&crate::proto::LaunchDiskSource>,
) -> Result<Option<AttemptDisk>, Status> {
    let Some(source) = source else {
        return Ok(None);
    };
    let disk = AttemptDisk::from_source(sandbox_id, source)?;
    tokio::task::spawn_blocking(move || {
        let sandbox = trusted_paths::open_directory(disk.sandbox_dir().as_ref())?;
        open_pending_clone_as(&sandbox, &disk, CloneDisk::Any)?;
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
pub(super) fn prepare_pinned_clone(disk: &AttemptDisk, uid: u32) -> Result<(), Status> {
    let sandbox = trusted_paths::open_directory(disk.sandbox_dir().as_ref())?;
    prepare_pinned_clone_in(&sandbox, disk, uid)
}

pub(super) fn prepare_pinned_clone_in(
    sandbox: &File,
    disk: &AttemptDisk,
    uid: u32,
) -> Result<(), Status> {
    let clone = open_pending_clone_as(sandbox, disk, CloneDisk::Any)?;
    refuse_other_trial_clones(sandbox, disk)?;
    let parent = clone.try_clone().map_err(artifact_fs::error)?;
    let rootfs = crate::device_backing::Backing::open_pinned(parent, OsStr::new(ROOTFS), true)
        .map_err(artifact_fs::error)?;
    super::launch_prepare::validate_rootfs_file(&rootfs.file)?;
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
    let snapshots = format!("{}/{sandbox_id}/{SNAPSHOTS}", super::CACHE_DIR);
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

/// For work that writes `instance/` itself: only a writable clone in its
/// lineage holds it back, not anything else under an attempt name.
pub(super) async fn refuse_instance_trial(sandbox_id: &str) -> Result<(), Status> {
    let root = format!("{}/{sandbox_id}", super::CACHE_DIR);
    tokio::task::spawn_blocking(move || match trusted_paths::open_directory(root.as_ref()) {
        Ok(sandbox) => refuse_instance_trial_in(&sandbox),
        Err(error) if error.code() == tonic::Code::NotFound => Ok(()),
        Err(error) => Err(error),
    })
    .await
    .map_err(|error| Status::internal(format!("attempt disk check failed: {error}")))?
}

pub(super) fn refuse_instance_trial_in(sandbox: &File) -> Result<(), Status> {
    refuse_trial_of(sandbox, |instance, clone| {
        let subvolume =
            |dir: &File| artifact_fs::btrfs::is_subvolume(dir).map_err(artifact_fs::error);
        if subvolume(instance)? && subvolume(clone)? {
            return lineage(instance, clone);
        }
        Ok(None)
    })
}

/// `trial` classifies one clone against `instance/`; any error it returns
/// holds the work back.
fn refuse_trial_of(
    sandbox: &File,
    trial: impl Fn(&File, &File) -> Result<Option<AttemptDiskState>, Status>,
) -> Result<(), Status> {
    let directory = |parent: &File, name: &OsStr| match artifact_fs::directory(parent, name) {
        Ok(directory) => Ok(Some(directory)),
        Err(error)
            if error.kind() == std::io::ErrorKind::NotFound
                || matches!(error.raw_os_error(), Some(libc::ENOTDIR | libc::ELOOP)) =>
        {
            Ok(None)
        }
        Err(error) => Err(artifact_fs::error(error)),
    };
    let (Some(snapshots), Some(instance)) = (
        directory(sandbox, SNAPSHOTS.as_ref())?,
        directory(sandbox, INSTANCE.as_ref())?,
    ) else {
        return Ok(());
    };
    let names = artifact_fs::entries(&snapshots)?.into_iter();
    for name in names.filter(|name| is_attempt_name(name)) {
        let Some(clone) = directory(&snapshots, &name)? else {
            continue;
        };
        if trial(&instance, &clone)?.is_some()
            && !artifact_fs::btrfs::is_readonly(&clone).map_err(artifact_fs::error)?
        {
            return Err(Status::failed_precondition(format!(
                "attempt disk {} is still pending; commit or discard it first",
                name.to_string_lossy()
            )));
        }
    }
    Ok(())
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
