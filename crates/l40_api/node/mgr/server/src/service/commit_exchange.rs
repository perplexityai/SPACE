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
/// requested attempt's disk, pending or committed.
pub(super) async fn require_resident_boots(disk: AttemptDisk) -> Result<(), Status> {
    tokio::task::spawn_blocking(move || {
        let booted = jail_rootfs(&disk.sandbox_id().to_string())?;
        resident_boots_from(&sandbox_dir(&disk)?, &disk, booted)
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

enum BootedFiles {
    /// A single bound rootfs file (plaintext bind mount or unresolved block node).
    File(FileIdentity),
    /// A resolved encrypted composite: both its origin and COW backing files.
    Composite(super::encrypted_attempt::Backings),
}

impl BootedFiles {
    fn matches_snapshot(&self, snapshot: &File) -> Result<bool, Status> {
        match self {
            Self::File(identity) => Ok(file_identity(snapshot, ROOTFS)? == Some(*identity)),
            Self::Composite(backings) => backings.matches_snapshot(snapshot),
        }
    }
}

enum JailRootfs {
    Absent,
    Resolved(BootedFiles),
    /// Block-device backing lookup failed; carries the bound node's own
    /// `(st_dev, st_ino)`, whether it's a block device, and the original error
    /// for fail-closed callers.
    UnresolvedBacking {
        own: FileIdentity,
        is_block: bool,
        error: Status,
    },
}

/// How [`remove_checked`] may delete a [`CheckedSnapshot`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CheckedRemoval {
    /// Normal resolved backing: remove the checked snapshot or a path inside it.
    Any,
    /// Degraded fallback on btrfs: destroy only the single checked read-only
    /// subvolume by ID, never descending into nested subvolumes.
    SingleReadOnlySubvolume,
    /// Degraded fallback off btrfs: unlink direct non-directory entries and
    /// `rmdir` the flat directory without recursing into subdirectories.
    FlatDirectory,
}

/// A snapshot directory checked not to hold the running VM's rootfs.
/// `identity` is `None` when it was absent then, so nothing is deleted.
#[derive(Debug)]
pub(super) struct CheckedSnapshot {
    dir: std::path::PathBuf,
    identity: Option<(u64, u64)>,
    removal: CheckedRemoval,
}

fn read_jail_rootfs(
    root: &Path,
    resolve: impl FnOnce(
        &nix::sys::stat::FileStat,
    ) -> Result<Option<super::encrypted_attempt::Backings>, Status>,
) -> Result<JailRootfs, Status> {
    if !root.try_exists().map_err(artifact_fs::error)? {
        return Ok(JailRootfs::Absent);
    }
    let jail = match trusted_paths::open_directory(root) {
        Ok(jail) => jail,
        Err(error) if error.code() == tonic::Code::NotFound => return Ok(JailRootfs::Absent),
        Err(error) => return Err(error),
    };
    let stat =
        match nix::sys::stat::fstatat(&jail, ROOTFS, nix::fcntl::AtFlags::AT_SYMLINK_NOFOLLOW) {
            Ok(stat) => stat,
            Err(nix::errno::Errno::ENOENT) => return Ok(JailRootfs::Absent),
            Err(errno) => return Err(artifact_fs::error(std::io::Error::from(errno))),
        };
    let own = (stat.st_dev, stat.st_ino);
    match resolve(&stat) {
        Ok(Some(backings)) => Ok(JailRootfs::Resolved(BootedFiles::Composite(backings))),
        Ok(None) => Ok(JailRootfs::Resolved(BootedFiles::File(own))),
        Err(error) => Ok(JailRootfs::UnresolvedBacking {
            own,
            is_block: stat.st_mode & libc::S_IFMT == libc::S_IFBLK,
            error,
        }),
    }
}

/// Whether `name` carries an attempt-disk prefix, even if malformed or
/// differently cased, so degraded fallbacks keep attempt-shaped names
/// fail-closed.
fn has_attempt_prefix(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    let operation_prefix = format!(
        "{}restore-upgrade",
        pplx_space_host_layout::paths::INTERNAL_OPERATION_SNAPSHOT_PREFIX
    );
    launch_source::is_attempt_name(OsStr::new(name))
        || lower.starts_with(&operation_prefix)
        || lower.starts_with("restore-upgrade")
}

/// Whether `snapshot_dir` is unambiguously a non-attempt snapshot directly
/// under `snapshots/`. Attempt names, attempt-prefixed or staging names,
/// `instance/`, invalid snapshot names, unnormalized paths, and paths outside
/// `snapshots/` all stay fail-closed.
fn is_provably_non_attempt_snapshot(snapshot_dir: &Path) -> bool {
    use std::os::unix::ffi::OsStrExt;
    let raw = snapshot_dir.as_os_str().as_bytes();
    if !snapshot_dir.is_absolute()
        || raw.ends_with(b"/")
        || raw.windows(2).any(|pair| pair == b"//")
        || raw
            .split(|&byte| byte == b'/')
            .any(|part| matches!(part, b"." | b".."))
    {
        return false;
    }
    let Some(snapshots_dir) = snapshot_dir.parent() else {
        return false;
    };
    if snapshots_dir.file_name() != Some(OsStr::new(SNAPSHOTS)) || snapshots_dir.parent().is_none()
    {
        return false;
    }
    let Some(name) = snapshot_dir.file_name().and_then(OsStr::to_str) else {
        return false;
    };
    !name.starts_with('.')
        && !name.to_ascii_lowercase().contains(".gc-pending-")
        && pplx_space_snapshot_model::SnapshotName::parse(name).is_ok()
        && !name.eq_ignore_ascii_case("instance")
        && !name.eq_ignore_ascii_case(SNAPSHOTS)
        && !has_attempt_prefix(name)
}

/// True only when every `/dev/loop<N>` node was queried directly via
/// `LOOP_GET_STATUS64` (without sysfs) and none backs a file matching
/// `matches`. Any scan or ioctl error stays fail-closed (`false`).
#[cfg(target_os = "linux")]
fn no_loop_backs(matches: impl Fn(FileIdentity) -> bool) -> bool {
    let Ok(entries) = std::fs::read_dir("/dev") else {
        return false;
    };
    for entry in entries {
        let Ok(entry) = entry else {
            return false;
        };
        let name = entry.file_name();
        let is_loop = name.to_str().is_some_and(|name| {
            name.strip_prefix("loop")
                .is_some_and(|rest| !rest.is_empty() && rest.bytes().all(|b| b.is_ascii_digit()))
        });
        if !is_loop {
            continue;
        }
        match crate::device_backing::loop_backing(&entry.path()) {
            Ok(Some(backing)) if matches(backing) => return false,
            Ok(Some(_) | None) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => return false,
        }
    }
    true
}

#[cfg(not(target_os = "linux"))]
fn no_loop_backs(_matches: impl Fn(FileIdentity) -> bool) -> bool {
    false
}

fn is_encrypted_disk_file(name: &OsStr) -> bool {
    launch_source::ENCRYPTED_DISK_FILES
        .iter()
        .any(|disk_file| name == OsStr::new(disk_file))
}

/// Positive proof that a pinned directory may use the degraded fallback when
/// jail backing lookup failed. On btrfs, require a read-only subvolume that
/// holds neither the jail's bound file nor any live `/dev/loop*` backing
/// (since btrfs allows flipping a subvolume read-only while a loop device is
/// still attached). Off btrfs, require a flat directory with no subdirectories,
/// no COW disk files, no file matching the bound node, and (for block-device
/// jail rootfs) no live loop backing any file in it.
fn degraded_removal(
    snapshot: &File,
    booted_own: FileIdentity,
    is_block: bool,
) -> Result<Option<CheckedRemoval>, Status> {
    let booted_msg = || {
        Status::failed_precondition(
            "the running VM boots from this snapshot; commit or stop it first",
        )
    };
    if artifact_fs::btrfs::is_on_btrfs(snapshot).map_err(artifact_fs::error)? {
        let readonly_subvol = artifact_fs::btrfs::is_subvolume(snapshot)
            .map_err(artifact_fs::error)?
            && artifact_fs::btrfs::is_readonly(snapshot).map_err(artifact_fs::error)?;
        if !readonly_subvol {
            return Ok(None);
        }
        let subvol_dev = nix::sys::stat::fstat(snapshot)
            .map_err(|errno| artifact_fs::error(std::io::Error::from(errno)))?
            .st_dev;
        if booted_own.0 == subvol_dev {
            return Err(booted_msg());
        }
        return Ok(no_loop_backs(|(dev, _)| dev == subvol_dev)
            .then_some(CheckedRemoval::SingleReadOnlySubvolume));
    }
    let entries = artifact_fs::entries(snapshot)?;
    let mut entry_ids = Vec::with_capacity(entries.len());
    for entry in entries {
        if is_encrypted_disk_file(&entry) {
            return Ok(None);
        }
        match nix::sys::stat::fstatat(
            snapshot,
            entry.as_os_str(),
            nix::fcntl::AtFlags::AT_SYMLINK_NOFOLLOW,
        ) {
            Ok(stat) if stat.st_mode & libc::S_IFMT == libc::S_IFDIR => return Ok(None),
            Ok(stat) if (stat.st_dev, stat.st_ino) == booted_own => return Err(booted_msg()),
            Ok(stat) => entry_ids.push((stat.st_dev, stat.st_ino)),
            Err(nix::errno::Errno::ENOENT) => {}
            Err(errno) => return Err(artifact_fs::error(std::io::Error::from(errno))),
        }
    }
    if is_block && !entry_ids.is_empty() && !no_loop_backs(|backing| entry_ids.contains(&backing)) {
        return Ok(None);
    }
    Ok(Some(CheckedRemoval::FlatDirectory))
}

/// Refuse to delete a snapshot whose rootfs the sandbox's VM is running on.
/// btrfs deletes a subvolume even while a file in it is bind-mounted, which
/// would orphan the running disk. The checked directory is returned so the
/// delete can go through it, see [`remove_checked`].
pub(super) fn refuse_if_booted(
    sandbox_id: &str,
    snapshot_dir: &Path,
) -> Result<Option<CheckedSnapshot>, Status> {
    refuse_if_booted_at(
        &pplx_space_host_layout::paths::jail_root(sandbox_id),
        snapshot_dir,
        super::encrypted_attempt::booted_composite,
    )
}

fn refuse_if_booted_at(
    jail: &Path,
    snapshot_dir: &Path,
    resolve: impl FnOnce(
        &nix::sys::stat::FileStat,
    ) -> Result<Option<super::encrypted_attempt::Backings>, Status>,
) -> Result<Option<CheckedSnapshot>, Status> {
    refuse_if_booted_for(read_jail_rootfs(jail, resolve)?, snapshot_dir)
}

fn refuse_if_booted_for(
    booted: JailRootfs,
    snapshot_dir: &Path,
) -> Result<Option<CheckedSnapshot>, Status> {
    let (booted, fallback) = match booted {
        JailRootfs::Absent => return Ok(None),
        JailRootfs::Resolved(booted) => (booted, None),
        JailRootfs::UnresolvedBacking {
            own,
            is_block,
            error,
        } => {
            if !is_provably_non_attempt_snapshot(snapshot_dir) {
                return Err(error);
            }
            (BootedFiles::File(own), Some((own, is_block, error)))
        }
    };
    let snapshot = match trusted_paths::open_directory(snapshot_dir) {
        Ok(snapshot) => snapshot,
        Err(error) if error.code() == tonic::Code::NotFound => {
            return Ok(Some(CheckedSnapshot {
                dir: snapshot_dir.to_path_buf(),
                identity: None,
                removal: CheckedRemoval::Any,
            }));
        }
        Err(error) => return Err(error),
    };
    let removal = if let Some((own, is_block, error)) = fallback {
        let Some(removal) = degraded_removal(&snapshot, own, is_block)? else {
            return Err(error);
        };
        tracing::warn!(
            %error,
            "jail rootfs backing lookup failed; falling back to bound node identity for non-attempt snapshot delete"
        );
        removal
    } else {
        CheckedRemoval::Any
    };
    if booted.matches_snapshot(&snapshot)? {
        return Err(Status::failed_precondition(
            "the running VM boots from this snapshot; commit or stop it first",
        ));
    }
    let checked = snapshot.metadata().map_err(artifact_fs::error)?;
    Ok(Some(CheckedSnapshot {
        dir: snapshot_dir.to_path_buf(),
        identity: Some((checked.dev(), checked.ino())),
        removal,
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
    delete_unless_booted_with(
        jail,
        snapshot,
        super::encrypted_attempt::booted_composite,
        delete,
    )
}

fn delete_unless_booted_with(
    jail: &Path,
    snapshot: &Path,
    resolve: impl FnOnce(
        &nix::sys::stat::FileStat,
    ) -> Result<Option<super::encrypted_attempt::Backings>, Status>,
    delete: impl FnOnce(&Path) -> Result<bool, Status>,
) -> Result<bool, Status> {
    let checked = refuse_if_booted_at(jail, snapshot, resolve)?;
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
        Some(snapshot) => refuse_if_booted(sandbox_id, &snapshot),
        None => Ok(None),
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
    if checked.removal == CheckedRemoval::SingleReadOnlySubvolume {
        if !names.is_empty() {
            return Err(Status::failed_precondition(
                "cannot remove a nested path inside a snapshot without jail backing lookup",
            ));
        }
        let Some(snapshot) = open_child(&parent, name)? else {
            return Ok(false);
        };
        if !same_identity(&snapshot, identity)?
            || !artifact_fs::btrfs::is_subvolume(&snapshot).map_err(artifact_fs::error)?
            || !artifact_fs::btrfs::is_readonly(&snapshot).map_err(artifact_fs::error)?
        {
            return Err(changed());
        }
        return match crate::clone_cleanup::destroy_pinned_subvolume(&snapshot) {
            Ok(deleted) => Ok(deleted),
            Err(crate::clone_cleanup::CloneDisposalError::Io(error))
                if error.raw_os_error() == Some(libc::ENOTEMPTY) =>
            {
                Err(Status::failed_precondition(
                    "snapshot contains a nested subvolume and can't be deleted without jail backing lookup",
                ))
            }
            Err(error) => Err(artifact_fs::error(error)),
        };
    }
    if checked.removal == CheckedRemoval::FlatDirectory {
        let Some(snapshot) = open_child(&parent, name)? else {
            return Ok(false);
        };
        if !same_identity(&snapshot, identity)? {
            return Err(changed());
        }
        return match names.as_slice() {
            [] => remove_flat_directory(&parent, name, &snapshot, changed),
            [leaf] => {
                if is_encrypted_disk_file(leaf) {
                    return Err(Status::failed_precondition(
                        "cannot remove an encrypted disk file without jail backing lookup",
                    ));
                }
                unlink_flat_entry(&snapshot, leaf)
            }
            [_, _, ..] => Err(Status::failed_precondition(
                "cannot remove a nested path inside a snapshot without jail backing lookup",
            )),
        };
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

fn unlink_flat_entry(directory: &File, entry: &OsStr) -> Result<bool, Status> {
    match nix::sys::stat::fstatat(directory, entry, nix::fcntl::AtFlags::AT_SYMLINK_NOFOLLOW) {
        Ok(stat) if stat.st_mode & libc::S_IFMT == libc::S_IFDIR => {
            return Err(Status::failed_precondition(
                "snapshot contains a nested directory and can't be deleted without jail backing lookup",
            ));
        }
        Ok(_) => {}
        Err(nix::errno::Errno::ENOENT) => return Ok(false),
        Err(errno) => return Err(artifact_fs::error(std::io::Error::from(errno))),
    }
    match nix::unistd::unlinkat(directory, entry, nix::unistd::UnlinkatFlags::NoRemoveDir) {
        Ok(()) => Ok(true),
        Err(nix::errno::Errno::ENOENT) => Ok(false),
        Err(nix::errno::Errno::EISDIR) => Err(Status::failed_precondition(
            "snapshot contains a nested directory and can't be deleted without jail backing lookup",
        )),
        Err(errno) => Err(artifact_fs::error(std::io::Error::from(errno))),
    }
}

fn remove_flat_directory(
    parent: &File,
    name: &OsStr,
    snapshot: &File,
    changed: impl Fn() -> Status,
) -> Result<bool, Status> {
    let entries = artifact_fs::entries(snapshot)?;
    if entries.iter().any(|entry| is_encrypted_disk_file(entry)) {
        return Err(changed());
    }
    for entry in &entries {
        if matches!(
            nix::sys::stat::fstatat(
                snapshot,
                entry.as_os_str(),
                nix::fcntl::AtFlags::AT_SYMLINK_NOFOLLOW,
            ),
            Ok(stat) if stat.st_mode & libc::S_IFMT == libc::S_IFDIR
        ) {
            return Err(Status::failed_precondition(
                "snapshot contains a nested directory and can't be deleted without jail backing lookup",
            ));
        }
    }
    for entry in &entries {
        unlink_flat_entry(snapshot, entry)?;
    }
    match nix::unistd::unlinkat(parent, name, nix::unistd::UnlinkatFlags::RemoveDir) {
        Ok(()) => Ok(true),
        Err(nix::errno::Errno::ENOENT) => Ok(false),
        Err(nix::errno::Errno::ENOTEMPTY | nix::errno::Errno::EEXIST) => {
            Err(Status::failed_precondition(
                "snapshot isn't empty and can't be deleted without jail backing lookup",
            ))
        }
        Err(errno) => Err(artifact_fs::error(std::io::Error::from(errno))),
    }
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
