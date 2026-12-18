//! Publish an attempt's disk clone as `instance/` while its VM runs. The
//! exchange swaps directory entries only: the VM's open rootfs, bound from the
//! clone at launch, keeps its inode, so it follows the clone into `instance/`.
//! The displaced `instance/` lands under the clone's name and is made
//! read-only, so nothing writes the protected disk in place.
use std::ffi::{OsStr, OsString};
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
const COW: &str = super::encrypted_volumes::ROOTFS_COW_FILE;
const SNAPSHOTS: &str = "snapshots";
#[cfg(any(target_os = "linux", test))]
const LOOP_BLOCK_MAJOR: u64 = 7;
const MAX_SNAPSHOT_WALK_DEPTH: usize = 16;
const MAX_SNAPSHOT_WALK_ENTRIES: usize = 4096;

/// A file's `(st_dev, st_ino)`. A bind mount reports its source's identity.
pub(super) type FileIdentity = (libc::dev_t, libc::ino_t);

pub(super) fn file_identity(directory: &File, name: &str) -> Result<Option<FileIdentity>, Status> {
    match nix::sys::stat::fstatat(directory, name, nix::fcntl::AtFlags::AT_SYMLINK_NOFOLLOW) {
        Ok(stat) => Ok(Some((stat.st_dev, stat.st_ino))),
        Err(nix::errno::Errno::ENOENT) => Ok(None),
        Err(errno) => Err(artifact_fs::error(std::io::Error::from(errno))),
    }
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

/// The full booted-disk identity bound into the sandbox's VM jail, failing
/// closed if a block device's backing lookup fails.
fn booted_files(sandbox_id: &str) -> Result<Option<BootedFiles>, Status> {
    booted_files_at(&pplx_space_host_layout::paths::jail_root(sandbox_id))
}

fn booted_files_at(root: &Path) -> Result<Option<BootedFiles>, Status> {
    match read_jail_rootfs(root, super::encrypted_attempt::booted_composite)? {
        JailRootfs::Absent => Ok(None),
        JailRootfs::Resolved(booted) => Ok(Some(booted)),
        JailRootfs::UnresolvedBacking { error, .. } => Err(error),
    }
}

/// Exchange a pending clone into `instance/`, or confirm an earlier exchange.
/// `booted` is the identity of the running VM's rootfs. Returns whether the
/// exchange had already happened.
#[cfg(test)]
pub(super) fn commit_in(
    sandbox: &File,
    disk: &AttemptDisk,
    booted: Option<FileIdentity>,
) -> Result<bool, Status> {
    commit_in_booted(sandbox, disk, booted.map(BootedFiles::File))
}

fn commit_in_booted(
    sandbox: &File,
    disk: &AttemptDisk,
    booted: Option<BootedFiles>,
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
            if let Some(booted) = booted
                && !booted.matches_exact_disk(&instance)?
            {
                return Err(Status::failed_precondition(format!(
                    "the running VM doesn't boot from committed attempt disk {name}"
                )));
            }
            (true, clone)
        }
        AttemptDiskState::Pending => {
            let matches = match booted {
                Some(booted) => booted.matches_exact_disk(&clone)?,
                None => false,
            };
            if !matches {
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
        let booted = booted_files(&disk.sandbox_id().to_string())?;
        resident_boots_from_booted(&sandbox_dir(&disk)?, &disk, booted)
    })
    .await
    .map_err(|error| Status::internal(format!("attempt disk check failed: {error}")))?
}

#[cfg(test)]
fn resident_boots_from(
    sandbox: &File,
    disk: &AttemptDisk,
    booted: Option<FileIdentity>,
) -> Result<(), Status> {
    resident_boots_from_booted(sandbox, disk, booted.map(BootedFiles::File))
}

/// Plaintext launch-retry adoption: only a resident VM booting directly from
/// the attempt's plaintext `rootfs.ext4` (never an encrypted composite) may be
/// adopted by a plaintext launch on this binary.
fn resident_boots_from_booted(
    sandbox: &File,
    disk: &AttemptDisk,
    booted: Option<BootedFiles>,
) -> Result<(), Status> {
    let name = disk.snapshot_name();
    let expected = match launch_source::open_pair(sandbox, &name)? {
        Some((instance, clone)) => match launch_source::state_of(&instance, &clone)? {
            AttemptDiskState::Pending => Some(clone),
            AttemptDiskState::Committed => Some(instance),
            AttemptDiskState::Absent => None,
        },
        None => None,
    };
    let matches = match (booted, expected.as_ref()) {
        (Some(booted), Some(dir)) => booted.matches_plaintext_disk(dir)?,
        _ => false,
    };
    if !matches {
        return Err(Status::failed_precondition(format!(
            "the resident VM doesn't boot from attempt disk {name}"
        )));
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BootedFiles {
    /// A single bound rootfs file (plaintext bind mount or positively
    /// identified non-encrypted block device).
    File(FileIdentity),
    /// A resolved encrypted composite: both its origin and COW backing files.
    Composite(super::encrypted_attempt::Backings),
}

impl BootedFiles {
    /// Exact disk match for commit and `instance/` shortcuts: plaintext requires
    /// matching `rootfs.ext4` with no `cow.luks`; an encrypted composite requires
    /// BOTH `rootfs.ext4 == origin` AND `cow.luks == cow`.
    fn matches_exact_disk(&self, directory: &File) -> Result<bool, Status> {
        match self {
            Self::File(identity) => Ok(file_identity(directory, ROOTFS)? == Some(*identity)
                && file_identity(directory, COW)?.is_none()),
            Self::Composite(backings) => backings.matches_both(directory),
        }
    }

    /// Plaintext-only adoption match: an encrypted composite never satisfies a
    /// plaintext launch-retry adoption check.
    fn matches_plaintext_disk(&self, directory: &File) -> Result<bool, Status> {
        match self {
            Self::File(_) => self.matches_exact_disk(directory),
            Self::Composite(_) => Ok(false),
        }
    }

    fn matches_file(&self, file: FileIdentity) -> bool {
        match self {
            Self::File(identity) => file == *identity,
            Self::Composite(backings) => backings.matches_file(file),
        }
    }

    fn matches_subvolume(&self, subvol_dev: libc::dev_t) -> bool {
        match self {
            Self::File(identity) => identity.0 == subvol_dev,
            Self::Composite(backings) => backings.matches_subvolume(subvol_dev),
        }
    }

    /// Whether `directory` or any descendant file/subvolume inside it holds any
    /// backing file of `self` (catching renamed `rootfs.ext4`/`cow.luks` and
    /// nested directories or subvolumes). Fails closed if the tree exceeds
    /// depth/entry bounds or mutates mid-scan.
    fn matches_tree(&self, directory: &File) -> Result<bool, Status> {
        let mut remaining = MAX_SNAPSHOT_WALK_ENTRIES;
        self.matches_tree_in(directory, 0, &mut remaining)
    }

    fn matches_tree_in(
        &self,
        directory: &File,
        depth: usize,
        remaining: &mut usize,
    ) -> Result<bool, Status> {
        let stat = nix::sys::stat::fstat(directory)
            .map_err(|errno| artifact_fs::error(std::io::Error::from(errno)))?;
        if artifact_fs::btrfs::is_on_btrfs(directory).map_err(artifact_fs::error)?
            && artifact_fs::btrfs::is_subvolume(directory).map_err(artifact_fs::error)?
            && self.matches_subvolume(stat.st_dev)
        {
            return Ok(true);
        }
        for entry in artifact_fs::entries(directory)? {
            if *remaining == 0 {
                return Err(Status::failed_precondition(
                    "snapshot tree exceeded booted-disk inspection limit; refusing delete",
                ));
            }
            *remaining -= 1;
            let entry_stat = match nix::sys::stat::fstatat(
                directory,
                entry.as_os_str(),
                nix::fcntl::AtFlags::AT_SYMLINK_NOFOLLOW,
            ) {
                Ok(stat) => stat,
                Err(nix::errno::Errno::ENOENT) => {
                    return Err(Status::aborted(
                        "the snapshot changed during its booted check; retry",
                    ));
                }
                Err(errno) => return Err(artifact_fs::error(std::io::Error::from(errno))),
            };
            if entry_stat.st_mode & libc::S_IFMT == libc::S_IFDIR {
                if depth >= MAX_SNAPSHOT_WALK_DEPTH {
                    return Err(Status::failed_precondition(
                        "snapshot tree exceeded booted-disk inspection depth; refusing delete",
                    ));
                }
                let Some(child) = open_child(directory, &entry)? else {
                    return Err(Status::aborted(
                        "the snapshot changed during its booted check; retry",
                    ));
                };
                if self.matches_tree_in(&child, depth + 1, remaining)? {
                    return Ok(true);
                }
            } else if self.matches_file((entry_stat.st_dev, entry_stat.st_ino)) {
                return Ok(true);
            }
        }
        Ok(false)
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
#[derive(Clone, Debug, PartialEq, Eq)]
enum CheckedRemoval {
    /// Normal resolved backing: remove the checked snapshot (non-recursively on
    /// btrfs so nested subvolumes are never destroyed) or a path inside it.
    Any,
    /// Degraded fallback on btrfs: destroy only the single checked read-only
    /// subvolume by ID, never descending into nested subvolumes.
    SingleReadOnlySubvolume,
    /// Degraded fallback off btrfs: unlink only the exact checked `(name,
    /// (st_dev, st_ino))` entries and `rmdir` the verified flat directory.
    FlatDirectory(Vec<(OsString, FileIdentity)>),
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
        || lower.starts_with("att-")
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

/// Parse `/proc/partitions` and return every active whole-disk loop device
/// (`major == 7`, `loop<N>`) with its minor number. Returns `None` on a missing
/// header, malformed row, unexpected major-7 name, or partition missing its
/// parent whole loop disk.
#[cfg(any(target_os = "linux", test))]
fn parse_loop_partitions(contents: &str) -> Option<Vec<(u64, String)>> {
    let mut lines = contents.lines();
    let header = lines.next()?.trim();
    if !header.starts_with("major") || !header.contains("minor") || !header.contains("name") {
        return None;
    }
    let mut whole_loops = Vec::new();
    let mut partition_parents = Vec::new();
    for line in lines {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let mut cols = trimmed.split_whitespace();
        let major: u64 = cols.next()?.parse().ok()?;
        let minor: u64 = cols.next()?.parse().ok()?;
        let _blocks: u64 = cols.next()?.parse().ok()?;
        let name = cols.next()?;
        if cols.next().is_some() {
            return None;
        }
        if major != LOOP_BLOCK_MAJOR {
            continue;
        }
        let rest = name.strip_prefix("loop")?;
        if !rest.is_empty() && rest.bytes().all(|b| b.is_ascii_digit()) {
            whole_loops.push((minor, name.to_owned()));
        } else if let Some((disk, part)) = rest.split_once('p')
            && !disk.is_empty()
            && disk.bytes().all(|b| b.is_ascii_digit())
            && !part.is_empty()
            && part.bytes().all(|b| b.is_ascii_digit())
        {
            partition_parents.push(format!("loop{disk}"));
        } else {
            return None;
        }
    }
    if partition_parents
        .iter()
        .any(|parent| !whole_loops.iter().any(|(_, name)| name == parent))
    {
        return None;
    }
    Some(whole_loops)
}

/// True only when `/proc/partitions` (independent of both `/sys` and `/dev`)
/// was read and parsed cleanly, every active major-7 loop device exists and was
/// verified in `dev_dir` by exact device number, and none backs a file matching
/// `matches`. When `require_non_empty` is true (the jail rootfs is a block
/// device), an empty loop inventory also fails closed.
#[cfg(any(target_os = "linux", test))]
fn no_loop_backs_in(
    proc_partitions: &Path,
    dev_dir: &Path,
    require_non_empty: bool,
    inspect: impl Fn(&Path, u64) -> std::io::Result<Option<FileIdentity>>,
    matches: impl Fn(FileIdentity) -> bool,
) -> bool {
    let Ok(contents) = std::fs::read_to_string(proc_partitions) else {
        return false;
    };
    let Some(whole_loops) = parse_loop_partitions(&contents) else {
        return false;
    };
    if require_non_empty && whole_loops.is_empty() {
        return false;
    }
    for (minor, name) in whole_loops {
        match inspect(&dev_dir.join(&name), minor) {
            Ok(Some(backing)) if matches(backing) => return false,
            Ok(Some(_) | None) => {}
            Err(_) => return false,
        }
    }
    true
}

#[cfg(target_os = "linux")]
fn inspect_loop_device(path: &Path, expected_minor: u64) -> std::io::Result<Option<FileIdentity>> {
    use std::os::unix::fs::OpenOptionsExt;
    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_CLOEXEC)
        .open(path)?;
    let stat = nix::sys::stat::fstat(&file).map_err(std::io::Error::from)?;
    if stat.st_mode & libc::S_IFMT != libc::S_IFBLK
        || nix::sys::stat::major(stat.st_rdev) != LOOP_BLOCK_MAJOR
        || nix::sys::stat::minor(stat.st_rdev) != expected_minor
    {
        return Err(std::io::Error::other(format!(
            "loop node {} doesn't match major {LOOP_BLOCK_MAJOR} minor {expected_minor}",
            path.display()
        )));
    }
    crate::device_backing::loop_backing_of(&file)
}

#[cfg(target_os = "linux")]
fn no_loop_backs(require_non_empty: bool, matches: impl Fn(FileIdentity) -> bool) -> bool {
    no_loop_backs_in(
        Path::new("/proc/partitions"),
        Path::new("/dev"),
        require_non_empty,
        inspect_loop_device,
        matches,
    )
}

#[cfg(not(target_os = "linux"))]
fn no_loop_backs(_require_non_empty: bool, _matches: impl Fn(FileIdentity) -> bool) -> bool {
    false
}

fn is_encrypted_disk_file(name: &OsStr) -> bool {
    launch_source::ENCRYPTED_DISK_FILES
        .iter()
        .any(|disk_file| name == OsStr::new(disk_file))
}

/// Positive proof that a pinned directory may use the degraded fallback when
/// jail backing lookup failed. On btrfs, require a read-only subvolume that
/// holds neither the jail's bound file nor any active loop backing from
/// `/proc/partitions` (since btrfs allows flipping a subvolume read-only while
/// a loop device is still attached). Off btrfs, require a flat directory with
/// no subdirectories, no COW disk files, no file matching the bound node, and
/// (for block-device jail rootfs) no active loop backing any file in it,
/// recording every checked entry's `(name, (st_dev, st_ino))` manifest.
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
        return Ok(no_loop_backs(is_block, |(dev, _)| dev == subvol_dev)
            .then_some(CheckedRemoval::SingleReadOnlySubvolume));
    }
    let entries = artifact_fs::entries(snapshot)?;
    let mut checked_entries = Vec::with_capacity(entries.len());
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
            Ok(stat) => checked_entries.push((entry, (stat.st_dev, stat.st_ino))),
            Err(nix::errno::Errno::ENOENT) => {
                return Err(Status::aborted(
                    "the snapshot changed during its booted check; retry",
                ));
            }
            Err(errno) => return Err(artifact_fs::error(std::io::Error::from(errno))),
        }
    }
    if is_block
        && !checked_entries.is_empty()
        && !no_loop_backs(true, |backing| {
            checked_entries.iter().any(|(_, id)| *id == backing)
        })
    {
        return Ok(None);
    }
    Ok(Some(CheckedRemoval::FlatDirectory(checked_entries)))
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
    if booted.matches_tree(&snapshot)? {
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
    match &checked.removal {
        CheckedRemoval::SingleReadOnlySubvolume => {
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
            destroy_single_subvolume(
                &snapshot,
                "snapshot contains a nested subvolume and can't be deleted without jail backing lookup",
            )
        }
        CheckedRemoval::FlatDirectory(manifest) => {
            let Some(snapshot) = open_child(&parent, name)? else {
                return Ok(false);
            };
            if !same_identity(&snapshot, identity)? {
                return Err(changed());
            }
            match names.as_slice() {
                [] => remove_flat_directory(&parent, name, &snapshot, identity, manifest, changed),
                [leaf] => {
                    if is_encrypted_disk_file(leaf) {
                        return Err(Status::failed_precondition(
                            "cannot remove an encrypted disk file without jail backing lookup",
                        ));
                    }
                    let Some(&(_, expected_id)) = manifest.iter().find(|(entry, _)| entry == leaf)
                    else {
                        return Err(changed());
                    };
                    unlink_verified_flat_entry(&snapshot, leaf, expected_id, changed)
                }
                [_, _, ..] => Err(Status::failed_precondition(
                    "cannot remove a nested path inside a snapshot without jail backing lookup",
                )),
            }
        }
        CheckedRemoval::Any => {
            let Some((leaf, ancestors)) = names.split_last() else {
                let Some(snapshot) = open_child(&parent, name)? else {
                    return Ok(false);
                };
                if !same_identity(&snapshot, identity)? {
                    return Err(changed());
                }
                if artifact_fs::btrfs::is_on_btrfs(&snapshot).map_err(artifact_fs::error)? {
                    if artifact_fs::btrfs::is_subvolume(&snapshot).map_err(artifact_fs::error)? {
                        return destroy_single_subvolume(
                            &snapshot,
                            "snapshot contains a nested subvolume and can't be deleted while the VM is running",
                        );
                    }
                    return remove_dir_without_subvolumes(
                        &parent, name, &snapshot, identity, changed,
                    );
                }
                return crate::clone_cleanup::remove_identified_at(&parent, name, Some(identity))
                    .map_err(|error| match error {
                        crate::clone_cleanup::CloneDisposalError::RootIdentity => changed(),
                        error => artifact_fs::error(error),
                    });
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
            if artifact_fs::btrfs::is_on_btrfs(&directory).map_err(artifact_fs::error)? {
                let stat = match nix::sys::stat::fstatat(
                    &directory,
                    *leaf,
                    nix::fcntl::AtFlags::AT_SYMLINK_NOFOLLOW,
                ) {
                    Ok(stat) => stat,
                    Err(nix::errno::Errno::ENOENT) => return Ok(false),
                    Err(errno) => return Err(artifact_fs::error(std::io::Error::from(errno))),
                };
                if stat.st_mode & libc::S_IFMT == libc::S_IFDIR {
                    let Some(child) = open_child(&directory, leaf)? else {
                        return Ok(false);
                    };
                    let child_meta = child.metadata().map_err(artifact_fs::error)?;
                    let child_id = (child_meta.dev(), child_meta.ino());
                    if artifact_fs::btrfs::is_subvolume(&child).map_err(artifact_fs::error)? {
                        return destroy_single_subvolume(
                            &child,
                            "snapshot contains a nested subvolume and can't be deleted while the VM is running",
                        );
                    }
                    return remove_dir_without_subvolumes(
                        &directory, leaf, &child, child_id, changed,
                    );
                }
            }
            artifact_fs::remove_at(&directory, leaf)
        }
    }
}

fn destroy_single_subvolume(snapshot: &File, nested_msg: &str) -> Result<bool, Status> {
    match crate::clone_cleanup::destroy_pinned_subvolume(snapshot) {
        Ok(deleted) => Ok(deleted),
        Err(crate::clone_cleanup::CloneDisposalError::Io(error))
            if error.raw_os_error() == Some(libc::ENOTEMPTY) =>
        {
            Err(Status::failed_precondition(nested_msg))
        }
        Err(error) => Err(artifact_fs::error(error)),
    }
}

fn remove_dir_without_subvolumes(
    parent: &File,
    name: &OsStr,
    directory: &File,
    identity: (u64, u64),
    changed: impl Fn() -> Status,
) -> Result<bool, Status> {
    empty_dir_without_subvolumes(directory, 0)?;
    match open_child(parent, name)? {
        Some(reopened) if same_identity(&reopened, identity)? => {}
        Some(_) => return Err(changed()),
        None => return Ok(false),
    }
    match nix::unistd::unlinkat(parent, name, nix::unistd::UnlinkatFlags::RemoveDir) {
        Ok(()) => Ok(true),
        Err(nix::errno::Errno::ENOENT) => Ok(false),
        Err(nix::errno::Errno::ENOTEMPTY | nix::errno::Errno::EEXIST) => {
            Err(Status::failed_precondition(
                "snapshot isn't empty and can't be deleted while the VM is running",
            ))
        }
        Err(errno) => Err(artifact_fs::error(std::io::Error::from(errno))),
    }
}

fn empty_dir_without_subvolumes(directory: &File, depth: usize) -> Result<(), Status> {
    if depth > MAX_SNAPSHOT_WALK_DEPTH {
        return Err(Status::failed_precondition(
            "snapshot tree exceeded removal depth while the VM is running",
        ));
    }
    if artifact_fs::btrfs::is_subvolume(directory).map_err(artifact_fs::error)? {
        return Err(Status::failed_precondition(
            "snapshot contains a nested subvolume and can't be deleted while the VM is running",
        ));
    }
    for entry in artifact_fs::entries(directory)? {
        let stat = match nix::sys::stat::fstatat(
            directory,
            entry.as_os_str(),
            nix::fcntl::AtFlags::AT_SYMLINK_NOFOLLOW,
        ) {
            Ok(stat) => stat,
            Err(nix::errno::Errno::ENOENT) => continue,
            Err(errno) => return Err(artifact_fs::error(std::io::Error::from(errno))),
        };
        if stat.st_mode & libc::S_IFMT == libc::S_IFDIR {
            let Some(child) = open_child(directory, &entry)? else {
                continue;
            };
            empty_dir_without_subvolumes(&child, depth + 1)?;
            match nix::unistd::unlinkat(
                directory,
                entry.as_os_str(),
                nix::unistd::UnlinkatFlags::RemoveDir,
            ) {
                Ok(()) | Err(nix::errno::Errno::ENOENT) => {}
                Err(nix::errno::Errno::ENOTEMPTY | nix::errno::Errno::EEXIST) => {
                    return Err(Status::failed_precondition(
                        "snapshot isn't empty and can't be deleted while the VM is running",
                    ));
                }
                Err(errno) => return Err(artifact_fs::error(std::io::Error::from(errno))),
            }
        } else {
            match nix::unistd::unlinkat(
                directory,
                entry.as_os_str(),
                nix::unistd::UnlinkatFlags::NoRemoveDir,
            ) {
                Ok(()) | Err(nix::errno::Errno::ENOENT) => {}
                Err(nix::errno::Errno::EISDIR) => {
                    return Err(Status::failed_precondition(
                        "snapshot contains a nested directory that changed during delete",
                    ));
                }
                Err(errno) => return Err(artifact_fs::error(std::io::Error::from(errno))),
            }
        }
    }
    Ok(())
}

fn unlink_verified_flat_entry(
    directory: &File,
    entry: &OsStr,
    expected_id: FileIdentity,
    changed: impl Fn() -> Status,
) -> Result<bool, Status> {
    match nix::sys::stat::fstatat(directory, entry, nix::fcntl::AtFlags::AT_SYMLINK_NOFOLLOW) {
        Ok(stat) if stat.st_mode & libc::S_IFMT == libc::S_IFDIR => {
            return Err(Status::failed_precondition(
                "snapshot contains a nested directory and can't be deleted without jail backing lookup",
            ));
        }
        Ok(stat) if (stat.st_dev, stat.st_ino) != expected_id => return Err(changed()),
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
    identity: (u64, u64),
    manifest: &[(OsString, FileIdentity)],
    changed: impl Fn() -> Status,
) -> Result<bool, Status> {
    let entries = artifact_fs::entries(snapshot)?;
    let mut verified = Vec::with_capacity(entries.len());
    for entry in entries {
        if is_encrypted_disk_file(&entry) {
            return Err(changed());
        }
        let Some(&(_, expected_id)) = manifest.iter().find(|(checked, _)| *checked == entry) else {
            return Err(changed());
        };
        let stat = match nix::sys::stat::fstatat(
            snapshot,
            entry.as_os_str(),
            nix::fcntl::AtFlags::AT_SYMLINK_NOFOLLOW,
        ) {
            Ok(stat) => stat,
            Err(nix::errno::Errno::ENOENT) => return Err(changed()),
            Err(errno) => return Err(artifact_fs::error(std::io::Error::from(errno))),
        };
        if stat.st_mode & libc::S_IFMT == libc::S_IFDIR {
            return Err(Status::failed_precondition(
                "snapshot contains a nested directory and can't be deleted without jail backing lookup",
            ));
        }
        if (stat.st_dev, stat.st_ino) != expected_id {
            return Err(changed());
        }
        verified.push((entry, expected_id));
    }
    for (entry, expected_id) in verified {
        unlink_verified_flat_entry(snapshot, &entry, expected_id, &changed)?;
    }
    match open_child(parent, name)? {
        Some(reopened) if same_identity(&reopened, identity)? => {}
        Some(_) => return Err(changed()),
        None => return Ok(false),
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
    let Some(booted) = booted_files_at(jail)? else {
        return Ok(());
    };
    match trusted_paths::open_directory(root) {
        Ok(sandbox) => refuse_resident_trial_booted(&sandbox, booted),
        Err(error) if error.code() == tonic::Code::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

#[cfg(test)]
fn refuse_resident_trial_in(sandbox: &File, booted: FileIdentity) -> Result<(), Status> {
    refuse_resident_trial_booted(sandbox, BootedFiles::File(booted))
}

fn refuse_resident_trial_booted(sandbox: &File, booted: BootedFiles) -> Result<(), Status> {
    // A VM booted completely from instance/ isn't running a pending trial, so an
    // ordinary capture doesn't depend on snapshots/ being readable.
    if let Ok(instance) = artifact_fs::directory(sandbox, "instance".as_ref())
        && matches!(booted.matches_exact_disk(&instance), Ok(true))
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
        if booted.matches_tree(&clone)? {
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
                        Some(_) => booted_files(&sandbox_id)?,
                        None => None,
                    };
                    let already_committed = commit_in_booted(&sandbox_dir(&disk)?, &disk, booted)?;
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
