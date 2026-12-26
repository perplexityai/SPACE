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

use super::encrypted_attempt::{Backings, ResolvedComposite};
use super::launch_source::{self, AttemptDisk, AttemptDiskState};
use super::{ALLOW_NODE_ADMIN_OR_SBXMGR, NodeManagerService, artifact_fs, trusted_paths};
use crate::proto::{
    CommitAttemptDiskRequest, CommitAttemptDiskResponse, InspectAttemptDiskRequest,
    InspectAttemptDiskResponse,
};
use nix::sys::stat::FileStat;

const ROOTFS: &str = "rootfs.ext4";
const COW: &str = super::encrypted_volumes::ROOTFS_COW_FILE;
const SNAPSHOTS: &str = "snapshots";
#[cfg(any(target_os = "linux", test))]
const LOOP_BLOCK_MAJOR: u64 = 7;
const MAX_SNAPSHOT_WALK_DEPTH: usize = 16;
const MAX_SNAPSHOT_WALK_ENTRIES: usize = 4096;

/// A file's `(st_dev, st_ino)`. A bind mount reports its source's identity.
pub(super) type FileIdentity = (libc::dev_t, libc::ino_t);

fn errno_status(errno: nix::errno::Errno) -> Status {
    artifact_fs::error(std::io::Error::from(errno))
}

fn is_btrfs_subvolume(dir: &File) -> Result<bool, Status> {
    use artifact_fs::btrfs;
    Ok(btrfs::is_on_btrfs(dir).map_err(artifact_fs::error)?
        && btrfs::is_subvolume(dir).map_err(artifact_fs::error)?)
}

fn dir_dev(dir: &File) -> Result<libc::dev_t, Status> {
    Ok(nix::sys::stat::fstat(dir).map_err(errno_status)?.st_dev)
}

pub(super) fn file_identity(directory: &File, name: &str) -> Result<Option<FileIdentity>, Status> {
    match nix::sys::stat::fstatat(directory, name, nix::fcntl::AtFlags::AT_SYMLINK_NOFOLLOW) {
        Ok(stat) => Ok(Some((stat.st_dev, stat.st_ino))),
        Err(nix::errno::Errno::ENOENT) => Ok(None),
        Err(errno) => Err(artifact_fs::error(std::io::Error::from(errno))),
    }
}

/// The full booted-disk identity bound into the sandbox's VM jail, failing
/// closed if a block device's backing lookup fails. Only a confirmed absence
/// means no VM.
fn booted_files(sandbox_id: &str) -> Result<Option<BootedFiles>, Status> {
    booted_files_at(&pplx_space_host_layout::paths::jail_root(sandbox_id))
}

pub(super) fn booted_files_at(root: &Path) -> Result<Option<BootedFiles>, Status> {
    match read_jail_rootfs(root, super::encrypted_attempt::booted_composite)? {
        JailRootfs::Absent => Ok(None),
        JailRootfs::Resolved(booted) => Ok(Some(booted)),
        JailRootfs::UnresolvedBacking(_, _, error) => Err(error),
    }
}

#[cfg(test)]
pub(super) fn commit_in(
    sandbox: &File,
    disk: &AttemptDisk,
    booted: Option<FileIdentity>,
) -> Result<bool, Status> {
    commit_in_booted(sandbox, disk, booted.map(BootedFiles::File))
}

/// Exchange a pending clone into `instance/`, or confirm an earlier exchange.
/// `booted` is the identity of the running VM's rootfs. Returns whether the
/// exchange had already happened.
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
        (Some(b @ BootedFiles::File(_)), Some(dir)) => b.matches_exact_disk(dir)?,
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
pub(super) enum BootedFiles {
    File(FileIdentity),
    Composite(Backings),
    PlaintextComposite([FileIdentity; 2]),
}

impl BootedFiles {
    /// Exact disk match for commit (warm-pool plaintext composites never commit or adopt).
    fn matches_exact_disk(&self, directory: &File) -> Result<bool, Status> {
        match self {
            Self::File(id) => {
                let mut ok = file_identity(directory, ROOTFS)? == Some(*id);
                for m in launch_source::ENCRYPTED_DISK_FILES {
                    ok &= file_identity(directory, m)?.is_none();
                }
                Ok(ok)
            }
            Self::Composite(b) => b.matches_both(directory),
            Self::PlaintextComposite(_) => Ok(false),
        }
    }

    fn matches_instance_disk(&self, directory: &File) -> Result<bool, Status> {
        match self {
            Self::PlaintextComposite([a, b]) => {
                let pool = file_identity(directory, crate::rootfs_dmcrypt::POOL_COW_FILE)?;
                let pair = (file_identity(directory, ROOTFS)?, pool);
                Ok(file_identity(directory, COW)?.is_none()
                    && (pair == (Some(*a), Some(*b)) || pair == (Some(*b), Some(*a))))
            }
            _ => self.matches_exact_disk(directory),
        }
    }

    fn ids(&self) -> (FileIdentity, FileIdentity) {
        match self {
            Self::File(id) => (*id, *id),
            Self::Composite(b) => (b.origin, b.cow),
            Self::PlaintextComposite([a, b]) => (*a, *b),
        }
    }

    fn matches_file(&self, file: FileIdentity) -> bool {
        let (a, b) = self.ids();
        a == file || b == file
    }

    /// True if the snapshot root directly holds a booted disk backing file
    /// (`rootfs.ext4`, or either backing of a composite disk).
    fn matches_snapshot_root(&self, snapshot: &File) -> Result<bool, Status> {
        let names: &[&str] = match self {
            Self::File(_) => &[ROOTFS],
            Self::Composite(_) => &[ROOTFS, COW],
            Self::PlaintextComposite(_) => &[ROOTFS, crate::rootfs_dmcrypt::POOL_COW_FILE],
        };
        for name in names {
            if file_identity(snapshot, name)?.is_some_and(|id| self.matches_file(id)) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub(super) fn matches_subvolume(&self, dev: libc::dev_t) -> bool {
        let (a, b) = self.ids();
        a.0 == dev || b.0 == dev
    }

    pub(super) fn all_on_subvolume(&self, dev: libc::dev_t) -> bool {
        let (a, b) = self.ids();
        a.0 == dev && b.0 == dev
    }

    fn refuse_if_matches_snapshot(&self, snapshot: &File) -> Result<(), Status> {
        if is_btrfs_subvolume(snapshot)? {
            return (!self.matches_subvolume(dir_dev(snapshot)?))
                .then_some(())
                .ok_or_else(booted_refusal);
        }
        let mut remaining = MAX_SNAPSHOT_WALK_ENTRIES;
        walk_dir_resolved(snapshot, *self, 0, &mut remaining, false, false, None)
    }
}

fn read_bounded_entries(dir_fd: &File, rem: &mut usize) -> Result<Vec<std::ffi::OsString>, Status> {
    use std::os::unix::ffi::OsStrExt;
    let mode = nix::sys::stat::Mode::empty();
    let mut dir =
        nix::dir::Dir::openat(dir_fd, ".", artifact_fs::DIRECTORY, mode).map_err(errno_status)?;
    let mut names = Vec::new();
    for entry in dir.iter() {
        let entry = entry.map_err(errno_status)?;
        let raw = entry.file_name().to_bytes();
        if matches!(raw, b"." | b"..") {
            continue;
        }
        *rem = rem
            .checked_sub(1)
            .ok_or_else(|| Status::failed_precondition("snapshot tree exceeded entry limit"))?;
        names.push(OsStr::from_bytes(raw).to_os_string());
    }
    Ok(names)
}

enum JailRootfs {
    Absent,
    Resolved(BootedFiles),
    UnresolvedBacking(FileIdentity, bool, Status),
}

#[derive(Debug)]
enum CheckedKind {
    Absent,
    Degraded((u64, u64)),
    Resolved((u64, u64), BootedFiles),
}

/// Snapshot dir checked not to hold the VM's rootfs.
#[derive(Debug)]
pub(super) struct CheckedSnapshot {
    dir: std::path::PathBuf,
    kind: CheckedKind,
}

fn classify_jail_rootfs(
    own: FileIdentity,
    mode: libc::mode_t,
    resolved: Result<Option<ResolvedComposite>, Status>,
) -> JailRootfs {
    use {JailRootfs::*, ResolvedComposite::*};
    let (kind, blk) = (mode & libc::S_IFMT, mode & libc::S_IFMT == libc::S_IFBLK);
    match resolved {
        Ok(Some(Encrypted(b))) => Resolved(BootedFiles::Composite(b)),
        Ok(Some(Plaintext(p))) => Resolved(BootedFiles::PlaintextComposite(p)),
        Ok(None) if kind == libc::S_IFREG => Resolved(BootedFiles::File(own)),
        Ok(None) => UnresolvedBacking(
            own,
            blk,
            Status::failed_precondition("jail rootfs device is not a recognized composite"),
        ),
        Err(error) => UnresolvedBacking(own, blk, error),
    }
}

fn read_jail_rootfs(
    root: &Path,
    resolve: impl FnOnce(&FileStat) -> Result<Option<ResolvedComposite>, Status>,
) -> Result<JailRootfs, Status> {
    if !root.try_exists().map_err(artifact_fs::error)? {
        return Ok(JailRootfs::Absent);
    }
    let jail = match trusted_paths::open_directory(root) {
        Ok(jail) => jail,
        Err(e) if e.code() == tonic::Code::NotFound => return Ok(JailRootfs::Absent),
        Err(e) => return Err(e),
    };
    let Some(stat) = stat_entry(&jail, OsStr::new(ROOTFS))? else {
        return Ok(JailRootfs::Absent);
    };
    let own = (stat.st_dev, stat.st_ino);
    Ok(classify_jail_rootfs(own, stat.st_mode, resolve(&stat)))
}

fn is_canonical_uuid(value: &str) -> bool {
    uuid::Uuid::parse_str(value).is_ok_and(|id| id.hyphenated().to_string() == value)
}

fn is_non_attempt_snapshot_name(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    let op = format!(
        "{}restore-upgrade",
        pplx_space_host_layout::paths::INTERNAL_OPERATION_SNAPSHOT_PREFIX
    );
    !name.starts_with('.')
        && pplx_space_snapshot_model::SnapshotName::parse(name).is_ok()
        && !matches!(lower.as_str(), "instance" | SNAPSHOTS)
        && !launch_source::is_attempt_name(OsStr::new(name))
        && ![op.as_str(), "restore-upgrade", "att-"]
            .iter()
            .any(|p| lower.starts_with(p))
}

/// Provably a non-attempt snapshot or canonical GC-pending dir directly under `snapshots/`.
fn is_provably_non_attempt_snapshot(snapshot_dir: &Path) -> bool {
    use std::os::unix::ffi::OsStrExt;
    let raw = snapshot_dir.as_os_str().as_bytes();
    let clean = snapshot_dir.is_absolute()
        && !raw.ends_with(b"/")
        && !raw.windows(2).any(|p| p == b"//")
        && !raw.split(|&b| b == b'/').any(|p| matches!(p, b"." | b".."));
    let (Some(snaps), Some(name)) = (
        snapshot_dir.parent(),
        snapshot_dir.file_name().and_then(OsStr::to_str),
    ) else {
        return false;
    };
    if !clean || snaps.file_name() != Some(OsStr::new(SNAPSHOTS)) || snaps.parent().is_none() {
        return false;
    }
    if let Some(id) = name.strip_prefix(".gc-pending-") {
        return is_canonical_uuid(id);
    }
    if let Some((prefix, id)) = name.rsplit_once(".gc-pending-")
        && is_canonical_uuid(id)
    {
        return is_non_attempt_snapshot_name(prefix);
    }
    is_non_attempt_snapshot_name(name)
}

#[cfg(any(target_os = "linux", test))]
fn parse_loop_partitions(contents: &str) -> Option<Vec<(u64, String)>> {
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    let mut lines = contents.lines();
    let hdr = lines.next()?.trim();
    if !hdr.starts_with("major") || !hdr.contains("minor") || !hdr.contains("name") {
        return None;
    }
    let (mut whole, mut parents) = (Vec::new(), Vec::new());
    for line in lines.map(str::trim).filter(|l| !l.is_empty()) {
        let cols: Vec<_> = line.split_whitespace().collect();
        let [maj, min, blk, name] = cols.as_slice() else {
            return None;
        };
        let (major, minor, _): (u64, u64, u64) =
            (maj.parse().ok()?, min.parse().ok()?, blk.parse().ok()?);
        if major != LOOP_BLOCK_MAJOR {
            continue;
        }
        let rest = name.strip_prefix("loop")?;
        if digits(rest) {
            whole.push((minor, (*name).to_owned()));
        } else if let Some((d, _)) = rest.split_once('p').filter(|(d, p)| digits(d) && digits(p)) {
            parents.push(format!("loop{d}"));
        } else {
            return None;
        }
    }
    parents
        .iter()
        .all(|p| whole.iter().any(|(_, n)| n == p))
        .then_some(whole)
}

/// True only when `/proc/partitions` parses cleanly, every major-7 loop matches
/// `dev_dir`, and none backs `matches`; empty fails closed when `require_non_empty`.
#[cfg(any(target_os = "linux", test))]
fn no_loop_backs_in(
    proc_partitions: &Path,
    dev_dir: &Path,
    require_non_empty: bool,
    inspect: impl Fn(&Path, u64) -> std::io::Result<Option<FileIdentity>>,
    matches: impl Fn(FileIdentity) -> bool,
) -> bool {
    let raw = std::fs::read_to_string(proc_partitions).ok();
    let Some(loops) = raw.as_deref().and_then(parse_loop_partitions) else {
        return false;
    };
    (!require_non_empty || !loops.is_empty())
        && loops.into_iter().all(|(min, name)| {
            inspect(&dev_dir.join(&name), min).is_ok_and(|b| b.is_none_or(|id| !matches(id)))
        })
}

fn is_ro_subvolume(dir: &File) -> Result<bool, Status> {
    Ok(is_btrfs_subvolume(dir)?
        && artifact_fs::btrfs::is_readonly(dir).map_err(artifact_fs::error)?)
}

/// Degraded fallback predicate: only a read-only btrfs subvolume holding neither
/// `booted_own` nor any active loop backing from `/proc/partitions` qualifies.
fn allow_degraded_removal(
    snapshot: &File,
    booted_own: FileIdentity,
    is_block: bool,
) -> Result<bool, Status> {
    if !is_ro_subvolume(snapshot)? {
        return Ok(false);
    }
    let subvol_dev = dir_dev(snapshot)?;
    if booted_own.0 == subvol_dev {
        return Err(booted_refusal());
    }
    #[cfg(target_os = "linux")]
    {
        let inspect = |p: &Path, m| {
            let rdev = nix::sys::stat::makedev(LOOP_BLOCK_MAJOR, m);
            crate::device_backing::loop_backing_with_rdev(p, rdev)
        };
        let (p, d) = (Path::new("/proc/partitions"), Path::new("/dev"));
        Ok(no_loop_backs_in(p, d, is_block, inspect, |(x, _)| {
            x == subvol_dev
        }))
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = is_block;
        Ok(false)
    }
}

/// Refuse to delete a snapshot whose rootfs the sandbox's VM is running on.
/// btrfs deletes a subvolume even while a file in it is bind-mounted, which
/// would orphan the running disk. The checked directory is returned so the
/// delete can go through it, see [`remove_checked`].
fn refuse_if_booted_at(
    jail: &Path,
    snapshot_dir: &Path,
    resolve: impl FnOnce(&FileStat) -> Result<Option<ResolvedComposite>, Status>,
) -> Result<Option<CheckedSnapshot>, Status> {
    refuse_if_booted_for(read_jail_rootfs(jail, resolve)?, snapshot_dir, snapshot_dir)
}

fn relative_components<'a>(root: &Path, path: &'a Path) -> Result<Vec<&'a OsStr>, Status> {
    let rest = path
        .strip_prefix(root)
        .map_err(|_| Status::invalid_argument("path outside checked snapshot"))?;
    rest.components()
        .map(|c| match c {
            std::path::Component::Normal(p) => Ok(p),
            _ => Err(Status::invalid_argument("path must be normalized")),
        })
        .collect()
}

fn walk_to_leaf<'a>(
    snapshot: &File,
    names: &'a [&OsStr],
    booted: Option<BootedFiles>,
) -> Result<Option<(File, &'a OsStr, FileStat)>, Status> {
    let Some((leaf, ancestors)) = names.split_last() else {
        return Ok(None);
    };
    let mut dir = snapshot.try_clone().map_err(artifact_fs::error)?;
    let is_booted = |d: &File| -> Result<bool, Status> {
        Ok(match booted {
            Some(b) => b.matches_subvolume(dir_dev(d)?),
            None => false,
        })
    };
    let mut hit = is_btrfs_subvolume(&dir)? && is_booted(&dir)?;
    for ancestor in ancestors {
        let Some(child) = open_child(&dir, ancestor)? else {
            return Ok(None);
        };
        hit |= is_btrfs_subvolume(&child)? && is_booted(&child)?;
        dir = child;
    }
    let Some(stat) = stat_entry(&dir, leaf)? else {
        return Ok(None);
    };
    if hit
        || is_booted(&dir)?
        || match booted {
            Some(b) => b.matches_snapshot_root(snapshot)?,
            None => false,
        }
    {
        return Err(booted_refusal());
    }
    Ok(Some((dir, *leaf, stat)))
}

fn refuse_if_booted_for(
    booted: JailRootfs,
    snapshot_dir: &Path,
    target: &Path,
) -> Result<Option<CheckedSnapshot>, Status> {
    if matches!(booted, JailRootfs::Absent) {
        return Ok(None);
    }
    let make = |kind| {
        Ok(Some(CheckedSnapshot {
            dir: snapshot_dir.to_path_buf(),
            kind,
        }))
    };
    let names = relative_components(snapshot_dir, target)?;
    let snapshot = match trusted_paths::open_directory(snapshot_dir) {
        Ok(snapshot) => snapshot,
        Err(e) if e.code() == tonic::Code::NotFound => return make(CheckedKind::Absent),
        Err(e) => return Err(e),
    };
    let resolved_booted = match &booted {
        JailRootfs::Resolved(b) => Some(*b),
        _ => None,
    };
    let leaf = match names.is_empty() {
        true => None,
        false => match walk_to_leaf(&snapshot, &names, resolved_booted)? {
            Some(leaf) => Some(leaf),
            None => return make(CheckedKind::Absent),
        },
    };
    let (booted, degraded) = match booted {
        JailRootfs::Absent => unreachable!(),
        JailRootfs::Resolved(b) => (b, false),
        JailRootfs::UnresolvedBacking(own, is_block, error) => {
            if !names.is_empty()
                || !is_provably_non_attempt_snapshot(snapshot_dir)
                || !allow_degraded_removal(&snapshot, own, is_block)?
            {
                return Err(error);
            }
            tracing::warn!(%error, "jail backing lookup failed; degraded non-attempt delete");
            (BootedFiles::File(own), true)
        }
    };
    if let Some((dir, name, stat)) = leaf {
        if stat.st_mode & libc::S_IFMT == libc::S_IFDIR {
            let Some(child) = open_child(&dir, name)? else {
                return make(CheckedKind::Absent);
            };
            booted.refuse_if_matches_snapshot(&child)?;
        } else if booted.matches_file((stat.st_dev, stat.st_ino)) {
            return Err(booted_refusal());
        }
    } else {
        booted.refuse_if_matches_snapshot(&snapshot)?;
    }
    let checked = snapshot.metadata().map_err(artifact_fs::error)?;
    let id = (checked.dev(), checked.ino());
    make(if degraded {
        CheckedKind::Degraded(id)
    } else {
        CheckedKind::Resolved(id, booted)
    })
}

const BOOTED_REFUSAL_MSG: &str = "the running VM boots from this snapshot; commit or stop it first";

fn booted_refusal() -> Status {
    Status::failed_precondition(BOOTED_REFUSAL_MSG)
}

/// DeleteBtrfsSnapshot's decision: refuse the running VM's disk, delete a
/// snapshot under a running VM only through its checked identity, and keep
/// everything when the jail lookup fails. Returns whether it deleted.
pub(super) fn delete_unless_booted(
    jail: &Path,
    snapshot: &Path,
    delete: impl FnOnce(&Path) -> Result<bool, Status>,
) -> Result<bool, Status> {
    let resolve = super::encrypted_attempt::booted_composite;
    delete_unless_booted_with(jail, snapshot, resolve, delete)
}

fn delete_unless_booted_with(
    jail: &Path,
    snapshot: &Path,
    resolve: impl FnOnce(&FileStat) -> Result<Option<ResolvedComposite>, Status>,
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

/// [`refuse_if_booted_at`] for a generic cache-artifact delete, which can name
/// a snapshot, or a file inside one, under `CACHE_DIR/<sandbox>/snapshots/`.
pub(super) fn refuse_if_booted_artifact(
    sandbox_id: &str,
    path: &Path,
) -> Result<Option<CheckedSnapshot>, Status> {
    let snapshots = Path::new(super::CACHE_DIR).join(sandbox_id).join(SNAPSHOTS);
    let Some(snapshot) = booted_candidate(&snapshots, path) else {
        return Ok(None);
    };
    let jail = pplx_space_host_layout::paths::jail_root(sandbox_id);
    let booted = read_jail_rootfs(&jail, super::encrypted_attempt::booted_composite)?;
    refuse_if_booted_for(booted, &snapshot, path)
}

/// Remove `path`, the checked snapshot or an entry inside it, only through
/// the snapshot directory checked by [`refuse_if_booted_at`]. A replaced snapshot
/// is refused rather than deleted.
pub(super) fn remove_checked(checked: &CheckedSnapshot, path: &Path) -> Result<bool, Status> {
    use crate::clone_cleanup::{
        CloneDisposalError, Mounts, destroy_pinned_subvolume, require_no_mount_in_tree,
    };
    use nix::unistd::UnlinkatFlags;
    let changed = || Status::aborted("the snapshot changed after its booted check; retry");
    let (identity, resolved) = match checked.kind {
        CheckedKind::Absent => return Ok(false),
        CheckedKind::Degraded(id) => (id, None),
        CheckedKind::Resolved(id, booted) => (id, Some(booted)),
    };
    let (parent, name) = artifact_fs::parent(&checked.dir)?;
    let names = relative_components(&checked.dir, path)?;
    let Some(snapshot) = open_child(&parent, name)? else {
        return Ok(false);
    };
    if !same_identity(&snapshot, identity)? {
        return Err(changed());
    }
    require_no_mount_in_tree(&snapshot).map_err(artifact_fs::error)?;
    let mounts = Mounts::default();
    let Some(booted) = resolved else {
        if !names.is_empty() {
            return Err(Status::failed_precondition(
                "nested delete needs backing lookup",
            ));
        }
        if !is_ro_subvolume(&snapshot)? {
            return Err(changed());
        }
        return match destroy_pinned_subvolume(&snapshot) {
            Ok(deleted) => Ok(deleted),
            Err(CloneDisposalError::Io(e)) if e.raw_os_error() == Some(libc::ENOTEMPTY) => Err(
                Status::failed_precondition("nested subvolume needs backing lookup"),
            ),
            Err(error) => Err(artifact_fs::error(error)),
        };
    };
    if names.is_empty() {
        return remove_dir_resolved(&parent, name, &snapshot, identity, booted, &mounts, changed);
    }
    let Some((dir, leaf, stat)) = walk_to_leaf(&snapshot, &names, Some(booted))? else {
        return Ok(false);
    };
    // The way to the entry may have gone into a mount.
    mounts
        .require(&dir, mounts.number(&snapshot), leaf)
        .map_err(artifact_fs::error)?;
    if stat.st_mode & libc::S_IFMT == libc::S_IFDIR {
        let Some(child) = open_child(&dir, leaf)? else {
            return Ok(false);
        };
        let meta = child.metadata().map_err(artifact_fs::error)?;
        let id = (meta.dev(), meta.ino());
        return remove_dir_resolved(&dir, leaf, &child, id, booted, &mounts, changed);
    }
    if booted.matches_file((stat.st_dev, stat.st_ino)) {
        return Err(booted_refusal());
    }
    unlink_entry(&dir, leaf, UnlinkatFlags::NoRemoveDir)
}

fn remove_dir_resolved(
    parent: &File,
    name: &OsStr,
    dir: &File,
    identity: (u64, u64),
    booted: BootedFiles,
    mounts: &crate::clone_cleanup::Mounts,
    changed: impl Fn() -> Status,
) -> Result<bool, Status> {
    mounts
        .require(dir, mounts.number(parent), name)
        .map_err(artifact_fs::error)?;
    if is_btrfs_subvolume(dir)? {
        let mut remaining = MAX_SNAPSHOT_WALK_ENTRIES;
        return destroy_subvolume_resolved(dir, booted, 0, &mut remaining, mounts);
    }
    for unlink in [false, true] {
        let mut remaining = MAX_SNAPSHOT_WALK_ENTRIES;
        walk_dir_resolved(dir, booted, 0, &mut remaining, false, unlink, Some(mounts))?;
    }
    match open_child(parent, name)? {
        Some(reopened) if same_identity(&reopened, identity)? => {}
        Some(_) => return Err(changed()),
        None => return Ok(false),
    }
    unlink_entry(parent, name, nix::unistd::UnlinkatFlags::RemoveDir)
}

const RO_NESTED_ERR: &str = "read-only snapshot contains nested subvolumes";
const DEPTH_ERR: &str = "snapshot tree exceeded depth";

/// Destroy a pinned subvolume not holding `booted`, clearing writable nested
/// subvolumes first without ever unsealing a read-only subvolume.
fn destroy_subvolume_resolved(
    snapshot: &File,
    booted: BootedFiles,
    depth: usize,
    remaining: &mut usize,
    mounts: &crate::clone_cleanup::Mounts,
) -> Result<bool, Status> {
    use crate::clone_cleanup::{CloneDisposalError, destroy_pinned_subvolume};
    if depth > MAX_SNAPSHOT_WALK_DEPTH {
        return Err(Status::failed_precondition(DEPTH_ERR));
    }
    if booted.matches_subvolume(dir_dev(snapshot)?) {
        return Err(booted_refusal());
    }
    match destroy_pinned_subvolume(snapshot) {
        Ok(deleted) => Ok(deleted),
        Err(CloneDisposalError::Io(e)) if e.raw_os_error() == Some(libc::ENOTEMPTY) => {
            if artifact_fs::btrfs::is_readonly(snapshot).map_err(artifact_fs::error)? {
                return Err(Status::failed_precondition(RO_NESTED_ERR));
            }
            let mut check = *remaining;
            walk_dir_resolved(
                snapshot,
                booted,
                depth,
                &mut check,
                true,
                false,
                Some(mounts),
            )?;
            walk_dir_resolved(snapshot, booted, depth, remaining, true, true, Some(mounts))?;
            destroy_pinned_subvolume(snapshot).map_err(artifact_fs::error)
        }
        Err(error) => Err(artifact_fs::error(error)),
    }
}

fn subvolume_has_children(directory: &File) -> Result<bool, Status> {
    #[cfg(target_os = "linux")]
    {
        use std::os::fd::AsRawFd;
        #[repr(C)]
        struct RootrefArgs(u64, [[u64; 2]; 255], u8, [u8; 7]);
        const _: () = assert!(std::mem::size_of::<RootrefArgs>() == 4096);
        let mut args = RootrefArgs(0, [[0; 2]; 255], 0, [0; 7]);
        // BTRFS_IOC_GET_SUBVOL_ROOTREF: O(1) non-destructive child-subvol probe.
        // SAFETY: RootrefArgs matches Linux UAPI (4096 bytes) and outlives the synchronous ioctl.
        if unsafe { libc::ioctl(directory.as_raw_fd(), 0xd000_943du32 as _, &mut args) } == -1 {
            return match std::io::Error::last_os_error() {
                e if e.raw_os_error() == Some(libc::EOVERFLOW) => Ok(true),
                e => Err(artifact_fs::error(e)),
            };
        }
        Ok(args.2 > 0)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = directory;
        Ok(false)
    }
}

fn walk_dir_resolved(
    dir: &File,
    booted: BootedFiles,
    depth: usize,
    rem: &mut usize,
    subvols_only: bool,
    unlink: bool,
    // The mount checks of a removal. A walk that only looks has none.
    mounts: Option<&crate::clone_cleanup::Mounts>,
) -> Result<(), Status> {
    use nix::unistd::UnlinkatFlags;
    if depth > MAX_SNAPSHOT_WALK_DEPTH {
        return Err(Status::failed_precondition(DEPTH_ERR));
    }
    let changed = || Status::aborted("the snapshot changed during its booted check; retry");
    let mount = mounts.and_then(|mounts| mounts.number(dir));
    for entry in read_bounded_entries(dir, rem)? {
        let Some(stat) = stat_entry(dir, &entry)? else {
            return if unlink { continue } else { Err(changed()) };
        };
        if stat.st_mode & libc::S_IFMT == libc::S_IFDIR {
            let Some(child) = open_child(dir, &entry)? else {
                return if unlink { continue } else { Err(changed()) };
            };
            if let Some(mounts) = mounts {
                mounts
                    .require(&child, mount, &entry)
                    .map_err(artifact_fs::error)?;
            }
            if is_btrfs_subvolume(&child)? {
                if depth + 1 > MAX_SNAPSHOT_WALK_DEPTH {
                    return Err(Status::failed_precondition(DEPTH_ERR));
                }
                if booted.matches_subvolume(dir_dev(&child)?) {
                    return Err(booted_refusal());
                }
                if unlink {
                    destroy_subvolume_resolved(
                        &child,
                        booted,
                        depth + 1,
                        rem,
                        mounts.unwrap_or(&Default::default()),
                    )?;
                } else if subvolume_has_children(&child)? {
                    if artifact_fs::btrfs::is_readonly(&child).map_err(artifact_fs::error)? {
                        return Err(Status::failed_precondition(RO_NESTED_ERR));
                    }
                    walk_dir_resolved(&child, booted, depth + 1, rem, true, false, mounts)?;
                }
            } else {
                walk_dir_resolved(&child, booted, depth + 1, rem, subvols_only, unlink, mounts)?;
                if unlink && !subvols_only {
                    unlink_entry(dir, &entry, UnlinkatFlags::RemoveDir)?;
                }
            }
        } else if !subvols_only {
            if booted.matches_file((stat.st_dev, stat.st_ino)) {
                return Err(booted_refusal());
            }
            if unlink {
                unlink_entry(dir, &entry, UnlinkatFlags::NoRemoveDir)?;
            }
        }
    }
    Ok(())
}

fn stat_entry(dir: &File, name: &OsStr) -> Result<Option<FileStat>, Status> {
    match nix::sys::stat::fstatat(dir, name, nix::fcntl::AtFlags::AT_SYMLINK_NOFOLLOW) {
        Ok(stat) => Ok(Some(stat)),
        Err(nix::errno::Errno::ENOENT) => Ok(None),
        Err(errno) => Err(errno_status(errno)),
    }
}

fn unlink_entry(
    dir: &File,
    name: &OsStr,
    flags: nix::unistd::UnlinkatFlags,
) -> Result<bool, Status> {
    use nix::errno::Errno;
    match nix::unistd::unlinkat(dir, name, flags) {
        Ok(()) => Ok(true),
        Err(Errno::ENOENT) => Ok(false),
        Err(Errno::ENOTEMPTY | Errno::EEXIST | Errno::EISDIR | Errno::EPERM) => Err(
            Status::failed_precondition("snapshot changed or isn't empty"),
        ),
        Err(errno) => Err(errno_status(errno)),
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

fn allow_unmatched_booted(booted: BootedFiles) -> Result<(), Status> {
    if matches!(booted, BootedFiles::File(_)) {
        return Ok(());
    }
    Err(Status::failed_precondition(
        "the running composite VM doesn't boot from instance/; commit or stop it first",
    ))
}

pub(super) fn refuse_resident_trial_at(jail: &Path, root: &Path) -> Result<(), Status> {
    let Some(booted) = booted_files_at(jail)? else {
        return Ok(());
    };
    refuse_resident_trial_in_root(root, booted)
}

fn refuse_resident_trial_in_root(root: &Path, booted: BootedFiles) -> Result<(), Status> {
    match trusted_paths::open_directory(root) {
        Ok(sandbox) => refuse_resident_trial_booted(&sandbox, booted),
        Err(error) if error.code() == tonic::Code::NotFound => allow_unmatched_booted(booted),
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
    match artifact_fs::directory(sandbox, "instance".as_ref()) {
        Ok(instance) if booted.matches_instance_disk(&instance)? => return Ok(()),
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(artifact_fs::error(error)),
    }
    let snapshots = match artifact_fs::directory(sandbox, SNAPSHOTS.as_ref()) {
        Ok(snapshots) => snapshots,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return allow_unmatched_booted(booted);
        }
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
        if let Err(e) = booted.refuse_if_matches_snapshot(&clone) {
            if e.code() == tonic::Code::FailedPrecondition && e.message() == BOOTED_REFUSAL_MSG {
                return Err(Status::failed_precondition(format!(
                    "the VM boots from pending attempt disk {}; commit or discard it first",
                    name.to_string_lossy()
                )));
            }
            return Err(e);
        }
    }
    allow_unmatched_booted(booted)
}

/// No attempt-named subvolume is restored over `instance/`. A writable clone
/// is a trial disk, published only through [`commit_in_booted`]. A sealed displaced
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
