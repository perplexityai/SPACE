#![cfg_attr(
    not(test),
    expect(dead_code, reason = "wired into attempt RPCs in follow-up")
)]

//! Private root-only staging store for restore-attempt sandbox metadata
//! (`<FIRECRACKER_CACHE_DIR>/.attempt-metadata/<sandbox_id>/<attempt_id>.json`).
//! Atomic publication, post-exchange recovery, and RPC wiring land in follow-ups.

use std::ffi::{OsStr, OsString};
use std::fs::File;
use std::io::{Read, Write};
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::Path;

use pplx_space_artifact_model::SandboxArtifactMetadata;
use pplx_space_execution_spec::ExecutionMetadata;
use pplx_space_host_layout::paths::{FIRECRACKER_CACHE_DIR, SANDBOX_CACHE_DIR};
use pplx_space_node_runtime_core::boot::GuestProfile;
use pplx_space_sandbox_model::SandboxId;
use rustix::fs::{self as rfs, AtFlags, Mode, OFlags};
use rustix::io::Errno;
use serde::{Deserialize, Serialize};
use tonic::Status;
use uuid::Uuid;

use super::artifact_fs;
use super::launch_source::{self, AttemptDisk};
use super::trusted_paths;

pub(super) const STAGING_ROOT_NAME: &str = ".attempt-metadata";
const TARGET_METADATA_NAME: &str = "metadata.json";
const MAX_METADATA_BYTES: u64 = 1024 * 1024;
const STAGE_TMP_PREFIX: &str = ".stage.";
const DIR_OFLAGS: OFlags = OFlags::RDONLY
    .union(OFlags::DIRECTORY)
    .union(OFlags::NOFOLLOW)
    .union(OFlags::CLOEXEC);
const FILE_OFLAGS: OFlags = OFlags::RDONLY
    .union(OFlags::NOFOLLOW)
    .union(OFlags::CLOEXEC)
    .union(OFlags::NONBLOCK);

/// Filesystem layout and ownership expectations for private staging.
#[derive(Clone, Copy, Debug)]
pub(super) struct StagingLayout<'a> {
    pub(super) stage_parent: &'a Path,
    pub(super) cache_root: &'a Path,
    pub(super) expected_owner: u32,
    pub(super) require_protected_parent: bool,
}

impl StagingLayout<'static> {
    /// Host layout: `.attempt-metadata` sits inside sticky root-owned
    /// `FIRECRACKER_CACHE_DIR`, sibling to `sandboxes/`.
    pub(super) fn host() -> Self {
        Self {
            stage_parent: Path::new(FIRECRACKER_CACHE_DIR),
            cache_root: Path::new(SANDBOX_CACHE_DIR),
            expected_owner: 0,
            require_protected_parent: true,
        }
    }
}

#[cfg(test)]
impl<'a> StagingLayout<'a> {
    pub(super) fn for_test_root(cache_root: &'a Path) -> Self {
        Self {
            stage_parent: cache_root,
            cache_root,
            expected_owner: nix::unistd::geteuid().as_raw(),
            require_protected_parent: false,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum AttemptStagePhase {
    /// Prepared and staged; `CommitAttemptDisk` hasn't authorized exchange yet.
    Staged,
    /// Live VM boot from this clone was proved; exchange + publication authorized.
    CommitAuthorized,
    /// Durably published to `<sandbox>/metadata.json`; retained as a receipt.
    Published,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct StagedAttemptRecord {
    attempt_id: Uuid,
    clone_subvolume_uuid: Uuid,
    phase: AttemptStagePhase,
    metadata: SandboxArtifactMetadata,
}

#[cfg(test)]
mod failpoint {
    use std::cell::Cell;
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub(super) enum FailStep {
        RootDirParentFsync,
        SandboxDirParentFsync,
        Write,
        Fsync,
        Rename,
        DirFsync,
    }
    thread_local! { pub(super) static ACTIVE: Cell<Option<FailStep>> = const { Cell::new(None) }; }
    pub(super) struct FailPointGuard(Option<FailStep>);
    impl FailPointGuard {
        pub(super) fn arm(s: FailStep) -> Self {
            Self(ACTIVE.with(|c| c.replace(Some(s))))
        }
    }
    impl Drop for FailPointGuard {
        fn drop(&mut self) {
            ACTIVE.with(|c| c.set(self.0));
        }
    }
}
#[cfg(test)]
use failpoint::{FailPointGuard, FailStep};

macro_rules! fail_point {
    ($step:ident) => {
        #[cfg(test)]
        if failpoint::ACTIVE.with(|c| c.get() == Some(FailStep::$step)) {
            return Err(unavail("injected crash", format!("{:?}", FailStep::$step)));
        }
    };
}

fn precond_msg(msg: impl Into<String>) -> Status {
    Status::failed_precondition(msg)
}
fn precond(ctx: &str, err: impl std::fmt::Display) -> Status {
    precond_msg(format!("{ctx}: {err}"))
}
fn unavail(ctx: &str, err: impl std::fmt::Display) -> Status {
    Status::unavailable(format!("{ctx}: {err}"))
}
fn mode_bits(bits: u32) -> Mode {
    Mode::from_bits_truncate(bits as _)
}
fn staged_file_name(id: Uuid) -> OsString {
    OsString::from(format!("{id}.json"))
}
fn stat_meta(file: &File, label: &str) -> Result<std::fs::Metadata, Status> {
    file.metadata()
        .map_err(|e| unavail(&format!("stat {label}"), e))
}

pub(super) fn subvolume_uuid(directory: &File) -> Result<Uuid, Status> {
    artifact_fs::btrfs::info(directory)
        .map_err(artifact_fs::error)?
        .1
        .uuid
        .ok_or_else(|| Status::failed_precondition("btrfs subvolume UUID is unavailable"))
}

fn verify_canonical_sandbox_dir(
    cache_root: &Path,
    sandbox_id: &SandboxId,
    pinned: &File,
) -> Result<(), Status> {
    let canonical = trusted_paths::open_directory(&cache_root.join(sandbox_id.to_string()))?;
    let (cur, exp) = (
        stat_meta(&canonical, "canonical sandbox dir")?,
        stat_meta(pinned, "pinned sandbox dir")?,
    );
    if (cur.dev(), cur.ino()) != (exp.dev(), exp.ino()) {
        return Err(precond_msg("sandbox directory changed under pinned handle"));
    }
    verify_same_mount_id(pinned, &canonical)
}

fn verify_protected_parent(parent: &File, expected_owner: u32) -> Result<(), Status> {
    let meta = stat_meta(parent, "staging parent")?;
    if !meta.is_dir() || meta.uid() != expected_owner {
        return Err(precond_msg("staging parent isn't an owned directory"));
    }
    let mode = meta.permissions().mode();
    if (mode & 0o022) != 0 && (mode & 0o1000) == 0 {
        return Err(precond_msg(format!(
            "staging parent mode {:04o} is non-owner writable without sticky bit",
            mode & 0o7777
        )));
    }
    Ok(())
}

fn verify_private_dir(
    dir: &File,
    expected_owner: u32,
    label: &str,
    allow_inherited_setgid: bool,
) -> Result<u32, Status> {
    let meta = stat_meta(dir, label)?;
    let mode = meta.permissions().mode() & 0o7777;
    let mode_ok = mode == 0o700 || (allow_inherited_setgid && mode == 0o2700);
    if !meta.is_dir() || meta.uid() != expected_owner || !mode_ok {
        return Err(precond_msg(format!(
            "{label} isn't an owned private 0700 directory (uid={}, mode={mode:04o})",
            meta.uid()
        )));
    }
    Ok(mode)
}

fn verify_private_regular_file(
    file: &File,
    expected_owner: u32,
    label: &str,
) -> Result<(), Status> {
    let meta = stat_meta(file, label)?;
    let mode = meta.permissions().mode() & 0o7777;
    if !meta.is_file()
        || meta.uid() != expected_owner
        || mode != 0o600
        || meta.nlink() != 1
        || meta.len() > MAX_METADATA_BYTES
    {
        return Err(precond_msg(format!(
            "{label} failed private regular-file checks (uid={}, mode={mode:04o}, nlink={}, len={})",
            meta.uid(),
            meta.nlink(),
            meta.len()
        )));
    }
    Ok(())
}

fn ensure_private_dir(
    parent: &File,
    name: &OsStr,
    owner: u32,
    label: &str,
) -> Result<File, Status> {
    let created = match rfs::mkdirat(parent, name, mode_bits(0o700)) {
        Ok(()) => true,
        Err(Errno::EXIST) => false,
        Err(e) => return Err(unavail(&format!("create {label}"), e)),
    };
    let dir = File::from(
        rfs::openat(parent, name, DIR_OFLAGS, Mode::empty())
            .map_err(|e| precond(&format!("open {label}"), e))?,
    );
    // Reject bind-mounted or cross-device directories before repairing modes or creating children.
    verify_same_mount(parent, &dir)?;
    // On a setgid parent (`03775`), `mkdirat` inherits `02700`; repair without touching tampered dirs.
    let mode = verify_private_dir(&dir, owner, label, true)?;
    if created || mode == 0o2700 {
        if owner == 0 {
            rfs::fchown(&dir, None, Some(rfs::Gid::from_raw(0)))
                .map_err(|e| unavail(&format!("chown {label}"), e))?;
        }
        rfs::fchmod(&dir, mode_bits(0o700)).map_err(|e| unavail(&format!("chmod {label}"), e))?;
    }
    verify_private_dir(&dir, owner, label, false)?;
    #[cfg(test)]
    if name == OsStr::new(STAGING_ROOT_NAME) {
        fail_point!(RootDirParentFsync);
    } else {
        fail_point!(SandboxDirParentFsync);
    }
    parent
        .sync_all()
        .map_err(|e| unavail(&format!("fsync parent of {label}"), e))?;
    Ok(dir)
}

fn open_private_dir_if_exists(
    parent: &File,
    name: &OsStr,
    owner: u32,
    label: &str,
) -> Result<Option<File>, Status> {
    match rfs::openat(parent, name, DIR_OFLAGS, Mode::empty()) {
        Ok(fd) => {
            let dir = File::from(fd);
            verify_same_mount(parent, &dir)?;
            // Accept `02700` on read paths so an interrupted `mkdirat` under `03775` stays readable.
            verify_private_dir(&dir, owner, label, true)?;
            Ok(Some(dir))
        }
        Err(Errno::NOENT) => Ok(None),
        Err(e) => Err(precond(&format!("open {label}"), e)),
    }
}

/// Pre-create and verify the root-only staging directory under `FIRECRACKER_CACHE_DIR`
/// during startup when the host cache directory exists, so peers can't claim the name.
#[cfg(target_os = "linux")]
pub(crate) fn ensure_host_staging_root() -> Result<(), Status> {
    ensure_staging_root_if_parent_exists(StagingLayout::host())
}

fn open_dir_if_exists(path: &Path) -> Result<Option<File>, Status> {
    match trusted_paths::open_directory(path) {
        Ok(dir) => Ok(Some(dir)),
        Err(e) if e.code() == tonic::Code::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

fn open_verified_stage_parent(layout: StagingLayout<'_>) -> Result<Option<File>, Status> {
    if !layout.require_protected_parent {
        return open_dir_if_exists(layout.stage_parent);
    }
    let ancestor_path = layout
        .stage_parent
        .parent()
        .ok_or_else(|| precond_msg("staging parent has no cache ancestor"))?;
    let name = layout
        .stage_parent
        .file_name()
        .ok_or_else(|| precond_msg("staging parent has no directory name"))?;
    let Some(ancestor) = open_dir_if_exists(ancestor_path)? else {
        return Ok(None);
    };
    // Verify `/space/cache` before probing `firecracker/` so a non-sticky ancestor can't hide displacement.
    verify_protected_parent(&ancestor, layout.expected_owner)?;
    let parent = match rfs::openat(&ancestor, name, DIR_OFLAGS, Mode::empty()) {
        Ok(fd) => File::from(fd),
        Err(Errno::NOENT) => return Ok(None),
        Err(e) => return Err(precond("open staging parent", e)),
    };
    verify_same_mount(&ancestor, &parent)?;
    verify_protected_parent(&parent, layout.expected_owner)?;
    Ok(Some(parent))
}

pub(super) fn ensure_staging_root_if_parent_exists(
    layout: StagingLayout<'_>,
) -> Result<(), Status> {
    if let Some(p) = open_verified_stage_parent(layout)? {
        ensure_private_dir(
            &p,
            OsStr::new(STAGING_ROOT_NAME),
            layout.expected_owner,
            "staging root",
        )?;
    }
    Ok(())
}

fn open_or_create_sandbox_stage(
    parent: &File,
    owner: u32,
    sbx: &SandboxId,
) -> Result<File, Status> {
    let root = ensure_private_dir(parent, OsStr::new(STAGING_ROOT_NAME), owner, "staging root")?;
    ensure_private_dir(
        &root,
        OsStr::new(&sbx.to_string()),
        owner,
        "sandbox staging dir",
    )
}

fn open_sandbox_stage_if_exists(
    layout: StagingLayout<'_>,
    sbx: &SandboxId,
) -> Result<Option<File>, Status> {
    let owner = layout.expected_owner;
    let Some(p) = open_verified_stage_parent(layout)? else {
        return Ok(None);
    };
    let root_name = OsStr::new(STAGING_ROOT_NAME);
    let Some(root) = open_private_dir_if_exists(&p, root_name, owner, "staging root")? else {
        return Ok(None);
    };
    open_private_dir_if_exists(
        &root,
        OsStr::new(&sbx.to_string()),
        owner,
        "sandbox staging dir",
    )
}

fn open_staged_file_if_exists(
    sandbox_stage: &File,
    file_name: &OsStr,
    owner: u32,
) -> Result<Option<File>, Status> {
    match rfs::openat(sandbox_stage, file_name, FILE_OFLAGS, Mode::empty()) {
        Ok(fd) => {
            let file = File::from(fd);
            // Reject a file-level bind mount over the staged record.
            verify_same_mount(sandbox_stage, &file)?;
            verify_private_regular_file(&file, owner, "staged attempt metadata")?;
            Ok(Some(file))
        }
        Err(Errno::NOENT) => Ok(None),
        Err(e) => Err(precond("open staged attempt metadata", e)),
    }
}

fn read_and_validate_record(
    file: File,
    expected_sandbox: &SandboxId,
    expected_attempt: Uuid,
) -> Result<StagedAttemptRecord, Status> {
    let mut raw = Vec::new();
    file.take(MAX_METADATA_BYTES + 1)
        .read_to_end(&mut raw)
        .map_err(|e| unavail("read staged attempt metadata", e))?;
    if raw.len() as u64 > MAX_METADATA_BYTES {
        return Err(precond_msg("staged attempt metadata exceeds size limit"));
    }
    let record: StagedAttemptRecord =
        serde_json::from_slice(&raw).map_err(|e| precond("invalid staged attempt metadata", e))?;
    if record.attempt_id != expected_attempt || &record.metadata.sandbox_id != expected_sandbox {
        return Err(precond_msg(
            "staged attempt metadata disagrees with target sandbox or attempt",
        ));
    }
    Ok(record)
}

fn unlink_ignore_enoent(dir: &File, name: &OsStr) -> Result<bool, Status> {
    match rfs::unlinkat(dir, name, AtFlags::empty()) {
        Ok(()) => Ok(true),
        Err(Errno::NOENT) => Ok(false),
        Err(e) => Err(unavail("unlink staged attempt entry", e)),
    }
}

fn sweep_attempt_temps(dir: &File, attempt_id: Uuid) -> Result<(), Status> {
    let prefix = format!("{STAGE_TMP_PREFIX}{attempt_id}.");
    let mut removed = false;
    for name in artifact_fs::entries(dir)? {
        let is_match = name
            .to_str()
            .is_some_and(|s| s.ends_with(".tmp") && s.starts_with(&prefix));
        if is_match && unlink_ignore_enoent(dir, &name)? {
            removed = true;
        }
    }
    if removed {
        dir.sync_all()
            .map_err(|e| unavail("fsync directory after temp sweep", e))?;
    }
    Ok(())
}

fn check_serialized_size(bytes: &[u8], label: &str) -> Result<(), Status> {
    if bytes.len() as u64 > MAX_METADATA_BYTES {
        return Err(Status::invalid_argument(format!(
            "{label} exceeds {MAX_METADATA_BYTES} byte limit ({} bytes)",
            bytes.len()
        )));
    }
    Ok(())
}

fn serialize_staged_record(record: &StagedAttemptRecord) -> Result<Vec<u8>, Status> {
    let bytes = serde_json::to_vec_pretty(record)
        .map_err(|e| Status::internal(format!("serialize staged attempt metadata: {e}")))?;
    check_serialized_size(&bytes, "staged attempt metadata")?;
    Ok(bytes)
}

fn write_staged_record(sandbox_stage: &File, record: &StagedAttemptRecord) -> Result<(), Status> {
    let bytes = serialize_staged_record(record)?;
    let final_name = staged_file_name(record.attempt_id);
    let temp_name = OsString::from(format!(
        "{STAGE_TMP_PREFIX}{}.{}.tmp",
        record.attempt_id,
        Uuid::now_v7()
    ));
    let mut file = File::from(
        rfs::openat(
            sandbox_stage,
            &temp_name,
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            mode_bits(0o600),
        )
        .map_err(|e| unavail("create atomic metadata temp file", e))?,
    );
    let res: Result<(), Status> = (|| {
        fail_point!(Write);
        file.write_all(&bytes)
            .map_err(|e| unavail("write metadata temp file", e))?;
        rfs::fchmod(&file, mode_bits(0o600))
            .map_err(|e| unavail("fchmod metadata temp file", e))?;
        fail_point!(Fsync);
        file.sync_all()
            .map_err(|e| unavail("fsync metadata temp file", e))?;
        drop(file);
        fail_point!(Rename);
        rfs::renameat(sandbox_stage, &temp_name, sandbox_stage, &final_name)
            .map_err(|e| unavail("rename metadata file into place", e))?;
        fail_point!(DirFsync);
        sandbox_stage
            .sync_all()
            .map_err(|e| unavail("fsync metadata parent directory", e))?;
        Ok(())
    })();
    if res.is_err()
        && let Err(error) = unlink_ignore_enoent(sandbox_stage, &temp_name)
    {
        tracing::warn!(tmp = %temp_name.to_string_lossy(), %error, "remove temp attempt metadata");
    }
    res
}

pub(super) fn verify_same_mount_id(lhs: &File, rhs: &File) -> Result<(), Status> {
    #[cfg(target_os = "linux")]
    {
        use std::os::fd::AsRawFd;
        let mount_id = |fd: &File, label| {
            let fdinfo = std::fs::read_to_string(format!("/proc/self/fdinfo/{}", fd.as_raw_fd()))
                .map_err(|e| unavail(&format!("read fdinfo for {label}"), e))?;
            pplx_space_procfs::fdinfo::parse_fdinfo_mount_id(&fdinfo)
                .ok_or_else(|| unavail(&format!("parse mount id for {label}"), "missing mnt_id"))
        };
        if mount_id(lhs, "pinned handle")? != mount_id(rhs, "target handle")? {
            return Err(precond_msg("pinned handles aren't on the same mount"));
        }
    }
    #[cfg(not(target_os = "linux"))]
    let _ = (lhs, rhs);
    Ok(())
}

pub(super) fn verify_same_mount(lhs: &File, rhs: &File) -> Result<(), Status> {
    if stat_meta(lhs, "pinned handle")?.dev() != stat_meta(rhs, "target handle")?.dev() {
        return Err(precond_msg("pinned handles aren't on the same filesystem"));
    }
    verify_same_mount_id(lhs, rhs)
}

fn verify_mutable_inode(fd: &File, label: &str) -> Result<(), Status> {
    #[cfg(target_os = "linux")]
    match rfs::ioctl_getflags(fd) {
        Ok(f) if f.intersects(rfs::IFlags::IMMUTABLE | rfs::IFlags::APPEND) => {
            return Err(precond(label, "immutable or append-only inode flags"));
        }
        Ok(_) | Err(Errno::NOTTY | Errno::OPNOTSUPP | Errno::NOSYS) => {}
        Err(e) => return Err(precond(&format!("read inode flags for {label}"), e)),
    }
    #[cfg(not(target_os = "linux"))]
    let _ = (fd, label);
    Ok(())
}

fn verify_publish_target_replaceable(sandbox_dir: &File) -> Result<(), Status> {
    verify_mutable_inode(sandbox_dir, "sandbox directory")?;
    let file = match rfs::openat(
        sandbox_dir,
        TARGET_METADATA_NAME,
        FILE_OFLAGS,
        Mode::empty(),
    ) {
        Ok(fd) => File::from(fd),
        Err(Errno::NOENT) => return Ok(()),
        Err(e) => return Err(precond("inspect sandbox metadata.json target", e)),
    };
    if !stat_meta(&file, "metadata target")?.is_file() {
        return Err(precond_msg("sandbox metadata.json isn't a regular file"));
    }
    verify_same_mount(sandbox_dir, &file)?;
    verify_mutable_inode(&file, "sandbox metadata.json")
}

/// Stage metadata for a restore attempt privately without touching `metadata.json`.
/// Callers must hold per-sandbox lifecycle serialization.
#[cfg_attr(
    test,
    expect(dead_code, reason = "wired into attempt RPCs in follow-up")
)]
pub(super) fn stage(
    disk: &AttemptDisk,
    sandbox: &File,
    clone: &File,
    metadata: &SandboxArtifactMetadata,
) -> Result<(), Status> {
    stage_in(
        StagingLayout::host(),
        sandbox,
        disk,
        subvolume_uuid(clone)?,
        metadata,
    )
}

/// Stage attempt metadata under `layout`. Callers must serialize per-sandbox
/// staging calls.
pub(super) fn stage_in(
    layout: StagingLayout<'_>,
    sandbox_dir: &File,
    disk: &AttemptDisk,
    clone_subvolume_uuid: Uuid,
    metadata: &SandboxArtifactMetadata,
) -> Result<(), Status> {
    if metadata.sandbox_id != *disk.sandbox_id() {
        return Err(Status::invalid_argument("metadata sandbox_id mismatch"));
    }
    GuestProfile::resolve(&metadata.execution, metadata.guest_image())
        .map_err(|e| Status::failed_precondition(e.to_string()))?;
    let record = StagedAttemptRecord {
        attempt_id: disk.attempt_id(),
        clone_subvolume_uuid,
        phase: AttemptStagePhase::Staged,
        metadata: metadata.clone(),
    };
    // Check serialized sizes upfront for the longest phase (`commit_authorized`)
    // and published `metadata.json`.
    serialize_staged_record(&StagedAttemptRecord {
        phase: AttemptStagePhase::CommitAuthorized,
        ..record.clone()
    })?;
    let public_bytes = serde_json::to_vec_pretty(metadata)
        .map_err(|e| Status::internal(format!("serialize published metadata: {e}")))?;
    check_serialized_size(&public_bytes, "published sandbox metadata")?;

    verify_canonical_sandbox_dir(layout.cache_root, disk.sandbox_id(), sandbox_dir)?;

    let parent = open_verified_stage_parent(layout)?
        .ok_or_else(|| Status::not_found("attempt metadata staging parent is absent"))?;
    // Verify mount compatibility before creating staging dirs or admitting launch.
    verify_same_mount(&parent, sandbox_dir)?;

    let stage_dir =
        open_or_create_sandbox_stage(&parent, layout.expected_owner, disk.sandbox_id())?;
    verify_same_mount(&stage_dir, sandbox_dir)?;

    let file_name = staged_file_name(disk.attempt_id());
    if let Some(existing) =
        open_staged_file_if_exists(&stage_dir, &file_name, layout.expected_owner)?
    {
        if read_and_validate_record(existing, disk.sandbox_id(), disk.attempt_id())? == record {
            stage_dir
                .sync_all()
                .map_err(|e| unavail("fsync sandbox staging dir on retry", e))?;
            return sweep_attempt_temps(&stage_dir, disk.attempt_id());
        }
        return Err(precond_msg(format!(
            "attempt {} already has conflicting staged metadata",
            disk.attempt_id()
        )));
    }
    sweep_attempt_temps(&stage_dir, disk.attempt_id())?;
    write_staged_record(&stage_dir, &record)?;
    sweep_attempt_temps(&stage_dir, disk.attempt_id())
}

#[cfg_attr(
    all(test, not(target_os = "linux")),
    expect(
        dead_code,
        reason = "only exercised by Linux-gated btrfs tests; RPC callers arrive in follow-up"
    )
)]
fn open_verified_clone_and_rootfs(
    sandbox_dir: &File,
    disk: &AttemptDisk,
) -> Result<(File, File), Status> {
    let (snapshots, instance, clone, rootfs) =
        launch_source::open_pinned_clone_and_rootfs_in(sandbox_dir, disk)?;
    // Confirm exchange participants and the returned rootfs are mutable (no immutable
    // or append-only flags); mount identity was checked on the pinned and reopened FDs.
    for (fd, label) in [
        (&snapshots, "sandbox snapshots dir"),
        (&instance, "sandbox instance dir"),
        (&clone, "attempt clone dir"),
        (&rootfs, "attempt disk rootfs"),
    ] {
        verify_mutable_inode(fd, label)?;
    }
    Ok((clone, rootfs))
}

#[cfg_attr(
    all(test, not(target_os = "linux")),
    expect(
        dead_code,
        reason = "only exercised by Linux-gated btrfs tests; RPC callers arrive in follow-up"
    )
)]
pub(super) fn verify_for_launch_with_clone(
    layout: StagingLayout<'_>,
    sandbox_dir: &File,
    disk: &AttemptDisk,
    expected_execution: &ExecutionMetadata,
) -> Result<(GuestProfile, File), Status> {
    let (clone, rootfs) = open_verified_clone_and_rootfs(sandbox_dir, disk)?;
    let uuid = subvolume_uuid(&clone)?;
    let profile = verify_for_launch_in(layout, sandbox_dir, disk, uuid, expected_execution)?;
    Ok((profile, rootfs))
}

/// Verify privately staged metadata against the pending clone, pinned sandbox
/// mount, and launch execution before touching the jail.
#[cfg_attr(
    test,
    expect(dead_code, reason = "wired into attempt RPCs in follow-up")
)]
pub(super) fn verify_for_launch(
    disk: &AttemptDisk,
    expected_execution: &ExecutionMetadata,
) -> Result<(GuestProfile, File), Status> {
    let sandbox = trusted_paths::open_directory(disk.sandbox_dir().as_ref())?;
    verify_for_launch_with_clone(StagingLayout::host(), &sandbox, disk, expected_execution)
}

pub(super) fn verify_for_launch_in(
    layout: StagingLayout<'_>,
    sandbox_dir: &File,
    disk: &AttemptDisk,
    clone_subvolume_uuid: Uuid,
    expected_execution: &ExecutionMetadata,
) -> Result<GuestProfile, Status> {
    let missing = || precond("staged attempt metadata is absent", disk.attempt_id());
    verify_canonical_sandbox_dir(layout.cache_root, disk.sandbox_id(), sandbox_dir)?;
    let stage = open_sandbox_stage_if_exists(layout, disk.sandbox_id())?.ok_or_else(missing)?;
    // Re-check mount compatibility and mutability of staging dir, record, and metadata.json.
    verify_same_mount(&stage, sandbox_dir)?;
    verify_mutable_inode(&stage, "attempt metadata sandbox staging dir")?;
    verify_publish_target_replaceable(sandbox_dir)?;
    let name = staged_file_name(disk.attempt_id());
    let file =
        open_staged_file_if_exists(&stage, &name, layout.expected_owner)?.ok_or_else(missing)?;
    verify_mutable_inode(&file, "staged attempt metadata record")?;
    // Confirm the directory entry's rename is durable before trusting it for launch.
    fail_point!(DirFsync);
    stage
        .sync_all()
        .map_err(|e| unavail("fsync sandbox staging dir before launch", e))?;
    let record = read_and_validate_record(file, disk.sandbox_id(), disk.attempt_id())?;
    if record.clone_subvolume_uuid != clone_subvolume_uuid {
        return Err(precond("clone subvolume mismatch", disk.attempt_id()));
    }
    if record.phase != AttemptStagePhase::Staged {
        return Err(precond("attempt metadata isn't staged", disk.attempt_id()));
    }
    if &record.metadata.execution != expected_execution {
        return Err(precond_msg(
            "launch execution disagrees with staged metadata",
        ));
    }
    GuestProfile::resolve(&record.metadata.execution, record.metadata.guest_image())
        .map_err(|e| precond_msg(e.to_string()))
}

/// Read the phase and pinned clone subvolume UUID of a staged attempt record if
/// present; returns `Ok(None)` only on genuine absence.
pub(super) fn inspect_record_phase_in(
    layout: StagingLayout<'_>,
    disk: &AttemptDisk,
) -> Result<Option<(AttemptStagePhase, Uuid)>, Status> {
    let Some(stage) = open_sandbox_stage_if_exists(layout, disk.sandbox_id())? else {
        return Ok(None);
    };
    let name = staged_file_name(disk.attempt_id());
    let Some(file) = open_staged_file_if_exists(&stage, &name, layout.expected_owner)? else {
        return Ok(None);
    };
    let record = read_and_validate_record(file, disk.sandbox_id(), disk.attempt_id())?;
    Ok(Some((record.phase, record.clone_subvolume_uuid)))
}

#[cfg(test)]
mod tests;
