#![cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "store primitives wired into attempt lifecycle RPCs in follow-up"
    )
)]

//! Private root-only staging store for restore-attempt sandbox metadata
//! (`metadata.json`).
//!
//! Ordinary prepares keep writing `metadata.json` directly in the sandbox cache
//! dir. Restore-attempt prepares stage a private [`StagedAttemptRecord`] bound
//! to `(sandbox_id, attempt_id, clone_subvolume_uuid)` under
//! `<FIRECRACKER_CACHE_DIR>/.attempt-metadata/<sandbox_id>/<attempt_id>.json`
//! (mode `0700` dirs, `0600` file, root-owned, under the sticky root-owned
//! parent on the same filesystem and mount as `SANDBOX_CACHE_DIR`).
//!
//! Atomic publication, post-exchange recovery, and unpublished-commit fencing
//! build on this store in a follow-up change.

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
use rustix::fs::{AtFlags, Mode, OFlags};
use serde::{Deserialize, Serialize};
use tonic::Status;
use uuid::Uuid;

use super::artifact_fs;
use super::launch_source::{self, AttemptDisk};
use super::trusted_paths;

pub(super) const STAGING_ROOT_NAME: &str = ".attempt-metadata";
const MAX_METADATA_BYTES: u64 = 1024 * 1024;
const STAGE_TMP_PREFIX: &str = ".stage.";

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
        let uid = nix::unistd::geteuid().as_raw();
        Self {
            stage_parent: cache_root,
            cache_root,
            expected_owner: uid,
            require_protected_parent: false,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum AttemptStagePhase {
    /// Prepared and staged; `CommitAttemptDisk` hasn't yet proved the VM
    /// booted from this clone.
    Staged,
    /// `CommitAttemptDisk` proved the live VM booted from this exact clone
    /// subvolume and authorized subvolume exchange + publication.
    CommitAuthorized,
    /// Metadata was durably published to `<sandbox>/metadata.json` after
    /// exchange and re-verification; retained as a root-only completion receipt.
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
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum FailStep {
    ParentDirFsync,
    Write,
    Fsync,
    Rename,
    DirFsync,
}

#[cfg(test)]
std::thread_local! {
    static ACTIVE_FAIL_POINT: std::cell::Cell<Option<FailStep>> = const { std::cell::Cell::new(None) };
}

#[cfg(test)]
pub(super) struct FailPointGuard(Option<FailStep>);

#[cfg(test)]
impl FailPointGuard {
    pub(super) fn arm(step: FailStep) -> Self {
        Self(ACTIVE_FAIL_POINT.with(|c| c.replace(Some(step))))
    }
}

#[cfg(test)]
impl Drop for FailPointGuard {
    fn drop(&mut self) {
        ACTIVE_FAIL_POINT.with(|c| c.set(self.0));
    }
}

#[cfg(test)]
fn check_fail_point(step: FailStep) -> Result<(), Status> {
    if ACTIVE_FAIL_POINT.with(|c| c.get() == Some(step)) {
        return Err(Status::unavailable(format!("injected crash at {step:?}")));
    }
    Ok(())
}

#[cfg(not(test))]
#[inline]
fn check_fail_point(_step: ()) -> Result<(), Status> {
    Ok(())
}

macro_rules! fail_point {
    ($step:ident) => {{
        #[cfg(test)]
        check_fail_point(FailStep::$step)?;
        #[cfg(not(test))]
        check_fail_point(())?;
    }};
}

fn precond(ctx: &str, err: impl std::fmt::Display) -> Status {
    Status::failed_precondition(format!("{ctx}: {err}"))
}

fn unavail(ctx: &str, err: impl std::fmt::Display) -> Status {
    Status::unavailable(format!("{ctx}: {err}"))
}

fn mode_bits(bits: u32) -> Mode {
    Mode::from_bits_truncate(bits as _)
}

fn staged_file_name(attempt_id: Uuid) -> OsString {
    OsString::from(format!("{attempt_id}.json"))
}

fn temp_file_name(prefix: &str, attempt_id: Uuid) -> OsString {
    OsString::from(format!("{prefix}{attempt_id}.{}.tmp", Uuid::now_v7()))
}

fn is_temp_for_attempt(name: &OsStr, attempt_id: Uuid) -> bool {
    name.to_str().is_some_and(|text| {
        text.ends_with(".tmp") && text.starts_with(&format!("{STAGE_TMP_PREFIX}{attempt_id}."))
    })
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
    let current = trusted_paths::open_directory(&cache_root.join(sandbox_id.to_string()))?
        .metadata()
        .map_err(|e| precond("stat canonical sandbox dir", e))?;
    let expected = pinned
        .metadata()
        .map_err(|e| precond("stat pinned sandbox dir", e))?;
    if (current.dev(), current.ino()) != (expected.dev(), expected.ino()) {
        return Err(Status::failed_precondition(
            "sandbox directory changed under pinned handle",
        ));
    }
    Ok(())
}

fn verify_protected_parent(parent: &File, expected_owner: u32) -> Result<(), Status> {
    let meta = parent
        .metadata()
        .map_err(|e| unavail("stat staging parent", e))?;
    if !meta.is_dir() || meta.uid() != expected_owner {
        return Err(Status::failed_precondition(
            "staging parent isn't an owned directory",
        ));
    }
    let mode = meta.permissions().mode();
    if (mode & 0o022) != 0 && (mode & 0o1000) == 0 {
        return Err(Status::failed_precondition(format!(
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
    let meta = dir
        .metadata()
        .map_err(|e| unavail(&format!("stat {label}"), e))?;
    let mode = meta.permissions().mode() & 0o7777;
    let mode_ok = mode == 0o700 || (allow_inherited_setgid && mode == 0o2700);
    if !meta.is_dir() || meta.uid() != expected_owner || !mode_ok {
        return Err(Status::failed_precondition(format!(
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
    let meta = file
        .metadata()
        .map_err(|e| unavail(&format!("stat {label}"), e))?;
    let mode = meta.permissions().mode() & 0o7777;
    if !meta.is_file()
        || meta.uid() != expected_owner
        || mode != 0o600
        || meta.nlink() != 1
        || meta.len() > MAX_METADATA_BYTES
    {
        return Err(Status::failed_precondition(format!(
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
    let created = match rustix::fs::mkdirat(parent, name, mode_bits(0o700)) {
        Ok(()) => true,
        Err(rustix::io::Errno::EXIST) => false,
        Err(e) => return Err(unavail(&format!("create {label}"), e)),
    };
    let dir = File::from(
        rustix::fs::openat(
            parent,
            name,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map_err(|e| precond(&format!("open {label}"), e))?,
    );
    // Reject bind-mounted or cross-device directories before inspecting or
    // repairing permissions, and before creating child directories beneath them.
    verify_same_mount(parent, &dir)?;
    // Validate owner and zero group/other bits before any mutation.
    // On a setgid parent (`03775 root:space-cache-rw`), `mkdirat` inherits
    // `02700`; if an earlier process crashed before `fchmod`, repair it here
    // without touching tampered `0755`/`0770`/`02770` directories.
    let mode = verify_private_dir(&dir, owner, label, true)?;
    if created || mode == 0o2700 {
        if owner == 0 {
            rustix::fs::fchown(&dir, None, Some(rustix::fs::Gid::from_raw(0)))
                .map_err(|e| unavail(&format!("chown {label}"), e))?;
        }
        rustix::fs::fchmod(&dir, mode_bits(0o700))
            .map_err(|e| unavail(&format!("chmod {label}"), e))?;
    }
    verify_private_dir(&dir, owner, label, false)?;
    fail_point!(ParentDirFsync);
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
    match rustix::fs::openat(
        parent,
        name,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    ) {
        Ok(fd) => {
            let dir = File::from(fd);
            verify_same_mount(parent, &dir)?;
            // Accept `02700` (zero group/other bits) on read paths so an
            // interrupted `mkdirat` under a `03775` parent can't brick
            // unrelated sandboxes before the next write strips setgid.
            verify_private_dir(&dir, owner, label, true)?;
            Ok(Some(dir))
        }
        Err(rustix::io::Errno::NOENT) => Ok(None),
        Err(e) => Err(precond(&format!("open {label}"), e)),
    }
}

#[derive(Debug)]
struct StageDir {
    sandbox_stage: File,
}

/// Pre-create and verify the root-only staging directory under
/// `FIRECRACKER_CACHE_DIR` during node-manager startup when the host cache
/// directory is present, so cache peers can't claim the absent name.
#[cfg(target_os = "linux")]
pub(crate) fn ensure_host_staging_root() -> Result<(), Status> {
    ensure_staging_root_if_parent_exists(StagingLayout::host())
}

pub(super) fn ensure_staging_root_if_parent_exists(
    layout: StagingLayout<'_>,
) -> Result<(), Status> {
    let parent = match trusted_paths::open_directory(layout.stage_parent) {
        Ok(dir) => dir,
        Err(e) if e.code() == tonic::Code::NotFound => return Ok(()),
        Err(e) => return Err(e),
    };
    if layout.require_protected_parent {
        verify_protected_parent(&parent, layout.expected_owner)?;
    }
    let _ = ensure_private_dir(
        &parent,
        OsStr::new(STAGING_ROOT_NAME),
        layout.expected_owner,
        "attempt metadata staging root",
    )?;
    Ok(())
}

impl StageDir {
    fn open_or_create_in_parent(
        parent: &File,
        layout: StagingLayout<'_>,
        sandbox_id: &SandboxId,
    ) -> Result<Self, Status> {
        let sandbox_name = sandbox_id.to_string();
        let stage_root = ensure_private_dir(
            parent,
            OsStr::new(STAGING_ROOT_NAME),
            layout.expected_owner,
            "attempt metadata staging root",
        )?;
        let sandbox_stage = ensure_private_dir(
            &stage_root,
            OsStr::new(&sandbox_name),
            layout.expected_owner,
            "sandbox attempt staging dir",
        )?;
        Ok(Self { sandbox_stage })
    }

    fn open_if_exists(
        layout: StagingLayout<'_>,
        sandbox_id: &SandboxId,
    ) -> Result<Option<Self>, Status> {
        let sandbox_name = sandbox_id.to_string();
        let parent = match trusted_paths::open_directory(layout.stage_parent) {
            Ok(dir) => dir,
            Err(e) if e.code() == tonic::Code::NotFound => return Ok(None),
            Err(e) => return Err(e),
        };
        if layout.require_protected_parent {
            verify_protected_parent(&parent, layout.expected_owner)?;
        }
        let Some(stage_root) = open_private_dir_if_exists(
            &parent,
            OsStr::new(STAGING_ROOT_NAME),
            layout.expected_owner,
            "attempt metadata staging root",
        )?
        else {
            return Ok(None);
        };
        let Some(sandbox_stage) = open_private_dir_if_exists(
            &stage_root,
            OsStr::new(&sandbox_name),
            layout.expected_owner,
            "sandbox attempt staging dir",
        )?
        else {
            return Ok(None);
        };
        Ok(Some(Self { sandbox_stage }))
    }
}

fn open_staged_file_if_exists(
    sandbox_stage: &File,
    file_name: &OsStr,
    owner: u32,
) -> Result<Option<File>, Status> {
    match rustix::fs::openat(
        sandbox_stage,
        file_name,
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK,
        Mode::empty(),
    ) {
        Ok(fd) => {
            let file = File::from(fd);
            // Reject a file-level bind mount over the staged record so launch
            // verification never trusts an unpersisted mount over `sandbox_stage`.
            verify_same_mount(sandbox_stage, &file)?;
            verify_private_regular_file(&file, owner, "staged attempt metadata")?;
            Ok(Some(file))
        }
        Err(rustix::io::Errno::NOENT) => Ok(None),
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
        return Err(Status::failed_precondition(
            "staged attempt metadata exceeds size limit",
        ));
    }
    let record: StagedAttemptRecord = serde_json::from_slice(&raw).map_err(|e| {
        Status::failed_precondition(format!("invalid staged attempt metadata: {e}"))
    })?;
    if record.attempt_id != expected_attempt || &record.metadata.sandbox_id != expected_sandbox {
        return Err(Status::failed_precondition(
            "staged attempt metadata disagrees with target sandbox or attempt",
        ));
    }
    Ok(record)
}

fn unlink_ignore_enoent(dir: &File, name: &OsStr, flags: AtFlags) -> Result<bool, Status> {
    match rustix::fs::unlinkat(dir, name, flags) {
        Ok(()) => Ok(true),
        Err(rustix::io::Errno::NOENT) => Ok(false),
        Err(e) => Err(unavail("unlink staged attempt entry", e)),
    }
}

fn sweep_attempt_temps(dir: &File, attempt_id: Uuid) -> Result<(), Status> {
    let mut removed = false;
    for name in artifact_fs::entries(dir)? {
        if is_temp_for_attempt(&name, attempt_id)
            && unlink_ignore_enoent(dir, &name, AtFlags::empty())?
        {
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
    let temp_name = temp_file_name(STAGE_TMP_PREFIX, record.attempt_id);
    let mut file = File::from(
        rustix::fs::openat(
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
        rustix::fs::fchmod(&file, mode_bits(0o600))
            .map_err(|e| unavail("fchmod metadata temp file", e))?;
        fail_point!(Fsync);
        file.sync_all()
            .map_err(|e| unavail("fsync metadata temp file", e))?;
        drop(file);
        fail_point!(Rename);
        rustix::fs::renameat(sandbox_stage, &temp_name, sandbox_stage, &final_name)
            .map_err(|e| unavail("rename metadata file into place", e))?;
        fail_point!(DirFsync);
        sandbox_stage
            .sync_all()
            .map_err(|e| unavail("fsync metadata parent directory", e))?;
        Ok(())
    })();
    if res.is_err() {
        let _ = rustix::fs::unlinkat(sandbox_stage, &temp_name, AtFlags::empty());
    }
    res
}

#[cfg(target_os = "linux")]
fn fd_mount_id(fd: &File, label: &str) -> Result<u64, Status> {
    use std::os::fd::AsRawFd;
    let fdinfo = std::fs::read_to_string(format!("/proc/self/fdinfo/{}", fd.as_raw_fd()))
        .map_err(|e| unavail(&format!("read fdinfo for {label}"), e))?;
    pplx_space_procfs::fdinfo::parse_fdinfo_mount_id(&fdinfo)
        .ok_or_else(|| unavail(&format!("parse mount id for {label}"), "missing mnt_id"))
}

fn verify_same_mount(lhs: &File, rhs: &File) -> Result<(), Status> {
    let l_dev = lhs
        .metadata()
        .map_err(|e| unavail("stat pinned handle", e))?
        .dev();
    let r_dev = rhs
        .metadata()
        .map_err(|e| unavail("stat target handle", e))?
        .dev();
    if l_dev != r_dev {
        return Err(Status::failed_precondition(
            "pinned handles aren't on the same filesystem",
        ));
    }
    #[cfg(target_os = "linux")]
    {
        let l_mnt = fd_mount_id(lhs, "pinned handle")?;
        let r_mnt = fd_mount_id(rhs, "target handle")?;
        if l_mnt != r_mnt {
            return Err(Status::failed_precondition(
                "pinned handles aren't on the same mount",
            ));
        }
    }
    Ok(())
}

/// Stage metadata for a restore attempt privately without touching `metadata.json`.
///
/// Callers must hold per-sandbox lifecycle serialization: the idempotent absence
/// check, replacing rename, and attempt temp sweep aren't safe under concurrent
/// writes for the same sandbox.
#[cfg_attr(
    test,
    expect(dead_code, reason = "production wrapper wired into RPCs in follow-up")
)]
pub(super) fn stage(
    disk: &AttemptDisk,
    pinned_sandbox: &File,
    pinned_clone: &File,
    metadata: &SandboxArtifactMetadata,
) -> Result<(), Status> {
    stage_in(
        StagingLayout::host(),
        pinned_sandbox,
        disk,
        subvolume_uuid(pinned_clone)?,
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
        return Err(Status::invalid_argument(
            "attempt metadata sandbox_id doesn't match target sandbox",
        ));
    }
    GuestProfile::resolve(&metadata.execution, metadata.guest_image())
        .map_err(|e| Status::failed_precondition(e.to_string()))?;
    let record = StagedAttemptRecord {
        attempt_id: disk.attempt_id(),
        clone_subvolume_uuid,
        phase: AttemptStagePhase::Staged,
        metadata: metadata.clone(),
    };
    // Verify serialized size upfront for both the longest staged phase
    // (`commit_authorized`) and the published `metadata.json` payload so a
    // staged record can't become unreadable during launch, commit, or discard.
    let commit_authorized_record = StagedAttemptRecord {
        phase: AttemptStagePhase::CommitAuthorized,
        ..record.clone()
    };
    serialize_staged_record(&commit_authorized_record)?;
    let public_bytes = serde_json::to_vec_pretty(metadata)
        .map_err(|e| Status::internal(format!("serialize published sandbox metadata: {e}")))?;
    check_serialized_size(&public_bytes, "published sandbox metadata")?;

    verify_canonical_sandbox_dir(layout.cache_root, disk.sandbox_id(), sandbox_dir)?;

    let parent = trusted_paths::open_directory(layout.stage_parent)?;
    if layout.require_protected_parent {
        verify_protected_parent(&parent, layout.expected_owner)?;
    }
    // Verify mount compatibility before creating staging directories or
    // admitting a launch that can't later rename into `<sandbox>/metadata.json`.
    verify_same_mount(&parent, sandbox_dir)?;

    let stage = StageDir::open_or_create_in_parent(&parent, layout, disk.sandbox_id())?;
    verify_same_mount(&stage.sandbox_stage, sandbox_dir)?;

    let file_name = staged_file_name(disk.attempt_id());
    if let Some(existing) =
        open_staged_file_if_exists(&stage.sandbox_stage, &file_name, layout.expected_owner)?
    {
        if read_and_validate_record(existing, disk.sandbox_id(), disk.attempt_id())? == record {
            stage
                .sandbox_stage
                .sync_all()
                .map_err(|e| unavail("fsync sandbox staging dir on retry", e))?;
            return sweep_attempt_temps(&stage.sandbox_stage, disk.attempt_id());
        }
        return Err(Status::failed_precondition(format!(
            "attempt {} already has conflicting staged metadata",
            disk.attempt_id()
        )));
    }
    sweep_attempt_temps(&stage.sandbox_stage, disk.attempt_id())?;
    write_staged_record(&stage.sandbox_stage, &record)?;
    sweep_attempt_temps(&stage.sandbox_stage, disk.attempt_id())
}

#[cfg_attr(all(test, not(target_os = "linux")), allow(dead_code))]
fn open_verified_clone_and_rootfs(
    sandbox_dir: &File,
    disk: &AttemptDisk,
) -> Result<(File, File), Status> {
    let (clone, rootfs) = launch_source::open_pinned_clone_and_rootfs_in(sandbox_dir, disk)?;
    // Confirm `rootfs.ext4` belongs to `clone`'s btrfs subvolume and mount so
    // a file-level bind of `instance/rootfs.ext4` can't divert launch writes.
    verify_same_mount(&clone, &rootfs)?;
    Ok((clone, rootfs))
}

/// Verify privately staged metadata against the pending clone, pinned sandbox
/// mount, and launch execution before touching the jail, returning both the
/// resolved guest profile and `rootfs.ext4` opened through that exact pinned
/// clone directory.
#[cfg_attr(
    test,
    expect(dead_code, reason = "production wrapper wired into RPCs in follow-up")
)]
pub(super) fn verify_for_launch(
    disk: &AttemptDisk,
    expected_execution: &ExecutionMetadata,
) -> Result<(GuestProfile, File), Status> {
    let sandbox = trusted_paths::open_directory(disk.sandbox_dir().as_ref())?;
    let (clone, rootfs) = open_verified_clone_and_rootfs(&sandbox, disk)?;
    let profile = verify_for_launch_in(
        StagingLayout::host(),
        &sandbox,
        disk,
        subvolume_uuid(&clone)?,
        expected_execution,
    )?;
    Ok((profile, rootfs))
}

fn missing_stage_err(attempt_id: Uuid) -> Status {
    Status::failed_precondition(format!(
        "staged metadata for attempt {attempt_id} is absent"
    ))
}

pub(super) fn verify_for_launch_in(
    layout: StagingLayout<'_>,
    sandbox_dir: &File,
    disk: &AttemptDisk,
    clone_subvolume_uuid: Uuid,
    expected_execution: &ExecutionMetadata,
) -> Result<GuestProfile, Status> {
    verify_canonical_sandbox_dir(layout.cache_root, disk.sandbox_id(), sandbox_dir)?;
    let stage = StageDir::open_if_exists(layout, disk.sandbox_id())?
        .ok_or_else(|| missing_stage_err(disk.attempt_id()))?;
    // Re-check mount compatibility before launching the VM so a separate bind
    // mount introduced after staging can't admit a clone that can't publish.
    verify_same_mount(&stage.sandbox_stage, sandbox_dir)?;
    let file = open_staged_file_if_exists(
        &stage.sandbox_stage,
        &staged_file_name(disk.attempt_id()),
        layout.expected_owner,
    )?
    .ok_or_else(|| missing_stage_err(disk.attempt_id()))?;
    // Confirm the directory entry's rename is durable before trusting it for
    // launch: a crash between `renameat` and directory fsync leaves the file
    // visible here without guaranteeing it survives a host reboot.
    fail_point!(DirFsync);
    stage
        .sandbox_stage
        .sync_all()
        .map_err(|e| unavail("fsync sandbox staging dir before launch", e))?;
    let record = read_and_validate_record(file, disk.sandbox_id(), disk.attempt_id())?;
    if record.clone_subvolume_uuid != clone_subvolume_uuid {
        return Err(Status::failed_precondition(format!(
            "staged metadata for attempt {} doesn't match clone subvolume",
            disk.attempt_id()
        )));
    }
    if record.phase != AttemptStagePhase::Staged {
        return Err(Status::failed_precondition(format!(
            "attempt {} metadata isn't in staged phase for cold launch",
            disk.attempt_id()
        )));
    }
    if &record.metadata.execution != expected_execution {
        return Err(Status::failed_precondition(
            "launch execution disagrees with staged attempt metadata",
        ));
    }
    GuestProfile::resolve(&record.metadata.execution, record.metadata.guest_image())
        .map_err(|e| Status::failed_precondition(e.to_string()))
}

/// Read the phase and pinned clone subvolume UUID of a staged attempt record if
/// one exists. Returns `Ok(None)` only when the staging parent, directory, or
/// file is genuinely absent; unsafe parents, corruption, or permission failures
/// propagate fail-closed.
pub(super) fn inspect_record_phase_in(
    layout: StagingLayout<'_>,
    disk: &AttemptDisk,
) -> Result<Option<(AttemptStagePhase, Uuid)>, Status> {
    let Some(stage) = StageDir::open_if_exists(layout, disk.sandbox_id())? else {
        return Ok(None);
    };
    let Some(file) = open_staged_file_if_exists(
        &stage.sandbox_stage,
        &staged_file_name(disk.attempt_id()),
        layout.expected_owner,
    )?
    else {
        return Ok(None);
    };
    let record = read_and_validate_record(file, disk.sandbox_id(), disk.attempt_id())?;
    Ok(Some((record.phase, record.clone_subvolume_uuid)))
}

#[cfg(test)]
mod tests;
