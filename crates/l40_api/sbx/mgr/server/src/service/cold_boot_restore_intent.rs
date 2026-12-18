//! Wire decode for a disk-only ("cold-boot") suspended restore.
//!
//! A cold-boot restore is an ordinary suspended restore whose pod asks the
//! worker to boot the checkpoint's disk under an explicit target execution
//! environment and to skip VM memory and state. It arrives as
//! `StartRequest.checkpoint = "suspend-cold-boot"` plus
//! `StartRequest.cold_boot_target_environment`.
//!
//! The checkpoint value is distinct from `"suspend"` on purpose: a
//! sandbox-manager that predates this module only materializes or resumes a
//! suspended sandbox for `"suspend"`, so it refuses this checkpoint (no local
//! row is `NOT_FOUND`, a suspended row is `FAILED_PRECONDITION`) and never
//! resumes the checkpoint's memory under its original environment. This module keeps that refusal explicit while the restore
//! path that consumes the intent isn't present: [`refuse_unsupported`] turns a
//! well-formed intent away with `FAILED_PRECONDITION`.

use std::path::Path;
use std::time::Duration;

use pplx_space_artifact_model::{SandboxArtifactMetadata, StorageUri};
use pplx_space_execution_spec::{EnvironmentReference, ExecutionMetadata, RuntimeKind};
use pplx_space_node_runtime_core::catalog::CompiledEnvironment;
use pplx_space_sandbox_model::SandboxActivationAttemptId;
use pplx_space_snapshot_model::{ArtifactKind, ArtifactOrigin, LocalArtifactId};
use tonic::Status;

use crate::db::SandboxRow;
use crate::node_manager_transport::NodeManagerConnector;
use crate::proto::StartRequest;
use crate::service::recovery_cross_node::{
    RestoreSourceSelection, SuspendRestoreDecision, SuspendRestorePlacement, decide_suspend_restore,
};
use crate::service::start::restore_staging::local_suspend_snapshot_materialized;

/// The `StartRequest.checkpoint` value that names a cold-boot restore.
pub(super) const SUSPEND_COLD_BOOT_CHECKPOINT: &str = "suspend-cold-boot";

/// A validated cold-boot restore intent from the wire.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct ColdBootRestoreIntent {
    /// The execution environment to boot the checkpoint's disk under.
    pub(super) target_environment: EnvironmentReference,
    /// The activation attempt this cold boot belongs to.
    pub(super) activation_attempt_id: SandboxActivationAttemptId,
}

/// Decode the cold-boot restore intent a `StartRequest` carries, if any.
///
/// `Ok(None)` means the request isn't a cold-boot restore and every other
/// restore is unaffected. A cold-boot checkpoint without a target, a target on
/// any other checkpoint, an unparseable target, or a missing activation
/// attempt is `INVALID_ARGUMENT`.
pub(super) fn decode_cold_boot_restore_intent(
    req: &StartRequest,
) -> Result<Option<ColdBootRestoreIntent>, Status> {
    let cold_boot = req.checkpoint.as_deref() == Some(SUSPEND_COLD_BOOT_CHECKPOINT);
    let target = match (cold_boot, req.cold_boot_target_environment.as_deref()) {
        (false, None) => return Ok(None),
        (false, Some(_)) => {
            return Err(Status::invalid_argument(format!(
                "Start.cold_boot_target_environment requires checkpoint \
                 {SUSPEND_COLD_BOOT_CHECKPOINT:?}"
            )));
        }
        (true, None) => {
            return Err(Status::invalid_argument(format!(
                "checkpoint {SUSPEND_COLD_BOOT_CHECKPOINT:?} requires \
                 Start.cold_boot_target_environment"
            )));
        }
        (true, Some(target)) => target,
    };
    let target_environment = target.parse::<EnvironmentReference>().map_err(|error| {
        Status::invalid_argument(format!(
            "invalid Start.cold_boot_target_environment: {error}"
        ))
    })?;
    // The attempt identity is the route's `activation_attempt_id`, which the
    // pod's activation-attempt annotation already supplies. It isn't
    // `operation_activation_attempt_id`: that field makes receipts complete a
    // lifecycle operation without rotating the serving route
    // (`operation_activation_attempt_id_from_wire`), which a restore must not
    // do. Failure reports for this restore use the same route attempt id.
    let route = super::activation_support::space_api_route_identity_from_start_request(req)?;
    let Some(activation_attempt_id) = route.activation_attempt_id else {
        return Err(Status::invalid_argument(format!(
            "checkpoint {SUSPEND_COLD_BOOT_CHECKPOINT:?} requires \
             route_identity.activation_attempt_id"
        )));
    };
    Ok(Some(ColdBootRestoreIntent {
        target_environment,
        activation_attempt_id,
    }))
}

/// Refuse a well-formed cold-boot restore on a worker that can't run one.
///
/// `FAILED_PRECONDITION`, like an older sandbox-manager's refusal of this
/// checkpoint on a suspended row, so the control plane
/// treats it as this worker's refusal rather than a malformed request.
pub(super) fn refuse_unsupported(intent: &ColdBootRestoreIntent) -> Status {
    Status::failed_precondition(format!(
        "cold-boot restore to {} isn't supported by this sandbox-manager",
        intent.target_environment
    ))
}

/// Whether a cold-boot restore operates on a locally resident checkpoint or
/// stages a remote checkpoint from object storage.
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "cold-boot restore activation adopts it in a later change"
    )
)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum RestoreLocality {
    /// The suspended checkpoint already lives on this node (`UseLocal`).
    Local,
    /// The suspended checkpoint comes from remote storage (`StageRemote` or
    /// missing-row materialization).
    Remote {
        storage_uri: Option<String>,
        reason: RestoreSourceSelection,
    },
}

/// Upper bound for probing node-manager's live restore-upgrade capability gate
/// (matching the clone-capability probe budget in `grpc_pool_wait_clone.rs`).
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "cold-boot restore activation adopts it in a later change"
    )
)]
const NODE_CAPABILITY_PROBE_TIMEOUT: Duration = Duration::from_secs(5);

/// Maximum size accepted when reading checkpoint JSON sidecars (`snapshot.json`,
/// `runtime.json`, `metadata.json`) through pinned `openat` descriptors.
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "cold-boot restore activation adopts it in a later change"
    )
)]
const MAX_SIDECAR_JSON_BYTES: u64 = 16 * 1024 * 1024;

/// Query node-manager's live `upgrade_on_restore` gate (`attempt_disk_launch`
/// support plus `attempt_disk_launch_enabled`).
///
/// Fails closed (`false`) when the capability RPC is absent, unreachable,
/// times out, or reports either support or rollout enablement as false so
/// gate-off behavior matches ordinary E0 restore and refuses cold-boot restore
/// before any lookup, staging, or mutation.
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "cold-boot restore activation adopts it in a later change"
    )
)]
pub(super) async fn node_cold_boot_restore_gate_open(node_manager: &NodeManagerConnector) -> bool {
    node_cold_boot_restore_gate_open_with_timeout(node_manager, NODE_CAPABILITY_PROBE_TIMEOUT).await
}

#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "cold-boot restore activation adopts it in a later change"
    )
)]
async fn node_cold_boot_restore_gate_open_with_timeout(
    node_manager: &NodeManagerConnector,
    timeout: Duration,
) -> bool {
    let mut client = node_manager.lazy();
    match tokio::time::timeout(
        timeout,
        client
            .get_clone_capabilities(pplx_space_node_mgr_client::proto::CloneCapabilitiesRequest {}),
    )
    .await
    {
        Ok(Ok(response)) => {
            let caps = response.into_inner();
            caps.attempt_disk_launch && caps.attempt_disk_launch_enabled
        }
        Ok(Err(_)) | Err(_) => false,
    }
}

/// Explicitly classify whether this suspended restore is local or remote using
/// the existing `decide_suspend_restore` rules.
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "cold-boot restore activation adopts it in a later change"
    )
)]
pub(super) fn classify_restore_locality(
    cache_root: &Path,
    sandbox_id: &str,
    restore_placement: SuspendRestorePlacement,
    selected_uri: Option<&str>,
    already_staged_storage_uri: Option<&str>,
    checkpoint_replacement_pending: bool,
) -> RestoreLocality {
    let local_snapshot_unusable = checkpoint_replacement_pending
        || !local_suspend_snapshot_materialized(cache_root, sandbox_id);
    if !local_snapshot_unusable
        && let Some(storage_uri) = already_staged_storage_uri
        && selected_uri.is_none_or(|selected| selected == storage_uri)
    {
        return RestoreLocality::Remote {
            storage_uri: Some(storage_uri.to_owned()),
            reason: RestoreSourceSelection::RemoteUriSelected,
        };
    }
    match decide_suspend_restore(
        restore_placement,
        selected_uri.is_some(),
        local_snapshot_unusable,
    ) {
        SuspendRestoreDecision::UseLocal => RestoreLocality::Local,
        SuspendRestoreDecision::StageRemote(reason) => RestoreLocality::Remote {
            storage_uri: selected_uri.map(ToOwned::to_owned),
            reason,
        },
    }
}

/// Files inside `instance/` that mark an encrypted or composite-COW disk layout
/// even when `sandboxes.volume_encryption` is false.
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "cold-boot restore activation adopts it in a later change"
    )
)]
const CONFLICTING_INSTANCE_FILES: &[&str] = &[
    "cow.plain",
    "cow.luks",
    "cow.luks.header",
    "rootfs.luks",
    "rootfs.luks.header",
    "snapshot.luks",
    "volume.luks",
];

/// Files inside `snapshot/` that mark an encrypted or composite-COW checkpoint
/// layout even when `sandboxes.volume_encryption` is false.
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "cold-boot restore activation adopts it in a later change"
    )
)]
const CONFLICTING_SNAPSHOT_FILES: &[&str] = &[
    "cow.plain",
    "cow.luks",
    "cow.ext4",
    "rootfs.luks",
    "snapshot.luks",
];

/// Durable-copy evidence bound to a specific pinned suspend checkpoint artifact
/// before an upgrading cold-boot restore may touch the sandbox's disk.
/// `artifact_id` must match the sandbox's pinned `current_local_artifact_id`
/// (and `snapshot.json`'s `local_artifact_id`), and at least one durable copy
/// for that exact artifact must exist:
/// - `staged_remote_uri`: a valid remote `StorageUri` (non-empty bucket and
///   region) whose bytes were actually staged as `artifact_id` (never an unused
///   request URI on a source-local restore, where `decide_suspend_restore` can
///   pick local bytes for a different capture than a retry's older URI),
/// - `backup_completed_at`: `local_artifacts.backup_completed_at` for
///   `artifact_id` (whole Unix seconds, SQLite UTC, or whole-second RFC 3339
///   via `EpochSeconds::parse`),
/// - or `c2_local_backup_armed`: a C2-protected local backup
///   (`snapshots/d-operation-restore-upgrade-*` with
///   `RESTORE_UPGRADE_RETAINED_BACKUP` quarantine retention armed) for that
///   checkpoint.
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "cold-boot restore activation adopts it in a later change"
    )
)]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(super) struct DurableCopyEvidence<'a> {
    pub artifact_id: Option<LocalArtifactId>,
    pub staged_remote_uri: Option<&'a str>,
    pub backup_completed_at: Option<&'a str>,
    pub c2_local_backup_armed: bool,
}

impl DurableCopyEvidence<'_> {
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "cold-boot restore activation adopts it in a later change"
        )
    )]
    pub(super) fn is_satisfied_for(&self, pinned_artifact_id: LocalArtifactId) -> bool {
        if self.artifact_id != Some(pinned_artifact_id) {
            return false;
        }
        self.staged_remote_uri.is_some_and(|uri| {
            StorageUri::parse(uri.trim()).is_ok_and(|parsed| {
                !parsed.bucket.trim().is_empty() && !parsed.region.trim().is_empty()
            })
        }) || self
            .backup_completed_at
            .is_some_and(|ts| crate::db::timestamps::EpochSeconds::parse(ts.trim()).is_ok())
            || self.c2_local_backup_armed
    }
}

/// Identity of the standalone regular plaintext disk file selected by ordinary
/// restore (`instance/rootfs.ext4`, matching `launch_prepare.rs:1276-1303`).
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "cold-boot restore activation adopts it in a later change"
    )
)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct SelectedPlaintextDisk {
    pub dev: u64,
    pub ino: u64,
    pub len: u64,
}

/// Outcome of the fail-closed plaintext-only eligibility check before any
/// upgrade-specific mutation.
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "cold-boot restore activation adopts it in a later change"
    )
)]
#[derive(Clone, Debug)]
pub(super) enum PlaintextUpgradeEligibility {
    /// Standalone regular plaintext disk with unanimous source environment
    /// across row, `snapshot.json`, and optional `runtime.json` / `metadata.json`,
    /// plus durable copy evidence; safe to run the cold-boot upgrade.
    Eligible {
        source_execution: ExecutionMetadata,
        selected_disk: SelectedPlaintextDisk,
    },
    /// Encrypted, composite, conflicting, unknown, or unbacked disk; skip the
    /// upgrade before any mutation and fall through to ordinary E0 restore.
    SkipToOrdinaryE0Restore { reason: String },
}

#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "cold-boot restore activation adopts it in a later change"
    )
)]
fn mapper_belongs_to_sandbox(name: &str, sandbox_id: &str) -> bool {
    name == format!("sbxroot-{sandbox_id}")
        || name == format!("sbxroot-{sandbox_id}-cow")
        || name == format!("sbxroot-{sandbox_id}-fork-source")
        || name == format!("sbxroot-{sandbox_id}-fork-target")
        || name.starts_with(&format!("sbxvol-{sandbox_id}-"))
}

#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "cold-boot restore activation adopts it in a later change"
    )
)]
fn sandbox_backing_roots(
    cache_root: &Path,
    sandbox_id: &str,
) -> std::io::Result<Vec<std::path::PathBuf>> {
    let mut roots = vec![cache_root.join(sandbox_id)];
    match cache_root.canonicalize() {
        Ok(resolved) if resolved != cache_root => roots.push(resolved.join(sandbox_id)),
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    Ok(roots)
}

#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "cold-boot restore activation adopts it in a later change"
    )
)]
fn backing_belongs_to_sandbox(backing: &str, roots: &[std::path::PathBuf]) -> bool {
    let trimmed = backing.strip_suffix(" (deleted)").unwrap_or(backing);
    let path = Path::new(trimmed);
    roots.iter().any(|root| {
        path.strip_prefix(root)
            .is_ok_and(|relative| !relative.is_empty())
    })
}

/// Probe `sys_block` (`/sys/block/dm-*/dm/name` and
/// `/sys/block/loop*/loop/backing_file`) and `mapper_dir` (`/dev/mapper`) for
/// active device-mapper or loop devices attached to `sandbox_id`.
///
/// Checking sysfs catches live kernel devices even inside containers that do
/// not mount host `/dev/mapper` and on udev-less hosts before `dmsetup mknodes`
/// runs. When `require_sys_block` is true (Linux hosts), an unreadable or
/// missing `sys_block` fails closed (`true`).
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "cold-boot restore activation adopts it in a later change"
    )
)]
fn dm_mapper_or_loop_present_in(
    sys_block: &Path,
    mapper_dir: &Path,
    cache_root: &Path,
    sandbox_id: &str,
    require_sys_block: bool,
) -> bool {
    let cache_roots = match sandbox_backing_roots(cache_root, sandbox_id) {
        Ok(roots) => roots,
        Err(_) => return true,
    };
    match std::fs::read_dir(sys_block) {
        Ok(entries) => {
            for entry in entries {
                let Ok(entry) = entry else {
                    return true;
                };
                let name = entry.file_name();
                let Some(name) = name.to_str() else {
                    continue;
                };
                let probe = if name.starts_with("dm-") {
                    "dm/name"
                } else if name.starts_with("loop") {
                    "loop/backing_file"
                } else {
                    continue;
                };
                let value = match std::fs::read_to_string(entry.path().join(probe)) {
                    Ok(value) => value,
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(_) => return true,
                };
                let value = value.trim();
                if (name.starts_with("dm-") && mapper_belongs_to_sandbox(value, sandbox_id))
                    || (name.starts_with("loop") && backing_belongs_to_sandbox(value, &cache_roots))
                {
                    return true;
                }
            }
        }
        Err(error) if !require_sys_block && error.kind() == std::io::ErrorKind::NotFound => {}
        Err(_) => return true,
    }
    match std::fs::read_dir(mapper_dir) {
        Ok(entries) => {
            for entry in entries {
                let Ok(entry) = entry else {
                    return true;
                };
                if entry
                    .file_name()
                    .to_str()
                    .is_some_and(|name| mapper_belongs_to_sandbox(name, sandbox_id))
                {
                    return true;
                }
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(_) => return true,
    }
    false
}

/// Default host probe for active dm-mapper or loop devices corresponding to a
/// sandbox. Uses `/sys/block` (authoritative inside Kubernetes containers where
/// host `/dev/mapper` isn't mounted) plus `/dev/mapper` when present.
#[expect(
    dead_code,
    reason = "cold-boot restore activation adopts it in a later change"
)]
pub(super) fn default_dm_mapper_present(cache_root: &Path, sandbox_id: &str) -> bool {
    dm_mapper_or_loop_present_in(
        Path::new("/sys/block"),
        Path::new("/dev/mapper"),
        cache_root,
        sandbox_id,
        cfg!(target_os = "linux"),
    )
}

/// Directory open flags for pinned traversal beneath `cache_root`.
///
/// On Linux, `node-manager` keeps `instance/` search-only (`02710`
/// `uid:SPACE_CACHE_RW`) so `sandbox-manager` can traverse into it without
/// listing its entries; `O_PATH` opens a search-only directory descriptor that
/// `openat` and `fstatat` accept, whereas `O_RDONLY` would fail with `EACCES`.
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "cold-boot restore activation adopts it in a later change"
    )
)]
fn dir_open_flags() -> nix::fcntl::OFlag {
    use nix::fcntl::OFlag;

    #[cfg(target_os = "linux")]
    {
        OFlag::O_PATH | OFlag::O_DIRECTORY | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC
    }
    #[cfg(not(target_os = "linux"))]
    {
        OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC
    }
}

#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "cold-boot restore activation adopts it in a later change"
    )
)]
fn validate_single_path_segment(sandbox_id: &str) -> Result<(), String> {
    use std::ffi::OsStr;
    use std::path::Component;

    // Require exact equality between the raw string and the sole Normal
    // component so Path::components() normalization cannot accept `id/`, `id/.`,
    // or `./id` where `id` would become an intermediate component and bypass
    // `O_NOFOLLOW` on `openat`.
    let mut components = Path::new(sandbox_id).components();
    if !matches!(
        (components.next(), components.next()),
        (Some(Component::Normal(segment)), None) if segment == OsStr::new(sandbox_id)
    ) {
        return Err(format!(
            "sandbox {sandbox_id:?} is not a canonical single path segment"
        ));
    }
    Ok(())
}

#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "cold-boot restore activation adopts it in a later change"
    )
)]
fn open_pinned_sandbox_dir(cache_root: &Path, sandbox_id: &str) -> Result<std::fs::File, String> {
    use nix::fcntl::{OFlag, open, openat};
    use nix::sys::stat::Mode;

    validate_single_path_segment(sandbox_id)?;
    let cache_flags = {
        #[cfg(target_os = "linux")]
        {
            OFlag::O_PATH | OFlag::O_DIRECTORY | OFlag::O_CLOEXEC
        }
        #[cfg(not(target_os = "linux"))]
        {
            OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_CLOEXEC
        }
    };
    let cache_dir = std::fs::File::from(
        open(cache_root, cache_flags, Mode::empty())
            .map_err(|error| format!("cache root {} unreadable: {error}", cache_root.display()))?,
    );
    let sandbox_dir = std::fs::File::from(
        openat(&cache_dir, sandbox_id, dir_open_flags(), Mode::empty()).map_err(|error| {
            format!("sandbox {sandbox_id} directory unreadable or symlinked: {error}")
        })?,
    );
    Ok(sandbox_dir)
}

#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "cold-boot restore activation adopts it in a later change"
    )
)]
fn open_pinned_subdir(
    parent: &std::fs::File,
    sandbox_id: &str,
    subdir: &str,
) -> Result<std::fs::File, String> {
    use nix::fcntl::openat;
    use nix::sys::stat::Mode;

    openat(parent, subdir, dir_open_flags(), Mode::empty())
        .map(std::fs::File::from)
        .map_err(|error| {
            format!("sandbox {sandbox_id} {subdir}/ directory unreadable or symlinked: {error}")
        })
}

#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "cold-boot restore activation adopts it in a later change"
    )
)]
fn entry_present_at(dir: &std::fs::File, name: &str) -> Result<bool, nix::errno::Errno> {
    use nix::fcntl::AtFlags;
    use nix::sys::stat::fstatat;

    match fstatat(dir, name, AtFlags::AT_SYMLINK_NOFOLLOW) {
        Ok(_) => Ok(true),
        Err(nix::errno::Errno::ENOENT) => Ok(false),
        Err(error) => Err(error),
    }
}

#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "cold-boot restore activation adopts it in a later change"
    )
)]
fn read_optional_regular_file_at(
    dir: &std::fs::File,
    name: &str,
    label: &str,
) -> Result<Option<Vec<u8>>, String> {
    use std::io::Read as _;

    use nix::fcntl::{OFlag, openat};
    use nix::sys::stat::Mode;

    let file = match openat(
        dir,
        name,
        OFlag::O_RDONLY | OFlag::O_NOFOLLOW | OFlag::O_NONBLOCK | OFlag::O_CLOEXEC,
        Mode::empty(),
    ) {
        Ok(fd) => std::fs::File::from(fd),
        Err(nix::errno::Errno::ENOENT) => return Ok(None),
        Err(error) => return Err(format!("{label} unreadable or symlinked: {error}")),
    };
    let meta = file
        .metadata()
        .map_err(|error| format!("{label} stat failed: {error}"))?;
    if !meta.file_type().is_file() {
        return Err(format!("{label} is not a regular file"));
    }
    if meta.len() > MAX_SIDECAR_JSON_BYTES {
        return Err(format!(
            "{label} exceeds maximum sidecar size ({} > {MAX_SIDECAR_JSON_BYTES} bytes)",
            meta.len()
        ));
    }
    let mut buf = Vec::with_capacity(usize::try_from(meta.len()).unwrap_or(0));
    file.take(MAX_SIDECAR_JSON_BYTES + 1)
        .read_to_end(&mut buf)
        .map_err(|error| format!("{label} read failed: {error}"))?;
    if buf.len() as u64 > MAX_SIDECAR_JSON_BYTES {
        return Err(format!(
            "{label} grew beyond maximum sidecar size ({MAX_SIDECAR_JSON_BYTES} bytes)"
        ));
    }
    Ok(Some(buf))
}

#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "cold-boot restore activation adopts it in a later change"
    )
)]
fn open_selected_plaintext_disk_in(
    instance_dir: &std::fs::File,
    sandbox_id: &str,
) -> Result<SelectedPlaintextDisk, String> {
    use std::io::Read as _;
    use std::os::unix::fs::MetadataExt as _;

    use nix::fcntl::{OFlag, openat};
    use nix::sys::stat::Mode;

    let mut file = std::fs::File::from(
        openat(
            instance_dir,
            "rootfs.ext4",
            OFlag::O_RDONLY | OFlag::O_NOFOLLOW | OFlag::O_NONBLOCK | OFlag::O_CLOEXEC,
            Mode::empty(),
        )
        .map_err(|error| {
            format!("sandbox {sandbox_id} open instance/rootfs.ext4 failed: {error}")
        })?,
    );
    let fd_meta = file.metadata().map_err(|error| {
        format!("sandbox {sandbox_id} stat opened instance/rootfs.ext4 failed: {error}")
    })?;
    if !fd_meta.file_type().is_file() {
        return Err(format!(
            "sandbox {sandbox_id} opened instance/rootfs.ext4 is not a regular file"
        ));
    }
    if fd_meta.nlink() != 1 {
        return Err(format!(
            "sandbox {sandbox_id} instance/rootfs.ext4 has {} hard links (expected 1)",
            fd_meta.nlink()
        ));
    }
    if let Err(error) =
        pplx_space_sandbox_model::sandbox_storage::validate_rootfs_bytes(fd_meta.len())
    {
        return Err(format!(
            "sandbox {sandbox_id} instance/rootfs.ext4 size {} is invalid: {error}",
            fd_meta.len()
        ));
    }
    let mut magic = [0u8; 6];
    file.read_exact(&mut magic).map_err(|error| {
        format!(
            "sandbox {sandbox_id} instance/rootfs.ext4 header unreadable (size={}): {error}",
            fd_meta.len()
        )
    })?;
    if &magic == b"LUKS\xba\xbe" {
        return Err(format!(
            "sandbox {sandbox_id} instance/rootfs.ext4 starts with LUKS magic header"
        ));
    }
    Ok(SelectedPlaintextDisk {
        dev: fd_meta.dev(),
        ino: fd_meta.ino(),
        len: fd_meta.len(),
    })
}

/// Open canonical `instance/rootfs.ext4` by walking beneath `cache_root` with
/// pinned no-follow directory descriptors (`O_PATH` on Linux so `02710`
/// search-only `instance/` directories succeed), verifying a single-link
/// regular file within rootfs size bounds without a LUKS magic header, and
/// returning its `(dev, ino, len)` identity.
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "cold-boot restore activation adopts it in a later change"
    )
)]
pub(super) fn open_selected_plaintext_disk(
    cache_root: &Path,
    sandbox_id: &str,
) -> Result<SelectedPlaintextDisk, String> {
    let sandbox_dir = open_pinned_sandbox_dir(cache_root, sandbox_id)?;
    let instance_dir = open_pinned_subdir(&sandbox_dir, sandbox_id, "instance")?;
    open_selected_plaintext_disk_in(&instance_dir, sandbox_id)
}

/// One unified read-only post-staging skip gate (C4) invoked after ordinary
/// staging and before `preserve_disk_without_discard`, on both local and remote
/// routes.
///
/// Requires:
/// 1. Plaintext disk with no conflicting encryption signals (a legacy omitted
///    `encrypted` flag in `snapshot.json` is allowed when non-conflicting).
/// 2. Non-composite standalone disk verified through pinned no-follow directory
///    descriptors (`instance/` and `snapshot/`), plus single-link regular
///    `instance/rootfs.ext4` within rootfs size bounds and free of LUKS magic.
/// 3. Registered full suspend checkpoint pin (`current_local_artifact_id`,
///    `ArtifactKind::Full`, `ArtifactOrigin::Suspend`) matching `snapshot.json`,
///    unanimous source execution and runtime family across the sandbox row,
///    `snapshot/snapshot.json`, and optional `snapshot/runtime.json` and
///    `metadata.json` when present, plus compiled-environment validation.
/// 4. Durable copy evidence (`selected_uri`, `backup_completed_at`, or C2 local
///    backup protection).
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "cold-boot restore activation adopts it in a later change"
    )
)]
pub(super) fn assess_plaintext_upgrade_eligibility(
    cache_root: &Path,
    sandbox: &SandboxRow,
    mapper_present: bool,
    durable_copy: DurableCopyEvidence<'_>,
) -> PlaintextUpgradeEligibility {
    if sandbox.volume_encryption {
        return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
            reason: format!(
                "sandbox {} is volume-encrypted; skipping plaintext cold-boot upgrade",
                sandbox.id
            ),
        };
    }
    if mapper_present {
        return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
            reason: format!(
                "sandbox {} has conflicting active dm-mapper or loop device despite volume_encryption=false",
                sandbox.id
            ),
        };
    }

    let sandbox_dir = match open_pinned_sandbox_dir(cache_root, &sandbox.id) {
        Ok(dir) => dir,
        Err(reason) => return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore { reason },
    };
    let instance_dir = match open_pinned_subdir(&sandbox_dir, &sandbox.id, "instance") {
        Ok(dir) => dir,
        Err(reason) => return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore { reason },
    };
    let snapshot_dir = match open_pinned_subdir(&sandbox_dir, &sandbox.id, "snapshot") {
        Ok(dir) => dir,
        Err(reason) => return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore { reason },
    };

    for name in CONFLICTING_INSTANCE_FILES {
        match entry_present_at(&instance_dir, name) {
            Ok(false) => {}
            Ok(true) => {
                return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
                    reason: format!(
                        "sandbox {} has conflicting encrypted or composite COW artifact instance/{name} despite volume_encryption=false",
                        sandbox.id
                    ),
                };
            }
            Err(error) => {
                return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
                    reason: format!(
                        "sandbox {} could not verify absence of instance/{name}: {error}",
                        sandbox.id
                    ),
                };
            }
        }
    }
    for name in CONFLICTING_SNAPSHOT_FILES {
        match entry_present_at(&snapshot_dir, name) {
            Ok(false) => {}
            Ok(true) => {
                return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
                    reason: format!(
                        "sandbox {} has conflicting encrypted or composite COW artifact snapshot/{name}",
                        sandbox.id
                    ),
                };
            }
            Err(error) => {
                return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
                    reason: format!(
                        "sandbox {} could not verify absence of snapshot/{name}: {error}",
                        sandbox.id
                    ),
                };
            }
        }
    }

    // 1. Require known source execution, matching runtime family, and a
    // registered full suspend checkpoint pin on the sandbox row.
    let Some(row_execution) = sandbox.execution_metadata.as_ref() else {
        return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
            reason: format!(
                "sandbox {} has no persisted execution metadata; refusing unknown disk",
                sandbox.id
            ),
        };
    };
    if row_execution.environment().is_none() {
        return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
            reason: format!(
                "sandbox {} row execution metadata omits environment; refusing unknown disk",
                sandbox.id
            ),
        };
    }
    if RuntimeKind::parse(&sandbox.runtime).ok() != Some(row_execution.runtime().kind) {
        return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
            reason: format!(
                "sandbox {} row runtime {:?} disagrees with execution runtime {:?}",
                sandbox.id,
                sandbox.runtime,
                row_execution.runtime().kind
            ),
        };
    }
    let Some(pinned_artifact_id) = sandbox.current_local_artifact_id else {
        return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
            reason: format!(
                "sandbox {} lacks a registered current_local_artifact_id checkpoint pin",
                sandbox.id
            ),
        };
    };
    if sandbox.current_local_artifact_kind != Some(ArtifactKind::Full)
        || sandbox.current_local_artifact_origin != Some(ArtifactOrigin::Suspend)
    {
        return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
            reason: format!(
                "sandbox {} row artifact pin ({:?}/{:?}) is not a full suspend checkpoint",
                sandbox.id,
                sandbox.current_local_artifact_kind,
                sandbox.current_local_artifact_origin
            ),
        };
    }

    // 2. Inspect `snapshot/snapshot.json` through the pinned `snapshot/`
    // descriptor for encryption conflicts, snapshot identity, and source
    // execution agreement.
    let snapshot_raw = match read_optional_regular_file_at(
        &snapshot_dir,
        "snapshot.json",
        &format!("sandbox {} snapshot/snapshot.json", sandbox.id),
    ) {
        Ok(Some(bytes)) => bytes,
        Ok(None) => {
            return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
                reason: format!("sandbox {} snapshot/snapshot.json missing", sandbox.id),
            };
        }
        Err(reason) => return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore { reason },
    };
    let snapshot_value: serde_json::Value = match serde_json::from_slice(&snapshot_raw) {
        Ok(value) => value,
        Err(error) => {
            return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
                reason: format!("sandbox {} snapshot.json invalid: {error}", sandbox.id),
            };
        }
    };
    if let Some(enc) = snapshot_value.get("encrypted") {
        match enc.as_bool() {
            Some(true) => {
                return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
                    reason: format!(
                        "sandbox {} snapshot.json marks encrypted=true (LUKS-pair)",
                        sandbox.id
                    ),
                };
            }
            Some(false) => {}
            None => {
                return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
                    reason: format!(
                        "sandbox {} snapshot.json has non-boolean encrypted field",
                        sandbox.id
                    ),
                };
            }
        }
    }
    if let Some(sbx_val) = snapshot_value.get("sandbox")
        && !sbx_val.is_null()
    {
        let Some(sbx_obj) = sbx_val.as_object() else {
            return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
                reason: format!(
                    "sandbox {} snapshot.json has malformed non-object sandbox field",
                    sandbox.id
                ),
            };
        };
        if let Some(vol_enc) = sbx_obj.get("volume_encryption") {
            match vol_enc.as_bool() {
                Some(false) => {}
                Some(true) => {
                    return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
                        reason: format!(
                            "sandbox {} snapshot.json sandbox.volume_encryption=true conflicts with plaintext upgrade",
                            sandbox.id
                        ),
                    };
                }
                None => {
                    return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
                        reason: format!(
                            "sandbox {} snapshot.json has non-boolean sandbox.volume_encryption field",
                            sandbox.id
                        ),
                    };
                }
            }
        }
    }
    let snapshot_meta: crate::snapshot_upload::SnapshotMeta =
        match serde_json::from_slice(&snapshot_raw) {
            Ok(meta) => meta,
            Err(error) => {
                return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
                    reason: format!(
                        "sandbox {} snapshot.json missing versioned SnapshotMeta: {error}",
                        sandbox.id
                    ),
                };
            }
        };
    if snapshot_meta.rootfs_encryption_source.is_some() {
        return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
            reason: format!(
                "sandbox {} snapshot.json declares rootfs_encryption_source; refusing plaintext upgrade",
                sandbox.id
            ),
        };
    }
    let is_btrfs_send = match snapshot_meta.rootfs_diff_format.as_deref() {
        None => false,
        Some(crate::snapshot_upload::ROOTFS_DIFF_FORMAT_BTRFS_SEND_V1) => true,
        Some(other) => {
            return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
                reason: format!(
                    "sandbox {} snapshot.json has unsupported rootfs_diff_format {other:?}",
                    sandbox.id
                ),
            };
        }
    };
    if snapshot_meta.sandbox_id != sandbox.id {
        return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
            reason: format!(
                "sandbox {} snapshot.json belongs to {}",
                sandbox.id, snapshot_meta.sandbox_id
            ),
        };
    }
    if snapshot_meta.artifact_kind != Some(ArtifactKind::Full) {
        return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
            reason: format!(
                "sandbox {} snapshot.json has non-full or missing artifact_kind {:?}",
                sandbox.id, snapshot_meta.artifact_kind
            ),
        };
    }
    if snapshot_meta.artifact_origin != Some(ArtifactOrigin::Suspend) {
        return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
            reason: format!(
                "sandbox {} snapshot.json has non-suspend or missing artifact_origin {:?}",
                sandbox.id, snapshot_meta.artifact_origin
            ),
        };
    }
    if snapshot_meta.local_artifact_id != Some(pinned_artifact_id) {
        return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
            reason: format!(
                "sandbox {} snapshot.json local_artifact_id {:?} disagrees with pinned row artifact {}",
                sandbox.id, snapshot_meta.local_artifact_id, pinned_artifact_id
            ),
        };
    }
    if RuntimeKind::parse(&snapshot_meta.source.runtime).ok() != Some(row_execution.runtime().kind)
    {
        return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
            reason: format!(
                "sandbox {} snapshot.json source.runtime {:?} disagrees with row execution runtime {:?}",
                sandbox.id,
                snapshot_meta.source.runtime,
                row_execution.runtime().kind
            ),
        };
    }
    let host_arch = match super::tail_support::host_architecture() {
        Ok(arch) => arch,
        Err(error) => {
            return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
                reason: format!("host architecture unavailable: {error}"),
            };
        }
    };
    let snapshot_execution = match snapshot_meta.execution_metadata(host_arch) {
        Ok(meta) => meta.into_execution(),
        Err(error) => {
            return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
                reason: format!(
                    "sandbox {} snapshot.json execution metadata invalid: {error}",
                    sandbox.id
                ),
            };
        }
    };
    if snapshot_execution.environment().is_none() || row_execution != &snapshot_execution {
        return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
            reason: format!(
                "sandbox {} row execution ({:?}) disagrees with snapshot.json ({:?})",
                sandbox.id,
                row_execution.environment(),
                snapshot_execution.environment(),
            ),
        };
    }

    // 3. Inspect optional `snapshot/runtime.json` when present (clean remote
    // staging and ordinary suspend checkpoints omit it and rely on versioned
    // `snapshot.json`); reject symlinks, special files, unreadable, malformed,
    // or disagreeing overrides.
    match read_optional_regular_file_at(
        &snapshot_dir,
        "runtime.json",
        &format!("sandbox {} snapshot/runtime.json", sandbox.id),
    ) {
        Ok(Some(runtime_raw)) => {
            let runtime_execution = match serde_json::from_slice::<
                pplx_space_execution_spec::SnapshotExecutionMetadata,
            >(&runtime_raw)
            {
                Ok(meta) => meta.into_execution(),
                Err(error) => {
                    return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
                        reason: format!(
                            "sandbox {} snapshot/runtime.json invalid: {error}",
                            sandbox.id
                        ),
                    };
                }
            };
            if runtime_execution.environment().is_none() || row_execution != &runtime_execution {
                return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
                    reason: format!(
                        "sandbox {} row execution ({:?}) disagrees with snapshot/runtime.json ({:?})",
                        sandbox.id,
                        row_execution.environment(),
                        runtime_execution.environment(),
                    ),
                };
            }
        }
        Ok(None) => {}
        Err(reason) => return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore { reason },
    }

    // 4. Verify `metadata.json` when present through the pinned sandbox
    // descriptor so symlinks, special files, or conflicting metadata fail closed.
    match read_optional_regular_file_at(
        &sandbox_dir,
        "metadata.json",
        &format!("sandbox {} metadata.json", sandbox.id),
    ) {
        Ok(None) => {}
        Err(reason) => return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore { reason },
        Ok(Some(raw)) => {
            let artifact: SandboxArtifactMetadata = match serde_json::from_slice(&raw) {
                Ok(artifact) => artifact,
                Err(error) => {
                    return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
                        reason: format!(
                            "sandbox {} source metadata.json invalid: {error}",
                            sandbox.id
                        ),
                    };
                }
            };
            if artifact.sandbox_id.to_string() != sandbox.id {
                return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
                    reason: format!(
                        "sandbox {} source metadata belongs to {}",
                        sandbox.id, artifact.sandbox_id
                    ),
                };
            }
            if artifact.execution.environment().is_none() || row_execution != &artifact.execution {
                return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
                    reason: format!(
                        "sandbox {} row execution disagrees with disk metadata.json",
                        sandbox.id
                    ),
                };
            }
        }
    }

    let catalog =
        match CompiledEnvironment::cached_for_architecture(row_execution.guest().architecture) {
            Ok(catalog) => catalog,
            Err(error) => {
                return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
                    reason: format!("compiled catalog unavailable: {error}"),
                };
            }
        };
    let Some(compiled) = CompiledEnvironment::of_execution(catalog, row_execution) else {
        return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
            reason: format!(
                "sandbox {} source execution does not match a known compiled environment",
                sandbox.id
            ),
        };
    };
    if let Err(error) = compiled.definition().check_execution(row_execution) {
        return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
            reason: format!(
                "sandbox {} source execution violates compiled environment contract: {error}",
                sandbox.id
            ),
        };
    }

    // 5. Require durable copy evidence bound to the pinned checkpoint before
    //    any upgrade mutation.
    if !durable_copy.is_satisfied_for(pinned_artifact_id) {
        return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
            reason: format!(
                "sandbox {} lacks durable copy evidence for pinned artifact {} (no matching staged_remote_uri, backup_completed_at, or C2 local backup)",
                sandbox.id, pinned_artifact_id
            ),
        };
    }

    // 6. Verify the canonical standalone regular plaintext disk file through
    //    the already-pinned `instance/` descriptor (rejecting symlinks,
    //    hard-links, oversized/empty disks, and LUKS magic headers).
    let selected_disk = match open_selected_plaintext_disk_in(&instance_dir, &sandbox.id) {
        Ok(disk) => disk,
        Err(reason) => {
            return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore { reason };
        }
    };
    if !is_btrfs_send
        && let Some(expected_len) = snapshot_meta.rootfs_size_bytes
        && selected_disk.len != expected_len
    {
        return PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore {
            reason: format!(
                "sandbox {} instance/rootfs.ext4 length ({}) disagrees with full snapshot.json rootfs_size_bytes ({expected_len})",
                sandbox.id, selected_disk.len
            ),
        };
    }

    PlaintextUpgradeEligibility::Eligible {
        source_execution: row_execution.clone(),
        selected_disk,
    }
}

#[cfg(test)]
mod eligibility_tests;
#[cfg(test)]
mod tests;
