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

#![cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "cold-boot restore activation adopts these helpers in a later change"
    )
)]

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
const NODE_CAPABILITY_PROBE_TIMEOUT: Duration = Duration::from_secs(5);

/// Maximum size accepted when reading checkpoint JSON sidecars (`snapshot.json`,
/// `runtime.json`, `metadata.json`) through pinned `openat` descriptors.
const MAX_SIDECAR_JSON_BYTES: u64 = 16 * 1024 * 1024;

/// Query node-manager's live `upgrade_on_restore` gate (`attempt_disk_launch`
/// support plus `attempt_disk_launch_enabled`).
///
/// Fails closed (`false`) when the capability RPC is absent, unreachable,
/// times out, or reports either support or rollout enablement as false so
/// gate-off behavior matches ordinary E0 restore and refuses cold-boot restore
/// before any lookup, staging, or mutation.
pub(super) async fn node_cold_boot_restore_gate_open(node_manager: &NodeManagerConnector) -> bool {
    node_cold_boot_restore_gate_open_with_timeout(node_manager, NODE_CAPABILITY_PROBE_TIMEOUT).await
}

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
const CONFLICTING_SNAPSHOT_FILES: &[&str] = &[
    "cow.plain",
    "cow.luks",
    "cow.ext4",
    "rootfs.luks",
    "snapshot.luks",
];

/// Durable-copy evidence bound to a pinned suspend checkpoint artifact:
/// `artifact_id` must match the pinned artifact and at least one of
/// `staged_remote_uri`, `backup_completed_at`, or `c2_local_backup_armed` must
/// be valid for that artifact.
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
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct SelectedPlaintextDisk {
    pub dev: u64,
    pub ino: u64,
    pub len: u64,
}

/// Outcome of the fail-closed plaintext-only eligibility check before any
/// upgrade-specific mutation.
#[derive(Clone, Debug, PartialEq, Eq)]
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

fn mapper_belongs_to_sandbox(name: &str, sandbox_id: &str) -> bool {
    name == format!("sbxroot-{sandbox_id}")
        || name == format!("sbxroot-{sandbox_id}-cow")
        || name == format!("sbxroot-{sandbox_id}-fork-source")
        || name == format!("sbxroot-{sandbox_id}-fork-target")
        || name.starts_with(&format!("sbxvol-{sandbox_id}-"))
}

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

fn backing_belongs_to_sandbox(backing: &str, roots: &[std::path::PathBuf]) -> bool {
    let trimmed = backing.strip_suffix(" (deleted)").unwrap_or(backing);
    let path = Path::new(trimmed);
    roots.iter().any(|root| {
        path.strip_prefix(root)
            .is_ok_and(|relative| !relative.is_empty())
    })
}

const SYS_BLOCK_RESCAN_DELAYS: [Duration; 5] = [
    Duration::from_millis(50),
    Duration::from_millis(100),
    Duration::from_millis(200),
    Duration::from_millis(400),
    Duration::from_millis(800),
];

/// A device being removed keeps its sysfs entry briefly after its attributes
/// stop answering: dm returns EINVAL once a mapped device is freeing or
/// deleting, and sysfs returns ENODEV for an attribute removed while read.
/// On a shared node this is typically another sandbox's device mid-teardown.
fn device_disappearing(error: &std::io::Error) -> bool {
    matches!(error.raw_os_error(), Some(libc::EINVAL | libc::ENODEV))
}

/// Probe `sys_block` (`/sys/block/dm-*/dm/name` and
/// `/sys/block/loop*/loop/backing_file`) and `mapper_dir` (`/dev/mapper`) for
/// active device-mapper or loop devices attached to `sandbox_id`.
///
/// Checking sysfs catches live kernel devices even inside containers that do
/// not mount host `/dev/mapper` and on udev-less hosts before `dmsetup mknodes`
/// runs. When `require_sys_block` is true (Linux hosts), an unreadable or
/// missing `sys_block` fails closed (`true`). Transient `EINVAL`/`ENODEV`
/// reads on disappearing sysfs entries trigger bounded rescans until a full
/// pass completes with no disappearing entries; if any pass through the final
/// retry still encounters a disappearing entry, the probe fails closed (`true`).
fn dm_mapper_or_loop_present_in(
    sys_block: &Path,
    mapper_dir: &Path,
    cache_root: &Path,
    sandbox_id: &str,
    require_sys_block: bool,
) -> bool {
    dm_mapper_or_loop_present_in_with(
        sys_block,
        mapper_dir,
        cache_root,
        sandbox_id,
        require_sys_block,
        |path| std::fs::read_to_string(path),
        std::thread::sleep,
    )
}

fn dm_mapper_or_loop_present_in_with(
    sys_block: &Path,
    mapper_dir: &Path,
    cache_root: &Path,
    sandbox_id: &str,
    require_sys_block: bool,
    mut read_attribute: impl FnMut(&Path) -> std::io::Result<String>,
    mut pause: impl FnMut(Duration),
) -> bool {
    let cache_roots = match sandbox_backing_roots(cache_root, sandbox_id) {
        Ok(roots) => roots,
        Err(_) => return true,
    };
    let mut saw_disappearing = false;
    for delay in std::iter::once(None).chain(SYS_BLOCK_RESCAN_DELAYS.map(Some)) {
        if let Some(delay) = delay {
            pause(delay);
        }
        let entries = match std::fs::read_dir(sys_block) {
            Ok(entries) => entries,
            Err(error) if !require_sys_block && error.kind() == std::io::ErrorKind::NotFound => {
                saw_disappearing = false;
                break;
            }
            Err(_) => return true,
        };
        let mut disappearing = false;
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
            let path = entry.path().join(probe);
            let value = match read_attribute(&path) {
                Ok(value) => value,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) if device_disappearing(&error) => {
                    disappearing = true;
                    continue;
                }
                Err(_) => return true,
            };
            let value = value.trim();
            if (name.starts_with("dm-") && mapper_belongs_to_sandbox(value, sandbox_id))
                || (name.starts_with("loop") && backing_belongs_to_sandbox(value, &cache_roots))
            {
                return true;
            }
        }
        if !disappearing {
            saw_disappearing = false;
            break;
        }
        saw_disappearing = true;
    }
    if saw_disappearing {
        return true;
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

fn entry_present_at(dir: &std::fs::File, name: &str) -> Result<bool, nix::errno::Errno> {
    use nix::fcntl::AtFlags;
    use nix::sys::stat::fstatat;

    match fstatat(dir, name, AtFlags::AT_SYMLINK_NOFOLLOW) {
        Ok(_) => Ok(true),
        Err(nix::errno::Errno::ENOENT) => Ok(false),
        Err(error) => Err(error),
    }
}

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

fn open_selected_plaintext_disk_in(
    instance_dir: &std::fs::File,
    sandbox_id: &str,
) -> Result<SelectedPlaintextDisk, String> {
    use nix::fcntl::{OFlag, openat};
    use nix::sys::stat::Mode;

    open_selected_plaintext_disk_in_with(instance_dir, sandbox_id, |dir, name| {
        openat(
            dir,
            name,
            OFlag::O_RDONLY | OFlag::O_NOFOLLOW | OFlag::O_NONBLOCK | OFlag::O_CLOEXEC,
            Mode::empty(),
        )
    })
}

fn open_selected_plaintext_disk_in_with(
    instance_dir: &std::fs::File,
    sandbox_id: &str,
    open_ro: impl FnOnce(&std::fs::File, &str) -> nix::Result<std::os::fd::OwnedFd>,
) -> Result<SelectedPlaintextDisk, String> {
    use std::io::Read as _;
    use std::os::unix::fs::MetadataExt as _;

    // Never bypass header inspection on `EACCES`: `sandbox-manager` stays
    // unprivileged and fails closed (falling back to ordinary restore) when it
    // cannot open `instance/rootfs.ext4` read-only to prove the 6-byte header
    // is readable and non-LUKS. Privileged header probing for VM-owned `0660`
    // btrfs-send disks requires a dedicated node-manager RPC outside this
    // read-only gate.
    let mut file = open_ro(instance_dir, "rootfs.ext4")
        .map(std::fs::File::from)
        .map_err(|error| {
            format!("sandbox {sandbox_id} open instance/rootfs.ext4 failed: {error}")
        })?;
    let meta = file.metadata().map_err(|error| {
        format!("sandbox {sandbox_id} stat opened instance/rootfs.ext4 failed: {error}")
    })?;
    if !meta.file_type().is_file() {
        return Err(format!(
            "sandbox {sandbox_id} instance/rootfs.ext4 is not a regular file"
        ));
    }
    if meta.nlink() != 1 {
        return Err(format!(
            "sandbox {sandbox_id} instance/rootfs.ext4 has {} hard links (expected 1)",
            meta.nlink()
        ));
    }
    if let Err(error) = pplx_space_sandbox_model::sandbox_storage::validate_rootfs_bytes(meta.len())
    {
        return Err(format!(
            "sandbox {sandbox_id} instance/rootfs.ext4 size {} is invalid: {error}",
            meta.len()
        ));
    }
    let mut magic = [0u8; 6];
    file.read_exact(&mut magic).map_err(|error| {
        format!(
            "sandbox {sandbox_id} instance/rootfs.ext4 header unreadable (size={}): {error}",
            meta.len()
        )
    })?;
    if &magic == b"LUKS\xba\xbe" {
        return Err(format!(
            "sandbox {sandbox_id} instance/rootfs.ext4 starts with LUKS magic header"
        ));
    }
    Ok(SelectedPlaintextDisk {
        dev: meta.dev(),
        ino: meta.ino(),
        len: meta.len(),
    })
}

/// Open canonical `instance/rootfs.ext4` by walking beneath `cache_root` with
/// pinned no-follow directory descriptors (`O_PATH` on Linux so `02710`
/// search-only `instance/` directories succeed), verifying a single-link
/// regular file within rootfs size bounds without a LUKS magic header, and
/// returning its `(dev, ino, len)` identity.
pub(super) fn open_selected_plaintext_disk(
    cache_root: &Path,
    sandbox_id: &str,
) -> Result<SelectedPlaintextDisk, String> {
    let sandbox_dir = open_pinned_sandbox_dir(cache_root, sandbox_id)?;
    let instance_dir = open_pinned_subdir(&sandbox_dir, sandbox_id, "instance")?;
    open_selected_plaintext_disk_in(&instance_dir, sandbox_id)
}

fn pinned_dir_is_btrfs_subvolume(dir: &std::fs::File) -> std::io::Result<bool> {
    pplx_space_btrfs::fd::is_subvolume(dir)
}

/// Verify `sandboxes` is still suspended with `pinned_artifact_id`, its
/// persisted `execution_metadata_json` is neither corrupt nor drifted from
/// `expected_execution`, and `local_artifacts` registers that
/// `(sandbox_id, Full, Suspend)` checkpoint, dropping the SQLite lock before
/// any filesystem probes run.
fn verify_pinned_suspend_artifact_in_db(
    db: &crate::db::SharedConnection,
    sandbox_id: &str,
    pinned_artifact_id: LocalArtifactId,
    expected_execution: Option<&ExecutionMetadata>,
) -> Result<(), String> {
    let conn = db
        .lock()
        .map_err(|_| format!("sandbox {sandbox_id} database lock poisoned"))?;
    let view = crate::db::read::sandbox_view(&conn, sandbox_id);
    let still_pinned = view
        .suspended_with_pinned_artifact(&pinned_artifact_id.to_string())
        .map_err(|e| {
            format!("sandbox {sandbox_id} verify checkpoint pin {pinned_artifact_id}: {e}")
        })?;
    if !still_pinned {
        return Err(format!(
            "sandbox {sandbox_id} is no longer suspended with pinned checkpoint {pinned_artifact_id}"
        ));
    }
    if view
        .restore_scope()
        .scope()
        .map_err(|e| format!("sandbox {sandbox_id} read restore transfer scope: {e}"))?
        .is_some()
    {
        return Err(format!(
            "sandbox {sandbox_id} has an in-place restore transfer scope replacing its checkpoint"
        ));
    }
    match view
        .execution_metadata()
        .map_err(|e| format!("sandbox {sandbox_id} read execution_metadata_json: {e}"))?
    {
        crate::db::read::Decoded::Absent => {
            if expected_execution.is_some() {
                return Err(format!(
                    "sandbox {sandbox_id} execution_metadata_json was cleared concurrently"
                ));
            }
        }
        crate::db::read::Decoded::Present(live) => {
            if expected_execution != Some(&live) {
                return Err(format!(
                    "sandbox {sandbox_id} execution_metadata_json changed concurrently"
                ));
            }
        }
        crate::db::read::Decoded::Undecodable(error) => {
            return Err(format!(
                "sandbox {sandbox_id} has corrupt execution_metadata_json in SQLite: {error}"
            ));
        }
    }
    let art = crate::db::read::local_artifact(
        &conn,
        crate::db::read::LocalArtifactKey::Id(pinned_artifact_id),
    )
    .map_err(|e| format!("sandbox {sandbox_id} read local_artifact {pinned_artifact_id}: {e}"))?
    .ok_or_else(|| {
        format!("sandbox {sandbox_id} pinned artifact {pinned_artifact_id} is not registered in local_artifacts")
    })?;
    if art.sandbox_id != sandbox_id
        || art.artifact_kind != ArtifactKind::Full
        || art.artifact_origin != ArtifactOrigin::Suspend
    {
        return Err(format!(
            "sandbox {sandbox_id} local_artifact {pinned_artifact_id} ({}/{:?}/{:?}) disagrees with full suspend checkpoint pin",
            art.sandbox_id, art.artifact_kind, art.artifact_origin
        ));
    }
    Ok(())
}

/// Unified read-only post-staging skip gate (C4) invoked before any upgrade
/// mutation on both local and remote routes. Verifies plaintext layout,
/// pinned btrfs `instance/` subvolume + regular single-link non-LUKS
/// `rootfs.ext4`, unanimous execution/allocation metadata, `sandboxes` +
/// `local_artifacts` pin (pre- and post-I/O without holding SQLite lock across
/// I/O), and durable copy evidence.
///
/// Caller contract: `artifact_guard` must be the sandbox's `NodeWriteGate`
/// artifact lock and must stay held continuously from before this call until
/// the returned [`SelectedPlaintextDisk`] is consumed so a concurrent
/// same-artifact restore replay cannot swap `instance/` between identity
/// capture, the final SQLite re-check, and use.
pub(super) fn assess_plaintext_upgrade_eligibility(
    db: &crate::db::SharedConnection,
    cache_root: &Path,
    sandbox: &SandboxRow,
    artifact_guard: &super::write_gate::ArtifactWriteGuard,
    mapper_present: bool,
    durable_copy: DurableCopyEvidence<'_>,
) -> PlaintextUpgradeEligibility {
    assess_plaintext_upgrade_eligibility_with_subvolume_probe(
        db,
        cache_root,
        sandbox,
        artifact_guard,
        mapper_present,
        durable_copy,
        pinned_dir_is_btrfs_subvolume,
    )
}

fn assess_plaintext_upgrade_eligibility_with_subvolume_probe(
    db: &crate::db::SharedConnection,
    cache_root: &Path,
    sandbox: &SandboxRow,
    artifact_guard: &super::write_gate::ArtifactWriteGuard,
    mapper_present: bool,
    durable_copy: DurableCopyEvidence<'_>,
    is_btrfs_subvolume: impl FnMut(&std::fs::File) -> std::io::Result<bool>,
) -> PlaintextUpgradeEligibility {
    match check_plaintext_upgrade_eligibility(
        db,
        cache_root,
        sandbox,
        artifact_guard,
        mapper_present,
        durable_copy,
        is_btrfs_subvolume,
    ) {
        Ok((source_execution, selected_disk)) => PlaintextUpgradeEligibility::Eligible {
            source_execution,
            selected_disk,
        },
        Err(reason) => PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore { reason },
    }
}

fn check_plaintext_upgrade_eligibility(
    db: &crate::db::SharedConnection,
    cache_root: &Path,
    sandbox: &SandboxRow,
    artifact_guard: &super::write_gate::ArtifactWriteGuard,
    mapper_present: bool,
    durable_copy: DurableCopyEvidence<'_>,
    mut is_btrfs_subvolume: impl FnMut(&std::fs::File) -> std::io::Result<bool>,
) -> Result<(ExecutionMetadata, SelectedPlaintextDisk), String> {
    let id = &sandbox.id;
    if artifact_guard.sandbox_id() != id {
        return Err(format!(
            "sandbox {id} artifact lock witness belongs to {} instead of {id}",
            artifact_guard.sandbox_id()
        ));
    }
    if sandbox.volume_encryption {
        return Err(format!(
            "sandbox {id} is volume-encrypted; skipping plaintext cold-boot upgrade"
        ));
    }
    if mapper_present {
        return Err(format!(
            "sandbox {id} has conflicting active dm-mapper or loop device despite volume_encryption=false"
        ));
    }

    // 1. Require a registered full suspend checkpoint pin on the sandbox row
    // and in SQLite, and verify persisted row execution metadata (if any) is
    // neither corrupt nor drifted. Clean cross-node restores leave
    // `execution_metadata_json` NULL until launch so ordinary checkpoint
    // preparation keeps working without disk `metadata.json`; in that case
    // Step 2 requires an explicit current-version `snapshot.json` execution.
    // Release the SQLite lock before any filesystem probes run.
    if let Some(row_execution) = sandbox.execution_metadata.as_ref() {
        if row_execution.environment().is_none() {
            return Err(format!(
                "sandbox {id} row execution metadata omits environment; refusing unknown disk"
            ));
        }
        if RuntimeKind::parse(&sandbox.runtime).ok() != Some(row_execution.runtime().kind) {
            return Err(format!(
                "sandbox {id} row runtime {:?} disagrees with execution runtime {:?}",
                sandbox.runtime,
                row_execution.runtime().kind
            ));
        }
    }
    let pinned_artifact_id = sandbox.current_local_artifact_id.ok_or_else(|| {
        format!("sandbox {id} lacks a registered current_local_artifact_id checkpoint pin")
    })?;
    if sandbox.current_local_artifact_kind != Some(ArtifactKind::Full)
        || sandbox.current_local_artifact_origin != Some(ArtifactOrigin::Suspend)
    {
        return Err(format!(
            "sandbox {id} row artifact pin ({:?}/{:?}) is not a full suspend checkpoint",
            sandbox.current_local_artifact_kind, sandbox.current_local_artifact_origin
        ));
    }
    verify_pinned_suspend_artifact_in_db(
        db,
        id,
        pinned_artifact_id,
        sandbox.execution_metadata.as_ref(),
    )?;

    let sandbox_dir = open_pinned_sandbox_dir(cache_root, id)?;
    let instance_dir = open_pinned_subdir(&sandbox_dir, id, "instance")?;
    match is_btrfs_subvolume(&instance_dir) {
        Ok(true) => {}
        Ok(false) => {
            return Err(format!(
                "sandbox {id} instance/ is not a btrfs subvolume; skipping cold-boot upgrade"
            ));
        }
        Err(error) => {
            return Err(format!(
                "sandbox {id} could not verify instance/ btrfs subvolume status: {error}"
            ));
        }
    }
    let snapshot_dir = open_pinned_subdir(&sandbox_dir, id, "snapshot")?;

    for (dir, label, files) in [
        (&instance_dir, "instance", CONFLICTING_INSTANCE_FILES),
        (&snapshot_dir, "snapshot", CONFLICTING_SNAPSHOT_FILES),
    ] {
        for name in files {
            match entry_present_at(dir, name) {
                Ok(false) => {}
                Ok(true) => {
                    return Err(format!(
                        "sandbox {id} has conflicting encrypted or composite COW artifact {label}/{name}"
                    ));
                }
                Err(error) => {
                    return Err(format!(
                        "sandbox {id} could not verify absence of {label}/{name}: {error}"
                    ));
                }
            }
        }
    }

    // 2. Inspect `snapshot/snapshot.json` through the pinned `snapshot/`
    // descriptor for encryption conflicts, snapshot identity, and source
    // execution agreement.
    let snapshot_raw = read_optional_regular_file_at(
        &snapshot_dir,
        "snapshot.json",
        &format!("sandbox {id} snapshot/snapshot.json"),
    )?
    .ok_or_else(|| format!("sandbox {id} snapshot/snapshot.json missing"))?;
    let snapshot_value: serde_json::Value = serde_json::from_slice(&snapshot_raw)
        .map_err(|error| format!("sandbox {id} snapshot.json invalid: {error}"))?;
    let check_false_flag = |val: Option<&serde_json::Value>, field: &str| -> Result<(), String> {
        match val.map(serde_json::Value::as_bool) {
            None | Some(Some(false)) => Ok(()),
            Some(Some(true)) => Err(format!("sandbox {id} snapshot.json marks {field}=true")),
            Some(None) => Err(format!(
                "sandbox {id} snapshot.json has non-boolean {field}"
            )),
        }
    };
    check_false_flag(snapshot_value.get("encrypted"), "encrypted")?;
    if let Some(sbx_val) = snapshot_value.get("sandbox").filter(|v| !v.is_null()) {
        let sbx_obj = sbx_val
            .as_object()
            .ok_or_else(|| format!("sandbox {id} snapshot.json has non-object sandbox field"))?;
        check_false_flag(
            sbx_obj.get("volume_encryption"),
            "sandbox.volume_encryption",
        )?;
    }
    let snapshot_meta: crate::snapshot_upload::SnapshotMeta = serde_json::from_slice(&snapshot_raw)
        .map_err(|error| {
            format!("sandbox {id} snapshot.json missing versioned SnapshotMeta: {error}")
        })?;
    if snapshot_meta.rootfs_encryption_source.is_some() {
        return Err(format!(
            "sandbox {id} snapshot.json declares rootfs_encryption_source; refusing plaintext upgrade"
        ));
    }
    let is_btrfs_send = match snapshot_meta.rootfs_diff_format.as_deref() {
        None => false,
        Some(crate::snapshot_upload::ROOTFS_DIFF_FORMAT_BTRFS_SEND_V1) => true,
        Some(other) => {
            return Err(format!(
                "sandbox {id} snapshot.json has unsupported rootfs_diff_format {other:?}"
            ));
        }
    };
    if snapshot_meta.sandbox_id != *id {
        return Err(format!(
            "sandbox {id} snapshot.json belongs to {}",
            snapshot_meta.sandbox_id
        ));
    }
    if snapshot_meta.artifact_kind != Some(ArtifactKind::Full) {
        return Err(format!(
            "sandbox {id} snapshot.json has non-full or missing artifact_kind {:?}",
            snapshot_meta.artifact_kind
        ));
    }
    if snapshot_meta.artifact_origin != Some(ArtifactOrigin::Suspend) {
        return Err(format!(
            "sandbox {id} snapshot.json has non-suspend or missing artifact_origin {:?}",
            snapshot_meta.artifact_origin
        ));
    }
    if snapshot_meta.local_artifact_id != Some(pinned_artifact_id) {
        return Err(format!(
            "sandbox {id} snapshot.json local_artifact_id {:?} disagrees with pinned row artifact {pinned_artifact_id}",
            snapshot_meta.local_artifact_id
        ));
    }
    if snapshot_meta.version != crate::snapshot_upload::SNAPSHOT_METADATA_VERSION {
        return Err(format!(
            "sandbox {id} snapshot.json version {} is unsupported for plaintext cold-boot upgrade",
            snapshot_meta.version
        ));
    }
    if snapshot_meta.execution.is_none() {
        return Err(format!(
            "sandbox {id} snapshot.json omits explicit execution metadata; refusing unknown disk"
        ));
    }
    let host_arch = super::tail_support::host_architecture()
        .map_err(|error| format!("host architecture unavailable: {error}"))?;
    let snapshot_execution_meta = snapshot_meta
        .execution_metadata(host_arch)
        .map_err(|error| {
            format!("sandbox {id} snapshot.json execution metadata invalid: {error}")
        })?;
    let snapshot_execution = snapshot_execution_meta.execution();
    if snapshot_execution.environment().is_none() {
        return Err(format!(
            "sandbox {id} snapshot.json execution metadata omits environment; refusing unknown disk"
        ));
    }
    if RuntimeKind::parse(&sandbox.runtime).ok() != Some(snapshot_execution.runtime().kind) {
        return Err(format!(
            "sandbox {id} row runtime {:?} disagrees with snapshot.json execution runtime {:?}",
            sandbox.runtime,
            snapshot_execution.runtime().kind
        ));
    }
    if RuntimeKind::parse(&snapshot_meta.source.runtime).ok()
        != Some(snapshot_execution.runtime().kind)
    {
        return Err(format!(
            "sandbox {id} snapshot.json source.runtime {:?} disagrees with snapshot.json execution runtime {:?}",
            snapshot_meta.source.runtime,
            snapshot_execution.runtime().kind
        ));
    }
    if let Some(row_execution) = sandbox.execution_metadata.as_ref()
        && row_execution != snapshot_execution
    {
        return Err(format!(
            "sandbox {id} row execution ({:?}) disagrees with snapshot.json ({:?})",
            row_execution.environment(),
            snapshot_execution.environment()
        ));
    }
    let source_execution = snapshot_execution;

    // 3. Inspect optional `snapshot/runtime.json` when present (clean remote
    // staging and ordinary suspend checkpoints omit it and rely on versioned
    // `snapshot.json`); reject symlinks, special files, unreadable, malformed,
    // or disagreeing overrides (including allocation metadata mismatches).
    if let Some(runtime_raw) = read_optional_regular_file_at(
        &snapshot_dir,
        "runtime.json",
        &format!("sandbox {id} snapshot/runtime.json"),
    )? {
        let runtime_execution_meta = serde_json::from_slice::<
            pplx_space_execution_spec::SnapshotExecutionMetadata,
        >(&runtime_raw)
        .map_err(|error| format!("sandbox {id} snapshot/runtime.json invalid: {error}"))?;
        let runtime_execution = runtime_execution_meta.execution();
        if runtime_execution.environment().is_none() || source_execution != runtime_execution {
            return Err(format!(
                "sandbox {id} execution ({:?}) disagrees with snapshot/runtime.json ({:?})",
                source_execution.environment(),
                runtime_execution.environment()
            ));
        }
        if !snapshot_execution_meta.same_artifact_identity(&runtime_execution_meta) {
            return Err(format!(
                "sandbox {id} snapshot/runtime.json allocation metadata disagrees with snapshot.json"
            ));
        }
    }

    // 4. Verify `metadata.json` when present through the pinned sandbox
    // descriptor so symlinks, special files, or conflicting metadata fail closed.
    if let Some(raw) = read_optional_regular_file_at(
        &sandbox_dir,
        "metadata.json",
        &format!("sandbox {id} metadata.json"),
    )? {
        let artifact: SandboxArtifactMetadata = serde_json::from_slice(&raw)
            .map_err(|error| format!("sandbox {id} source metadata.json invalid: {error}"))?;
        if artifact.sandbox_id.to_string() != *id {
            return Err(format!(
                "sandbox {id} source metadata belongs to {}",
                artifact.sandbox_id
            ));
        }
        if artifact.execution.environment().is_none()
            || source_execution != &artifact.execution
            || artifact.cpu_budget != snapshot_execution_meta.cpu_budget()
            || artifact.guest_memory != snapshot_execution_meta.guest_memory()
        {
            return Err(format!(
                "sandbox {id} disk metadata.json disagrees with checkpoint execution or allocation"
            ));
        }
    }

    let catalog =
        CompiledEnvironment::cached_for_architecture(source_execution.guest().architecture)
            .map_err(|error| format!("compiled catalog unavailable: {error}"))?;
    let compiled =
        CompiledEnvironment::of_execution(catalog, source_execution).ok_or_else(|| {
            format!("sandbox {id} source execution does not match a known compiled environment")
        })?;
    compiled
        .definition()
        .check_execution(source_execution)
        .map_err(|error| {
            format!("sandbox {id} source execution violates compiled environment contract: {error}")
        })?;

    // 5. Require durable copy evidence bound to the pinned checkpoint before
    //    any upgrade mutation.
    if !durable_copy.is_satisfied_for(pinned_artifact_id) {
        return Err(format!(
            "sandbox {id} lacks durable copy evidence for pinned artifact {pinned_artifact_id} (no matching staged_remote_uri, backup_completed_at, or C2 local backup)"
        ));
    }

    // 6. Verify the canonical standalone regular plaintext disk file through
    //    the already-pinned `instance/` descriptor (rejecting symlinks,
    //    hard-links, oversized/empty disks, missing/mismatched logical
    //    capacity, and LUKS magic). For btrfs-send checkpoints, `rootfs_size_bytes`
    //    is the stream length and is never treated as logical disk capacity.
    let selected_disk = open_selected_plaintext_disk_in(&instance_dir, id)?;
    let mut verified_capacity = false;
    if !is_btrfs_send && let Some(expected_len) = snapshot_meta.rootfs_size_bytes {
        if selected_disk.len != expected_len {
            return Err(format!(
                "sandbox {id} instance/rootfs.ext4 length ({}) disagrees with full snapshot.json rootfs_size_bytes ({expected_len})",
                selected_disk.len
            ));
        }
        verified_capacity = true;
    }
    for (label, mib, checkpoint_recorded) in [
        (
            "snapshot.json source.rootfs_size_mib",
            snapshot_meta.source.rootfs_size_mib,
            true,
        ),
        ("sandbox row rootfs_size_mb", sandbox.rootfs_size_mb, false),
    ] {
        if let Some(mib) = mib {
            let expected = pplx_space_sandbox_model::sandbox_storage::validate_rootfs_mib(mib)
                .map_err(|error| format!("sandbox {id} {label} ({mib} MiB) is invalid: {error}"))?
                .as_bytes();
            if selected_disk.len != expected {
                return Err(format!(
                    "sandbox {id} instance/rootfs.ext4 length ({}) disagrees with {label} ({mib} MiB = {expected} bytes)",
                    selected_disk.len
                ));
            }
            // Orphan recovery can synthesize `sandboxes.rootfs_size_mb` from
            // `instance/rootfs.ext4` itself (`cache_cleanup.rs`), so row-only
            // size must agree when present but never satisfies capacity alone.
            if checkpoint_recorded {
                verified_capacity = true;
            }
        }
    }
    if !verified_capacity {
        return Err(format!(
            "sandbox {id} lacks authoritative logical rootfs capacity evidence to verify instance/rootfs.ext4 length ({})",
            selected_disk.len
        ));
    }

    // 7. Re-verify the pinned checkpoint under a short SQLite lock after
    //    filesystem inspection so a concurrent state or pin transition cannot
    //    slip past the read-only gate.
    verify_pinned_suspend_artifact_in_db(
        db,
        id,
        pinned_artifact_id,
        sandbox.execution_metadata.as_ref(),
    )?;

    Ok((source_execution.clone(), selected_disk))
}

#[cfg(test)]
mod eligibility_tests;
#[cfg(test)]
mod tests;
