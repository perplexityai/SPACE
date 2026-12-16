//! Ordinary suspended restore that cold-boots the checkpoint's disk under an
//! explicit target execution environment without restoring VM memory or
//! mutating the source checkpoint.

use std::collections::HashMap;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock, Weak};

use pplx_space_execution_spec::{EnvironmentReference, ExecutionMetadata};
use pplx_space_node_mgr_client::proto::{
    CreateBtrfsSnapshotRequest, DeleteBtrfsSnapshotRequest, RestoreInstanceSnapshotRequest,
};
use pplx_space_snapshot_model::LocalArtifactId;
use serde::{Deserialize, Serialize};
use tonic::Status;
use uuid::Uuid;

use super::{
    SandboxManagerService,
    cleanup_support::{CleanupLockTryResult, read_node_execution_fence},
    create_support::SUSPEND_CHECKPOINT,
    environment_selection,
    tail_support::connect_node,
};
use crate::node_manager_transport::NodeManagerGrpcClient;
use crate::state::SandboxState;

/// Checkpoint token carried on `StartRequest.checkpoint` for `ColdBootRestore`.
/// Distinct from [`SUSPEND_CHECKPOINT`] so older shims and sandbox-managers
/// reject the request fail-closed instead of silently resuming memory.
pub(super) const SUSPEND_COLD_BOOT_CHECKPOINT: &str = "suspend-cold-boot";

/// Deterministic internal btrfs snapshot name (under
/// `INTERNAL_OPERATION_SNAPSHOT_PREFIX`) used to preserve `instance/` across a
/// cold-boot restore attempt so both returned errors and worker crashes roll
/// back cleanly to the pre-boot disk.
const PRESERVED_SNAPSHOT_NAME: &str = "d-operation-cold-boot-restore";
const PRESERVED_METADATA_FILE: &str = ".cold-boot-restore-metadata.json";
const PRESERVED_ARMED_FILE: &str = ".cold-boot-restore-armed.json";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
struct SnapshotDirIdentity {
    dev: u64,
    ino: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SnapshotDirIdentityProbe {
    Present(SnapshotDirIdentity),
    NotFound,
    NonDir,
}

fn probe_snapshot_dir_identity(path: &Path) -> std::io::Result<SnapshotDirIdentityProbe> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) if meta.is_dir() => Ok(SnapshotDirIdentityProbe::Present(SnapshotDirIdentity {
            dev: meta.dev(),
            ino: meta.ino(),
        })),
        Ok(_) => Ok(SnapshotDirIdentityProbe::NonDir),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            Ok(SnapshotDirIdentityProbe::NotFound)
        }
        Err(error) => Err(error),
    }
}

fn probe_snapshot_vmstate_sha256(snapshot_dir: &Path) -> std::io::Result<Option<String>> {
    use sha2::{Digest, Sha256};
    use std::io::Read;

    let vmstate_path = snapshot_dir.join("vmstate");
    let mut file = match std::fs::File::open(&vmstate_path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    let mut hasher = Sha256::new();
    let mut buf = [0_u8; 64 * 1024];
    loop {
        let read = file.read(&mut buf)?;
        if read == 0 {
            break;
        }
        let Some(chunk) = buf.get(..read) else {
            break;
        };
        hasher.update(chunk);
    }
    let digest = hasher.finalize();
    Ok(Some(digest.iter().map(|b| format!("{b:02x}")).collect()))
}

/// Armed rollback sidecar written before mutating `instance/` or SQLite
/// `execution_metadata`, and removed as soon as the attempt reaches `Started`.
/// Binding it to `checkpoint_local_artifact_id` ensures a stale backup left
/// behind by a crash or failed delete after `Started` can never roll back a
/// later suspend/restore cycle on the new environment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct ArmedColdBootRollback {
    #[serde(default)]
    attempt_id: Option<Uuid>,
    #[serde(default)]
    execution_generation: Option<pplx_space_sandbox_model::ExecutionGeneration>,
    #[serde(default)]
    target_environment: Option<EnvironmentReference>,
    checkpoint_local_artifact_id: Option<LocalArtifactId>,
    #[serde(default)]
    checkpoint_storage_uri: Option<String>,
    #[serde(default)]
    snapshot_dir_identity: Option<SnapshotDirIdentity>,
    /// Content fingerprint of `snapshot/vmstate` at arming time, paired with
    /// `snapshot_dir_identity` so a URI-only retry without a request URI can
    /// prove the exact staged checkpoint is still on disk without relying
    /// solely on directory `(dev, ino)` (which Btrfs subvolume roots can share).
    #[serde(default)]
    snapshot_vmstate_sha256: Option<String>,
    /// Whether sandbox-root `metadata.json` existed before this attempt mutated
    /// local state; `Some(false)` removes any partial E1 `metadata.json` on
    /// rollback so a failed fresh cross-node cold boot restores clean absence.
    #[serde(default)]
    metadata_existed: Option<bool>,
    /// Whether `instance/` existed before this attempt mutated local state;
    /// `Some(false)` moves aside any partial E1 `instance/` created by a failed
    /// cold boot so the next ordinary E0 restore cannot inherit E1 disk writes.
    #[serde(default)]
    instance_existed: Option<bool>,
    /// Durable proof that this cold-boot attempt reached a committed state
    /// (`Started` or `Paused`). Once set, rollback never undoes disk state, and
    /// startup/periodic settlement can finish retiring the backup even if
    /// runtime-exit cleanup transitions the row to `Stopped` after a transient
    /// fence-busy or rename failure.
    #[serde(default)]
    committed: bool,
    previous_execution: Option<ExecutionMetadata>,
}

/// Per-sandbox gate serializing backup arming, rollback, and deferred
/// post-commit discard so a delayed finalizer can never race with or delete a
/// subsequent `ColdBootRestore` attempt's preserved snapshot.
fn cold_boot_backup_lock(sandbox_id: &str) -> Arc<tokio::sync::Mutex<()>> {
    static LOCKS: OnceLock<std::sync::Mutex<HashMap<String, Weak<tokio::sync::Mutex<()>>>>> =
        OnceLock::new();
    let map = LOCKS.get_or_init(|| std::sync::Mutex::new(HashMap::new()));
    let mut guard = map.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(existing) = guard.get(sandbox_id).and_then(Weak::upgrade) {
        return existing;
    }
    guard.retain(|_, weak| weak.strong_count() > 0);
    let lock = Arc::new(tokio::sync::Mutex::new(()));
    guard.insert(sandbox_id.to_string(), Arc::downgrade(&lock));
    lock
}

/// Whether `checkpoint` selects the suspended-checkpoint restore pipeline
/// (ordinary RAM resume or `ColdBootRestore`).
pub(super) fn is_suspend_checkpoint(checkpoint: &str) -> bool {
    checkpoint == SUSPEND_CHECKPOINT || checkpoint == SUSPEND_COLD_BOOT_CHECKPOINT
}

/// Validate `StartRequest.cold_boot_target_environment` against `checkpoint`
/// and `target_state`. Fails closed on any mismatch or malformed reference.
pub(super) fn parse_cold_boot_target_environment(
    checkpoint: &str,
    target_state: SandboxState,
    raw: Option<&str>,
) -> Result<Option<EnvironmentReference>, Status> {
    let trimmed = raw.map(str::trim).filter(|value| !value.is_empty());
    if checkpoint != SUSPEND_COLD_BOOT_CHECKPOINT {
        if trimmed.is_some() {
            return Err(Status::invalid_argument(format!(
                "cold_boot_target_environment requires checkpoint '{SUSPEND_COLD_BOOT_CHECKPOINT}'"
            )));
        }
        return Ok(None);
    }
    if target_state != SandboxState::Started {
        return Err(Status::invalid_argument(format!(
            "checkpoint '{SUSPEND_COLD_BOOT_CHECKPOINT}' requires target_state=STARTED"
        )));
    }
    let Some(value) = trimmed else {
        return Err(Status::invalid_argument(format!(
            "checkpoint '{SUSPEND_COLD_BOOT_CHECKPOINT}' requires cold_boot_target_environment"
        )));
    };
    let target = value.parse::<EnvironmentReference>().map_err(|error| {
        Status::invalid_argument(format!(
            "invalid cold_boot_target_environment '{value}': {error}"
        ))
    })?;
    Ok(Some(target))
}

fn preserved_metadata_path(cache_root: &Path, sandbox_id: &str) -> PathBuf {
    cache_root.join(sandbox_id).join(PRESERVED_METADATA_FILE)
}

fn preserved_armed_path(cache_root: &Path, sandbox_id: &str) -> PathBuf {
    cache_root.join(sandbox_id).join(PRESERVED_ARMED_FILE)
}

fn preserved_snapshot_path(cache_root: &Path, sandbox_id: &str) -> PathBuf {
    cache_root
        .join(sandbox_id)
        .join("snapshots")
        .join(PRESERVED_SNAPSHOT_NAME)
}

fn select_cold_boot_component(
    target: EnvironmentReference,
    producer_execution: &ExecutionMetadata,
) -> Result<Option<pplx_space_execution_spec::ArtifactComponentMetadata>, Status> {
    let Some(kernel_comp) = producer_execution.components().first() else {
        return Ok(None);
    };
    if let Some(digest) = kernel_comp.digest {
        let is_stock = pplx_space_execution_catalog::catalog::is_compiled_kernel_digest(digest)
            .map_err(|error| {
                Status::failed_precondition(format!(
                    "cold-boot restore kernel catalog check failed: {error}"
                ))
            })?;
        if is_stock {
            return Ok(None);
        }
        let env =
            environment_selection::compiled_custom_kernel_environment(target).ok_or_else(|| {
                Status::failed_precondition(
                    "cold-boot restore target does not allow custom kernel preservation",
                )
            })?;
        let exec = env
            .cold_boot_execution(producer_execution)
            .map_err(|error| {
                Status::failed_precondition(format!(
                    "cold-boot restore cannot preserve custom kernel: {error}"
                ))
            })?;
        return Ok(exec.components().first().cloned());
    }
    if let Some(version) = kernel_comp.version.as_ref() {
        let is_stock_version = pplx_space_execution_catalog::catalog::compiled_kernel_pins()
            .map_err(|error| {
                Status::failed_precondition(format!(
                    "cold-boot restore kernel catalog check failed: {error}"
                ))
            })?
            .iter()
            .any(|pin| pin.version == *version);
        if !is_stock_version {
            return Err(Status::failed_precondition(
                "cold-boot restore cannot preserve unhashed custom kernel",
            ));
        }
    }
    Ok(None)
}

/// Resolve the exact target execution environment for `ColdBootRestore` against
/// the checkpoint's verified `producer_execution`. Fails closed before any
/// mutation if the move is not a certified compiled-catalog upgrade edge, the
/// target is missing, incompatible with the disk's guest, or cannot preserve a
/// pinned/custom guest kernel.
pub(super) async fn resolve_cold_boot_target(
    node_client: &mut NodeManagerGrpcClient,
    target: EnvironmentReference,
    producer_execution: &ExecutionMetadata,
) -> Result<ExecutionMetadata, Status> {
    super::runtime_upgrade::check_certified_upgrade_edge(producer_execution, target)?;
    let boot = select_cold_boot_component(target, producer_execution)?;
    let resolved = environment_selection::resolve_exact(node_client, target, boot.as_ref())
        .await?
        .execution;
    if resolved.guest() != producer_execution.guest() {
        return Err(Status::failed_precondition(
            "cold-boot target guest differs from checkpoint guest",
        ));
    }
    Ok(resolved)
}

fn remove_sidecar_file(sandbox_id: &str, path: &Path) {
    if let Err(error) = std::fs::remove_file(path)
        && error.kind() != std::io::ErrorKind::NotFound
    {
        tracing::warn!(
            sandbox_id,
            path = %path.display(),
            %error,
            "failed to remove preserved cold-boot sidecar"
        );
    }
}

fn write_metadata_file_atomic(path: &Path, contents: &[u8]) -> std::io::Result<()> {
    use std::io::Write;

    let parent = path.parent().ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "metadata atomic write path has no parent",
        )
    })?;
    let mut temporary = tempfile::NamedTempFile::new_in(parent)?;
    temporary.write_all(contents)?;
    temporary.as_file().sync_all()?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        temporary
            .as_file()
            .set_permissions(std::fs::Permissions::from_mode(0o660))?;
    }
    temporary.persist(path).map_err(|error| error.error)?;
    #[cfg(target_os = "linux")]
    {
        std::fs::File::open(parent)?.sync_all()?;
    }
    Ok(())
}

/// Preserve local `instance/` (via read-only btrfs snapshot when present),
/// `metadata.json`, and prior SQLite `execution_metadata` before the first
/// mutation of a `ColdBootRestore` attempt. Uses the worker row's own
/// `current_local_artifact_id` (not remote producer snapshot metadata) and/or
/// `checkpoint_storage_uri` so arming and recovery compare the exact same
/// checkpoint identity, and publishes the armed rollback marker only after any
/// stale snapshot is cleared and this attempt's own snapshot (when `instance/`
/// exists) has succeeded.
pub(super) async fn preserve_before_cold_boot(
    service: &SandboxManagerService,
    node_client: &mut NodeManagerGrpcClient,
    sandbox: &crate::db::SandboxRow,
    execution_generation: Option<pplx_space_sandbox_model::ExecutionGeneration>,
    target_environment: Option<EnvironmentReference>,
    checkpoint_storage_uri: Option<&str>,
) -> Result<Uuid, Status> {
    let effective_artifact_id = sandbox.current_local_artifact_id;
    let effective_storage_uri = checkpoint_storage_uri
        .map(str::trim)
        .filter(|uri| !uri.is_empty());
    if effective_artifact_id.is_none() && effective_storage_uri.is_none() {
        return Err(Status::failed_precondition(
            "cold-boot restore requires a stable checkpoint identity before mutating disk",
        ));
    }

    let lock = cold_boot_backup_lock(&sandbox.id);
    let _backup_guard = lock.lock().await;
    let cache_root = service.cache_root();
    let sandbox_dir = cache_root.join(&sandbox.id);
    std::fs::create_dir_all(&sandbox_dir).map_err(|error| {
        Status::internal(format!(
            "create sandbox cache dir {}: {error}",
            sandbox_dir.display()
        ))
    })?;

    // Always clear any stale preserved snapshot left by an earlier attempt
    // before publishing an armed marker, even when `instance/` is absent.
    match node_client
        .delete_btrfs_snapshot(DeleteBtrfsSnapshotRequest {
            sandbox_id: sandbox.id.clone(),
            snapshot_name: PRESERVED_SNAPSHOT_NAME.to_string(),
        })
        .await
    {
        Ok(_) => {}
        Err(status) if status.code() == tonic::Code::NotFound => {}
        Err(status) => return Err(status),
    }

    let metadata_path = sandbox_dir.join("metadata.json");
    let metadata_existed = metadata_path.exists();
    if metadata_existed {
        let bytes = std::fs::read(&metadata_path).map_err(|error| {
            Status::failed_precondition(format!("read {}: {error}", metadata_path.display()))
        })?;
        crate::snapshot_scheduler::write_file_atomic(
            preserved_metadata_path(cache_root, &sandbox.id),
            &bytes,
        )
        .map_err(|error| Status::internal(format!("preserve metadata.json: {error}")))?;
    } else {
        remove_sidecar_file(
            &sandbox.id,
            &preserved_metadata_path(cache_root, &sandbox.id),
        );
    }

    let instance_dir = sandbox_dir.join("instance");
    let instance_existed = instance_dir.exists();
    if instance_existed {
        node_client
            .create_btrfs_snapshot(CreateBtrfsSnapshotRequest {
                sandbox_id: sandbox.id.clone(),
                snapshot_name: PRESERVED_SNAPSHOT_NAME.to_string(),
                writable: false,
                execution_fence: read_node_execution_fence(&service.db, &sandbox.id)?
                    .map(Into::into),
            })
            .await?;
    }

    let snapshot_dir =
        super::suspend_snapshot_publication::canonical_suspend_snapshot_dir(&sandbox_dir);
    let snapshot_dir_identity = match probe_snapshot_dir_identity(&snapshot_dir) {
        Ok(SnapshotDirIdentityProbe::Present(identity)) => Some(identity),
        Ok(SnapshotDirIdentityProbe::NotFound | SnapshotDirIdentityProbe::NonDir) => None,
        Err(error) => {
            return Err(Status::internal(format!(
                "inspect snapshot directory before cold-boot: {error}"
            )));
        }
    };
    let snapshot_vmstate_sha256 =
        probe_snapshot_vmstate_sha256(&snapshot_dir).map_err(|error| {
            Status::internal(format!(
                "fingerprint snapshot vmstate before cold-boot: {error}"
            ))
        })?;
    let attempt_id = Uuid::now_v7();
    let armed = ArmedColdBootRollback {
        attempt_id: Some(attempt_id),
        execution_generation,
        target_environment,
        checkpoint_local_artifact_id: effective_artifact_id,
        checkpoint_storage_uri: effective_storage_uri.map(str::to_string),
        snapshot_dir_identity,
        snapshot_vmstate_sha256,
        metadata_existed: Some(metadata_existed),
        instance_existed: Some(instance_existed),
        committed: false,
        previous_execution: sandbox.execution_metadata.clone(),
    };
    let armed_bytes = serde_json::to_vec(&armed)
        .map_err(|error| Status::internal(format!("serialize armed rollback sidecar: {error}")))?;
    crate::snapshot_scheduler::write_file_atomic(
        preserved_armed_path(cache_root, &sandbox.id),
        &armed_bytes,
    )
    .map_err(|error| Status::internal(format!("preserve armed rollback sidecar: {error}")))?;

    Ok(attempt_id)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RollbackStorageUri<'a> {
    /// Verified storage URI after remote staging succeeded on this worker.
    Staged(&'a str),
    /// Unstaged request URI before remote staging completes; can authorize
    /// rollback on an exact match, but never disarms a different checkpoint's
    /// backup before the replacement checkpoint is staged.
    UnstagedRequest(&'a str),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ColdBootRollbackOutcome {
    Settled,
    KeptArmed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ColdBootRollbackDecision {
    Rollback,
    DiscardStale,
    KeepArmed,
}

fn classify_cold_boot_rollback(
    armed: Option<&ArmedColdBootRollback>,
    current_local_artifact_id: Option<LocalArtifactId>,
    current_storage_uri: Option<RollbackStorageUri<'_>>,
    current_snapshot_dir_identity: Option<SnapshotDirIdentity>,
    current_vmstate_sha256: Option<&str>,
) -> ColdBootRollbackDecision {
    let Some(record) = armed else {
        return ColdBootRollbackDecision::DiscardStale;
    };
    if record.committed {
        return ColdBootRollbackDecision::DiscardStale;
    }
    if let Some(armed_local_id) = record.checkpoint_local_artifact_id {
        return match current_local_artifact_id {
            Some(current_id) if current_id == armed_local_id => ColdBootRollbackDecision::Rollback,
            Some(_) => ColdBootRollbackDecision::DiscardStale,
            // Never discard an armed local-pin backup when the caller has no
            // local pin yet (even if a storage URI is present).
            None => ColdBootRollbackDecision::KeepArmed,
        };
    }
    let Some(armed_uri) = record.checkpoint_storage_uri.as_deref() else {
        return ColdBootRollbackDecision::DiscardStale;
    };
    // URI-only armed record: only a verified staged storage URI mismatch proves
    // a replacement checkpoint is installed and allows discarding the backup.
    // An unstaged request URI mismatch keeps the backup armed until staging
    // completes; a local pin alone also fails closed as KeepArmed. When a
    // local-only retry carries neither a local pin nor a request URI, allow
    // rollback only when BOTH the staged `snapshot/` directory identity AND the
    // `snapshot/vmstate` SHA-256 content fingerprint match the armed attempt.
    match current_storage_uri {
        Some(RollbackStorageUri::Staged(uri)) if uri != armed_uri => {
            ColdBootRollbackDecision::DiscardStale
        }
        Some(RollbackStorageUri::UnstagedRequest(uri)) if uri != armed_uri => {
            ColdBootRollbackDecision::KeepArmed
        }
        Some(RollbackStorageUri::Staged(_) | RollbackStorageUri::UnstagedRequest(_)) => {
            if current_local_artifact_id.is_none() {
                ColdBootRollbackDecision::Rollback
            } else {
                ColdBootRollbackDecision::KeepArmed
            }
        }
        None => {
            if current_local_artifact_id.is_none()
                && record.snapshot_dir_identity.is_some()
                && record.snapshot_dir_identity == current_snapshot_dir_identity
                && record.snapshot_vmstate_sha256.is_some()
                && record.snapshot_vmstate_sha256.as_deref() == current_vmstate_sha256
            {
                ColdBootRollbackDecision::Rollback
            } else {
                ColdBootRollbackDecision::KeepArmed
            }
        }
    }
}

/// Restore preserved local `instance/`, `metadata.json`, and SQLite execution
/// metadata if a previous `ColdBootRestore` attempt failed or crashed before
/// reaching `Started`. Only rolls back when an armed sidecar is present and
/// matches the sandbox's current checkpoint artifact; any proven stale snapshot
/// left behind after a committed `Started` transition is discarded without
/// touching `instance/`, while ambiguous calls leave the armed sidecar intact.
pub(super) async fn rollback_interrupted_cold_boot_restore(
    service: &SandboxManagerService,
    sandbox: &crate::db::SandboxRow,
    current_storage_uri: Option<RollbackStorageUri<'_>>,
) -> Result<ColdBootRollbackOutcome, Status> {
    let lock = cold_boot_backup_lock(&sandbox.id);
    let _backup_guard = lock.lock().await;
    let cache_root = service.cache_root();
    let sandbox_id = &sandbox.id;
    let snap_path = preserved_snapshot_path(cache_root, sandbox_id);
    let meta_path = preserved_metadata_path(cache_root, sandbox_id);
    let armed_path = preserved_armed_path(cache_root, sandbox_id);

    let armed = if armed_path.exists() {
        let bytes = std::fs::read(&armed_path)
            .map_err(|error| Status::internal(format!("read armed rollback sidecar: {error}")))?;
        let parsed: ArmedColdBootRollback = serde_json::from_slice(&bytes)
            .map_err(|error| Status::internal(format!("decode armed rollback sidecar: {error}")))?;
        Some(parsed)
    } else {
        None
    };

    let (current_snapshot_dir_identity, current_vmstate_sha256) = if current_storage_uri.is_none()
        && sandbox.current_local_artifact_id.is_none()
        && armed.as_ref().is_some_and(|record| {
            !record.committed
                && record.checkpoint_local_artifact_id.is_none()
                && record.checkpoint_storage_uri.is_some()
        }) {
        let snapshot_dir = super::suspend_snapshot_publication::canonical_suspend_snapshot_dir(
            &cache_root.join(sandbox_id),
        );
        let dir_id = match probe_snapshot_dir_identity(&snapshot_dir) {
            Ok(SnapshotDirIdentityProbe::Present(identity)) => Some(identity),
            Ok(SnapshotDirIdentityProbe::NotFound | SnapshotDirIdentityProbe::NonDir) => None,
            Err(error) => {
                return Err(Status::internal(format!(
                    "inspect snapshot directory during cold-boot rollback: {error}"
                )));
            }
        };
        let vmstate_sha = probe_snapshot_vmstate_sha256(&snapshot_dir).map_err(|error| {
            Status::internal(format!(
                "fingerprint snapshot vmstate during cold-boot rollback: {error}"
            ))
        })?;
        (dir_id, vmstate_sha)
    } else {
        (None, None)
    };

    match classify_cold_boot_rollback(
        armed.as_ref(),
        sandbox.current_local_artifact_id,
        current_storage_uri,
        current_snapshot_dir_identity,
        current_vmstate_sha256.as_deref(),
    ) {
        ColdBootRollbackDecision::Rollback => {}
        ColdBootRollbackDecision::DiscardStale => {
            discard_preserved_cold_boot_locked(cache_root, &service.node_manager, sandbox_id).await;
            return Ok(ColdBootRollbackOutcome::Settled);
        }
        ColdBootRollbackDecision::KeepArmed => {
            return Ok(ColdBootRollbackOutcome::KeptArmed);
        }
    }

    // Replay-safe rollback: restore `instance/`, `metadata.json`, and SQLite
    // BEFORE removing `armed_path`, `meta_path`, or `snap_path`. If any step
    // fails or the process stops mid-rollback, all rollback inputs remain on
    // disk so a retry can replay every step cleanly.
    if snap_path.exists() {
        let mut node_client = connect_node(&service.node_manager)
            .await
            .map_err(|e| Status::internal(format!("cannot connect to node-manager: {e}")))?;
        node_client
            .restore_instance_snapshot(RestoreInstanceSnapshotRequest {
                sandbox_id: sandbox_id.to_string(),
                snapshot_name: PRESERVED_SNAPSHOT_NAME.to_string(),
                execution_fence: read_node_execution_fence(&service.db, sandbox_id)?
                    .map(Into::into),
            })
            .await?;
    } else if armed.as_ref().and_then(|record| record.instance_existed) == Some(false) {
        let sandbox_dir = cache_root.join(sandbox_id);
        let live_instance_dir = sandbox_dir.join("instance");
        if live_instance_dir.exists() {
            let lane = super::suspend_snapshot_publication::suspend_snapshot_staging_parent_dir(
                &sandbox_dir,
            );
            let garbage =
                super::suspend_snapshot_publication::garbage_suspend_snapshot_dir(&sandbox_dir);
            match std::fs::create_dir_all(&lane)
                .and_then(|()| std::fs::rename(&live_instance_dir, &garbage))
            {
                Ok(()) => {
                    drop(super::recovery::staging_cleanup::reclaim_garbage_now(
                        sandbox_id.to_string(),
                        garbage,
                        service.node_manager.clone(),
                    ));
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => {
                    return Err(Status::internal(format!(
                        "retire partial cold-boot instance/: {error}"
                    )));
                }
            }
        }
    }

    let live_metadata_path = cache_root.join(sandbox_id).join("metadata.json");
    match armed.as_ref().and_then(|record| record.metadata_existed) {
        Some(false) => match std::fs::remove_file(&live_metadata_path) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(Status::internal(format!(
                    "remove partial cold-boot metadata.json: {error}"
                )));
            }
        },
        Some(true) => {
            let bytes = std::fs::read(&meta_path).map_err(|error| {
                Status::internal(format!("read preserved metadata.json: {error}"))
            })?;
            write_metadata_file_atomic(&live_metadata_path, &bytes)
                .map_err(|error| Status::internal(format!("restore metadata.json: {error}")))?;
        }
        None if meta_path.exists() => {
            let bytes = std::fs::read(&meta_path).map_err(|error| {
                Status::internal(format!("read preserved metadata.json: {error}"))
            })?;
            write_metadata_file_atomic(&live_metadata_path, &bytes)
                .map_err(|error| Status::internal(format!("restore metadata.json: {error}")))?;
        }
        None => {}
    }

    {
        let db = service.db_conn()?;
        match armed.and_then(|record| record.previous_execution) {
            Some(execution) => {
                crate::db::upsert_sandbox_execution_metadata(&db, sandbox_id, &execution).map_err(
                    |error| Status::internal(format!("restore prior execution metadata: {error}")),
                )?;
            }
            None => {
                crate::db::clear_sandbox_execution_metadata(&db, sandbox_id).map_err(|error| {
                    Status::internal(format!("clear aborted execution metadata: {error}"))
                })?;
            }
        }
    }

    // All restored state is now durable: disarm first so a crash during sidecar
    // cleanup cannot trigger a redundant rollback, then reclaim backup inputs.
    remove_sidecar_file(sandbox_id, &armed_path);
    remove_sidecar_file(sandbox_id, &meta_path);
    if snap_path.exists() {
        discard_preserved_cold_boot_locked(cache_root, &service.node_manager, sandbox_id).await;
    }

    Ok(ColdBootRollbackOutcome::Settled)
}

pub(super) fn is_committed_cold_boot_state(state: crate::state::SandboxStatus) -> bool {
    state.is_unowned(SandboxState::Started) || state.is_unowned(SandboxState::Paused)
}

pub(super) fn is_settleable_cold_boot_state(state: crate::state::SandboxStatus) -> bool {
    is_committed_cold_boot_state(state) || state.is_unowned(SandboxState::Stopped)
}

fn mark_cold_boot_committed_locked(
    cache_root: &Path,
    sandbox_id: &str,
    record: &mut ArmedColdBootRollback,
) -> bool {
    if record.committed {
        return true;
    }
    let mut updated = record.clone();
    updated.committed = true;
    match serde_json::to_vec(&updated).and_then(|bytes| {
        crate::snapshot_scheduler::write_file_atomic(
            preserved_armed_path(cache_root, sandbox_id),
            &bytes,
        )
        .map_err(serde_json::Error::io)
    }) {
        Ok(()) => {
            record.committed = true;
            true
        }
        Err(error) => {
            tracing::warn!(
                sandbox_id,
                %error,
                "failed to persist committed flag on armed cold-boot marker"
            );
            false
        }
    }
}

/// Persist durable commit proof before `MarkStopped` cleanup transitions a
/// `Started`/`Paused` row to `Stopping`/`Stopped`, closing the race where Stop
/// or periodic exit recovery lands between `complete_restore_and_mark_final`
/// and `discard_preserved_cold_boot`. Fails closed (`Unavailable`) if the armed
/// marker cannot be inspected or updated so `MarkStopped` never erases the sole
/// `Started`/`Paused` evidence while `committed: true` isn't durably persisted.
/// Must be called while the caller holds the sandbox cleanup fence.
pub(super) async fn record_committed_before_stop(
    service: &SandboxManagerService,
    sandbox_id: &str,
) -> Result<(), Status> {
    let cache_root = service.cache_root();
    let armed_path = preserved_armed_path(cache_root, sandbox_id);
    match std::fs::symlink_metadata(&armed_path) {
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => {
            return Err(Status::unavailable(format!(
                "inspect armed cold-boot marker before stop: {error}"
            )));
        }
    }
    let lock = cold_boot_backup_lock(sandbox_id);
    let _backup_guard = lock.lock().await;
    let bytes = match std::fs::read(&armed_path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => {
            return Err(Status::unavailable(format!(
                "read armed cold-boot marker before stop: {error}"
            )));
        }
    };
    let mut record: ArmedColdBootRollback = serde_json::from_slice(&bytes).map_err(|error| {
        Status::unavailable(format!(
            "decode armed cold-boot marker before stop: {error}"
        ))
    })?;
    if record.committed {
        return Ok(());
    }
    let live_row = match service.lookup_sandbox(sandbox_id) {
        Ok(row) => row,
        Err(status) if status.code() == tonic::Code::NotFound => return Ok(()),
        Err(status) => {
            return Err(Status::unavailable(format!(
                "lookup sandbox before stop commit proof: {}",
                status.message()
            )));
        }
    };
    if is_committed_cold_boot_state(live_row.state)
        && let Some(live_gen) = live_row.space_api_route_identity.execution_generation
        && record.execution_generation == Some(live_gen)
        && record.target_environment.is_none_or(|armed_target| {
            live_row
                .execution_metadata
                .as_ref()
                .and_then(pplx_space_execution_spec::ExecutionMetadata::environment)
                == Some(armed_target)
        })
        && !mark_cold_boot_committed_locked(cache_root, sandbox_id, &mut record)
    {
        return Err(Status::unavailable(
            "failed to persist cold-boot commit proof before stopping; retry",
        ));
    }
    Ok(())
}

pub(super) fn has_armed_cold_boot_backup(cache_root: &Path, sandbox_id: &str) -> bool {
    match std::fs::symlink_metadata(preserved_armed_path(cache_root, sandbox_id)) {
        Ok(_) => true,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
        // Fail closed on ambiguous I/O errors so warm-start never uses
        // potentially unsettled E0 state when the marker cannot be read.
        Err(_) => true,
    }
}

/// Move the consumed local pre-boot `snapshot/` directory into the staging
/// garbage lane and kick off best-effort reclamation, ONLY if the directory
/// currently occupying `snapshot/` still matches the armed checkpoint identity.
///
/// Caller MUST hold both the per-sandbox cleanup fence (fencing concurrent
/// suspend publication) and `cold_boot_backup_lock`. Returns `true` when
/// `snapshot/` was moved aside, was provably absent (`NotFound`), or was already
/// replaced by a newer checkpoint; returns `false` on any ambiguous metadata
/// read or rename/staging error so the caller keeps
/// `.cold-boot-restore-armed.json` intact for retry.
fn retire_cold_boot_snapshot_dir_locked(
    cache_root: &Path,
    sandbox_id: &str,
    node_manager: &crate::node_manager_transport::NodeManagerConnector,
    record: &ArmedColdBootRollback,
) -> bool {
    let sandbox_dir = cache_root.join(sandbox_id);
    let snapshot_dir =
        super::suspend_snapshot_publication::canonical_suspend_snapshot_dir(&sandbox_dir);
    let current_identity = match probe_snapshot_dir_identity(&snapshot_dir) {
        Ok(SnapshotDirIdentityProbe::Present(identity)) => identity,
        Ok(SnapshotDirIdentityProbe::NotFound | SnapshotDirIdentityProbe::NonDir) => return true,
        Err(error) => {
            tracing::warn!(
                sandbox_id,
                path = %snapshot_dir.display(),
                %error,
                "failed to inspect cold-booted snapshot directory; keeping armed marker for retry"
            );
            return false;
        }
    };
    if record.snapshot_dir_identity != Some(current_identity) {
        tracing::info!(
            sandbox_id,
            path = %snapshot_dir.display(),
            "leaving newer canonical snapshot directory untouched during cold-boot settlement"
        );
        return true;
    }
    if let Some(target_env) = record.target_environment
        && let Ok(producer) =
            super::create_support::read_base_snapshot_execution_metadata(&snapshot_dir)
        && producer.execution().environment() == Some(target_env)
    {
        tracing::info!(
            sandbox_id,
            path = %snapshot_dir.display(),
            target_environment = %target_env,
            "leaving target-environment snapshot directory untouched during cold-boot settlement"
        );
        return true;
    }
    let lane =
        super::suspend_snapshot_publication::suspend_snapshot_staging_parent_dir(&sandbox_dir);
    let garbage = super::suspend_snapshot_publication::garbage_suspend_snapshot_dir(&sandbox_dir);
    match std::fs::create_dir_all(&lane).and_then(|()| std::fs::rename(&snapshot_dir, &garbage)) {
        Ok(()) => {
            drop(super::recovery::staging_cleanup::reclaim_garbage_now(
                sandbox_id.to_string(),
                garbage,
                node_manager.clone(),
            ));
            true
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => true,
        Err(error) => {
            tracing::warn!(
                sandbox_id,
                path = %snapshot_dir.display(),
                %error,
                "failed to move cold-booted snapshot directory aside; keeping armed marker for retry"
            );
            false
        }
    }
}

/// Disarm rollback and discard the temporary pre-boot snapshot and metadata
/// sidecars once a `ColdBootRestore` attempt has reached `Started`. Serialized
/// under both the per-sandbox cleanup fence (fencing concurrent suspend
/// publication) and `cold_boot_backup_lock`, and bound to `expected_attempt_id`
/// and the recorded `snapshot/` identity so a delayed finalizer can never delete
/// a subsequent attempt's backup or a newer suspend checkpoint. When
/// `retire_snapshot_dir` is set, retires the matching pre-boot `snapshot/`
/// directory BEFORE removing the armed marker so a rename error or crash keeps
/// retry evidence intact. Leaves remote storage completely untouched.
pub(super) async fn discard_preserved_cold_boot(
    service: &SandboxManagerService,
    sandbox_id: &str,
    expected_attempt_id: Uuid,
    retire_snapshot_dir: bool,
) {
    let cache_root = service.cache_root();
    let armed_path = preserved_armed_path(cache_root, sandbox_id);
    // Persist durable commit proof before trying the cleanup fence so even if
    // the fence is busy or snapshot retirement fails and runtime-exit cleanup
    // later transitions the row to Stopped, settlement still has proof that
    // this attempt committed Started/Paused.
    {
        let lock = cold_boot_backup_lock(sandbox_id);
        let _backup_guard = lock.lock().await;
        if let Ok(bytes) = std::fs::read(&armed_path)
            && let Ok(mut record) = serde_json::from_slice::<ArmedColdBootRollback>(&bytes)
            && record.attempt_id == Some(expected_attempt_id)
            && !mark_cold_boot_committed_locked(cache_root, sandbox_id, &mut record)
        {
            return;
        }
    }
    let CleanupLockTryResult::Acquired(_cleanup_fence) = service.try_cleanup_fence(sandbox_id)
    else {
        return;
    };
    let lock = cold_boot_backup_lock(sandbox_id);
    let _backup_guard = lock.lock().await;
    let Ok(bytes) = std::fs::read(&armed_path) else {
        return;
    };
    let Ok(mut record) = serde_json::from_slice::<ArmedColdBootRollback>(&bytes) else {
        return;
    };
    if record.attempt_id != Some(expected_attempt_id) {
        return;
    }
    if !mark_cold_boot_committed_locked(cache_root, sandbox_id, &mut record) {
        return;
    }
    if retire_snapshot_dir
        && !retire_cold_boot_snapshot_dir_locked(
            cache_root,
            sandbox_id,
            &service.node_manager,
            &record,
        )
    {
        return;
    }
    discard_preserved_cold_boot_locked(cache_root, &service.node_manager, sandbox_id).await;
}

/// Settle any leftover armed cold-boot marker and backup when a retry
/// reattaches to a live `Started` runtime (for example after a manager restart
/// between committing `Started` and running the post-commit finalizer).
///
/// Serialized under the per-sandbox cleanup fence and `cold_boot_backup_lock`
/// and fenced by both the live SQLite row (still `Started` at
/// `expected_execution_generation` on `expected_target_env`) and the armed
/// sidecar's recorded `execution_generation` and `snapshot/` identity, so a
/// concurrent suspend or newer `ColdBootRestore` arm can never have its
/// checkpoint or backup deleted by a stale reattach cleanup.
pub(super) async fn discard_committed_cold_boot_on_reattach(
    service: &SandboxManagerService,
    sandbox_id: &str,
    expected_execution_generation: Option<pplx_space_sandbox_model::ExecutionGeneration>,
    expected_target_env: pplx_space_execution_spec::EnvironmentReference,
) {
    let Some(expected_gen) = expected_execution_generation else {
        return;
    };
    let CleanupLockTryResult::Acquired(_cleanup_fence) = service.try_cleanup_fence(sandbox_id)
    else {
        return;
    };
    let lock = cold_boot_backup_lock(sandbox_id);
    let _backup_guard = lock.lock().await;
    let Ok(live_row) = service.lookup_sandbox(sandbox_id) else {
        return;
    };
    let live_env = live_row
        .execution_metadata
        .as_ref()
        .and_then(pplx_space_execution_spec::ExecutionMetadata::environment);
    if !is_committed_cold_boot_state(live_row.state)
        || live_row.space_api_route_identity.execution_generation != Some(expected_gen)
        || live_env != Some(expected_target_env)
    {
        return;
    }
    let cache_root = service.cache_root();
    let armed_path = preserved_armed_path(cache_root, sandbox_id);
    let Ok(bytes) = std::fs::read(&armed_path) else {
        return;
    };
    let Ok(mut record) = serde_json::from_slice::<ArmedColdBootRollback>(&bytes) else {
        return;
    };
    if record.execution_generation != Some(expected_gen) {
        return;
    }
    if let Some(armed_target) = record.target_environment
        && armed_target != expected_target_env
    {
        return;
    }
    if !mark_cold_boot_committed_locked(cache_root, sandbox_id, &mut record) {
        return;
    }
    if live_row.pool_template.is_none()
        && !retire_cold_boot_snapshot_dir_locked(
            cache_root,
            sandbox_id,
            &service.node_manager,
            &record,
        )
    {
        return;
    }
    discard_preserved_cold_boot_locked(cache_root, &service.node_manager, sandbox_id).await;
}

/// Settle a leftover armed cold-boot backup for a sandbox whose SQLite row
/// already committed `Started` before an interruption (including when the VM
/// runtime is no longer live on startup or periodic exit recovery).
///
/// Acquires the per-sandbox cleanup fence before reading the live row and holds
/// it through snapshot retirement and disarming so a concurrent suspend cannot
/// publish a checkpoint while settlement can rename `snapshot/`. Also fenced
/// under `cold_boot_backup_lock` by the live SQLite row's `Started` state,
/// `execution_generation`, target environment, and recorded `snapshot/`
/// identity.
pub(super) async fn settle_committed_cold_boot_on_startup(
    service: &SandboxManagerService,
    sandbox_id: &str,
) {
    let cache_root = service.cache_root();
    let armed_path = preserved_armed_path(cache_root, sandbox_id);
    if matches!(
        std::fs::symlink_metadata(&armed_path),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound
    ) {
        return;
    }
    // If the live row is already committed (Started/Paused) and matches the
    // armed record, persist durable commit proof even if the cleanup fence is
    // currently busy so a subsequent runtime-exit MarkStopped cannot strand the
    // backup.
    {
        let lock = cold_boot_backup_lock(sandbox_id);
        let _backup_guard = lock.lock().await;
        if let Ok(live_row) = service.lookup_sandbox(sandbox_id)
            && is_committed_cold_boot_state(live_row.state)
            && let Some(live_gen) = live_row.space_api_route_identity.execution_generation
            && let Ok(bytes) = std::fs::read(&armed_path)
            && let Ok(mut record) = serde_json::from_slice::<ArmedColdBootRollback>(&bytes)
            && record.execution_generation == Some(live_gen)
            && record.target_environment.is_none_or(|armed_target| {
                live_row
                    .execution_metadata
                    .as_ref()
                    .and_then(pplx_space_execution_spec::ExecutionMetadata::environment)
                    == Some(armed_target)
            })
        {
            mark_cold_boot_committed_locked(cache_root, sandbox_id, &mut record);
        }
    }
    let CleanupLockTryResult::Acquired(_cleanup_fence) = service.try_cleanup_fence(sandbox_id)
    else {
        return;
    };
    let lock = cold_boot_backup_lock(sandbox_id);
    let _backup_guard = lock.lock().await;
    let Ok(live_row) = service.lookup_sandbox(sandbox_id) else {
        return;
    };
    let Some(live_gen) = live_row.space_api_route_identity.execution_generation else {
        return;
    };
    let live_env = live_row
        .execution_metadata
        .as_ref()
        .and_then(pplx_space_execution_spec::ExecutionMetadata::environment);
    let Ok(bytes) = std::fs::read(&armed_path) else {
        return;
    };
    let Ok(mut record) = serde_json::from_slice::<ArmedColdBootRollback>(&bytes) else {
        return;
    };
    let row_proves_commit = is_committed_cold_boot_state(live_row.state);
    let stopped_with_commit_proof =
        live_row.state.is_unowned(SandboxState::Stopped) && record.committed;
    if !row_proves_commit && !stopped_with_commit_proof {
        return;
    }
    if record.execution_generation != Some(live_gen) {
        return;
    }
    if let Some(armed_target) = record.target_environment
        && live_env != Some(armed_target)
    {
        return;
    }
    if row_proves_commit && !mark_cold_boot_committed_locked(cache_root, sandbox_id, &mut record) {
        return;
    }
    if live_row.pool_template.is_none()
        && !retire_cold_boot_snapshot_dir_locked(
            cache_root,
            sandbox_id,
            &service.node_manager,
            &record,
        )
    {
        return;
    }
    discard_preserved_cold_boot_locked(cache_root, &service.node_manager, sandbox_id).await;
}

async fn discard_preserved_cold_boot_locked(
    cache_root: &Path,
    node_manager: &crate::node_manager_transport::NodeManagerConnector,
    sandbox_id: &str,
) {
    if preserved_snapshot_path(cache_root, sandbox_id).exists() {
        let mut node_client = match connect_node(node_manager).await {
            Ok(client) => client,
            Err(status) => {
                tracing::warn!(
                    sandbox_id,
                    %status,
                    "failed to connect to node-manager to discard temporary cold-boot-restore btrfs snapshot; keeping armed marker for retry"
                );
                return;
            }
        };
        match node_client
            .delete_btrfs_snapshot(DeleteBtrfsSnapshotRequest {
                sandbox_id: sandbox_id.to_string(),
                snapshot_name: PRESERVED_SNAPSHOT_NAME.to_string(),
            })
            .await
        {
            Ok(_) => {}
            Err(status) if status.code() == tonic::Code::NotFound => {}
            Err(status) => {
                tracing::warn!(
                    sandbox_id,
                    %status,
                    "failed to discard temporary cold-boot-restore btrfs snapshot; keeping armed marker for retry"
                );
                return;
            }
        }
    }
    remove_sidecar_file(sandbox_id, &preserved_metadata_path(cache_root, sandbox_id));
    remove_sidecar_file(sandbox_id, &preserved_armed_path(cache_root, sandbox_id));
}

#[cfg(test)]
mod tests;
