//! Ordinary suspended restore that cold-boots the checkpoint's disk under an
//! explicit target execution environment without restoring VM memory or
//! mutating the source checkpoint.

use std::path::{Path, PathBuf};

use pplx_space_execution_spec::{EnvironmentReference, ExecutionMetadata};
use pplx_space_node_mgr_client::proto::{
    CreateBtrfsSnapshotRequest, DeleteBtrfsSnapshotRequest, RestoreInstanceSnapshotRequest,
};
use tonic::Status;

use super::{
    CACHE_DIR, SandboxManagerService, cleanup_support::read_node_execution_fence,
    create_support::SUSPEND_CHECKPOINT, environment_selection, tail_support::connect_node,
};
use crate::node_manager_transport::NodeManagerGrpcClient;
use crate::state::SandboxState;

/// Checkpoint token carried on `StartRequest.checkpoint` for `ColdBootRestore`.
/// Distinct from [`SUSPEND_CHECKPOINT`] so older shims and sandbox-managers
/// reject the request fail-closed instead of silently resuming VM memory.
pub(super) const SUSPEND_COLD_BOOT_CHECKPOINT: &str = "suspend-cold-boot";

/// Deterministic internal btrfs snapshot name (under
/// `INTERNAL_OPERATION_SNAPSHOT_PREFIX`) used to preserve `instance/` across a
/// cold-boot restore attempt so both returned errors and worker crashes roll
/// back cleanly to the pre-boot disk.
const PRESERVED_SNAPSHOT_NAME: &str = "d-operation-cold-boot-restore";
const PRESERVED_METADATA_FILE: &str = ".cold-boot-restore-metadata.json";
const PRESERVED_EXECUTION_FILE: &str = ".cold-boot-restore-prev-execution.json";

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

fn preserved_execution_path(cache_root: &Path, sandbox_id: &str) -> PathBuf {
    cache_root.join(sandbox_id).join(PRESERVED_EXECUTION_FILE)
}

fn preserved_snapshot_path(cache_root: &Path, sandbox_id: &str) -> PathBuf {
    cache_root
        .join(sandbox_id)
        .join("snapshots")
        .join(PRESERVED_SNAPSHOT_NAME)
}

/// Resolve the exact target execution environment for `ColdBootRestore` against
/// the checkpoint's verified `producer_execution`. Fails closed before any
/// mutation if the target is missing or incompatible with the disk's guest.
pub(super) async fn resolve_cold_boot_target(
    node_client: &mut NodeManagerGrpcClient,
    target: EnvironmentReference,
    producer_execution: &ExecutionMetadata,
) -> Result<ExecutionMetadata, Status> {
    let boot = environment_selection::compiled_custom_kernel_environment(target).and_then(|env| {
        producer_execution.environment()?;
        let comp = env
            .cold_boot_execution(producer_execution)
            .ok()?
            .components()
            .first()?
            .clone();
        env.kernel()
            .is_none_or(|k| Some(k.sha256) != comp.digest)
            .then_some(comp)
    });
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

/// Preserve local `instance/` (via read-only btrfs snapshot when present),
/// `metadata.json`, and prior SQLite `execution_metadata` before the first
/// mutation of a `ColdBootRestore` attempt.
pub(super) async fn preserve_before_cold_boot(
    service: &SandboxManagerService,
    node_client: &mut NodeManagerGrpcClient,
    sandbox: &crate::db::SandboxRow,
) -> Result<(), Status> {
    let cache_root = service.cache_root();
    let sandbox_dir = cache_root.join(&sandbox.id);
    std::fs::create_dir_all(&sandbox_dir).map_err(|error| {
        Status::internal(format!(
            "create sandbox cache dir {}: {error}",
            sandbox_dir.display()
        ))
    })?;

    let prev_exec_bytes = serde_json::to_vec(&sandbox.execution_metadata).map_err(|error| {
        Status::internal(format!("serialize prior execution metadata: {error}"))
    })?;
    crate::snapshot_scheduler::write_file_atomic(
        preserved_execution_path(cache_root, &sandbox.id),
        &prev_exec_bytes,
    )
    .map_err(|error| Status::internal(format!("preserve prior execution metadata: {error}")))?;

    let metadata_path = sandbox_dir.join("metadata.json");
    if metadata_path.exists() {
        let bytes = std::fs::read(&metadata_path).map_err(|error| {
            Status::failed_precondition(format!("read {}: {error}", metadata_path.display()))
        })?;
        crate::snapshot_scheduler::write_file_atomic(
            preserved_metadata_path(cache_root, &sandbox.id),
            &bytes,
        )
        .map_err(|error| Status::internal(format!("preserve metadata.json: {error}")))?;
    }

    let instance_dir = sandbox_dir.join("instance");
    if instance_dir.exists() {
        // Clear any stale preserved snapshot left by an earlier aborted attempt.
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
    Ok(())
}

/// Restore `instance/`, `metadata.json`, and SQLite `execution_metadata` if a
/// previous `ColdBootRestore` attempt failed or crashed before reaching
/// `Started`. Safe to call on every restore entry (including flag-off ordinary
/// E0 resume) while holding the sandbox artifact lock after `MarkSuspended`
/// cleanup.
pub(super) async fn rollback_interrupted_cold_boot_restore(
    service: &SandboxManagerService,
    sandbox_id: &str,
) -> Result<(), Status> {
    let cache_root = service.cache_root();
    let snap_path = preserved_snapshot_path(cache_root, sandbox_id);
    let meta_path = preserved_metadata_path(cache_root, sandbox_id);
    let exec_path = preserved_execution_path(cache_root, sandbox_id);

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
        match node_client
            .delete_btrfs_snapshot(DeleteBtrfsSnapshotRequest {
                sandbox_id: sandbox_id.to_string(),
                snapshot_name: PRESERVED_SNAPSHOT_NAME.to_string(),
            })
            .await
        {
            Ok(_) => {}
            Err(status) if status.code() == tonic::Code::NotFound => {}
            Err(status) => return Err(status),
        }
    }

    if meta_path.exists() {
        let bytes = std::fs::read(&meta_path)
            .map_err(|error| Status::internal(format!("read preserved metadata.json: {error}")))?;
        crate::snapshot_scheduler::write_file_atomic(
            PathBuf::from(format!("{CACHE_DIR}/{sandbox_id}/metadata.json")),
            &bytes,
        )
        .map_err(|error| Status::internal(format!("restore metadata.json: {error}")))?;
        let _ = std::fs::remove_file(&meta_path);
    }

    if exec_path.exists() {
        let bytes = std::fs::read(&exec_path).map_err(|error| {
            Status::internal(format!("read preserved execution metadata: {error}"))
        })?;
        let prior: Option<ExecutionMetadata> = serde_json::from_slice(&bytes).map_err(|error| {
            Status::internal(format!("decode preserved execution metadata: {error}"))
        })?;
        if let Some(execution) = prior {
            let db = service.db_conn()?;
            crate::db::upsert_sandbox_execution_metadata(&db, sandbox_id, &execution).map_err(
                |error| Status::internal(format!("restore prior execution metadata: {error}")),
            )?;
        }
        let _ = std::fs::remove_file(&exec_path);
    }

    Ok(())
}

/// Discard the temporary pre-boot snapshot and metadata sidecars once a
/// `ColdBootRestore` attempt has reached `Started`. Leaves `snapshot/` and S3
/// completely untouched.
pub(super) async fn discard_preserved_cold_boot(
    cache_root: &Path,
    node_manager: &crate::node_manager_transport::NodeManagerConnector,
    sandbox_id: &str,
) {
    let _ = std::fs::remove_file(preserved_metadata_path(cache_root, sandbox_id));
    let _ = std::fs::remove_file(preserved_execution_path(cache_root, sandbox_id));
    if !preserved_snapshot_path(cache_root, sandbox_id).exists() {
        return;
    }
    if let Ok(mut node_client) = connect_node(node_manager).await {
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
                    "failed to discard temporary cold-boot-restore btrfs snapshot"
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TARGET: &str = "sha256:1111111111111111111111111111111111111111111111111111111111111111";

    #[test]
    fn parse_cold_boot_target_environment_enforces_checkpoint_and_target_state() {
        assert!(is_suspend_checkpoint(SUSPEND_CHECKPOINT));
        assert!(is_suspend_checkpoint(SUSPEND_COLD_BOOT_CHECKPOINT));
        assert!(!is_suspend_checkpoint("stopped"));

        let parsed = parse_cold_boot_target_environment(
            SUSPEND_COLD_BOOT_CHECKPOINT,
            SandboxState::Started,
            Some(TARGET),
        )
        .expect("valid cold-boot target");
        assert_eq!(parsed, Some(TARGET.parse().unwrap()));

        // Ordinary suspend without target succeeds with None.
        assert_eq!(
            parse_cold_boot_target_environment(SUSPEND_CHECKPOINT, SandboxState::Started, None)
                .unwrap(),
            None
        );

        // Fail-closed: missing target on suspend-cold-boot (e.g. old shim skew).
        assert_eq!(
            parse_cold_boot_target_environment(
                SUSPEND_COLD_BOOT_CHECKPOINT,
                SandboxState::Started,
                None,
            )
            .unwrap_err()
            .code(),
            tonic::Code::InvalidArgument
        );

        // Fail-closed: malformed target reference.
        assert_eq!(
            parse_cold_boot_target_environment(
                SUSPEND_COLD_BOOT_CHECKPOINT,
                SandboxState::Started,
                Some("not-a-sha256"),
            )
            .unwrap_err()
            .code(),
            tonic::Code::InvalidArgument
        );

        // Fail-closed: non-Started target state.
        assert_eq!(
            parse_cold_boot_target_environment(
                SUSPEND_COLD_BOOT_CHECKPOINT,
                SandboxState::Paused,
                Some(TARGET),
            )
            .unwrap_err()
            .code(),
            tonic::Code::InvalidArgument
        );

        // Fail-closed: stray target on ordinary suspend checkpoint.
        assert_eq!(
            parse_cold_boot_target_environment(
                SUSPEND_CHECKPOINT,
                SandboxState::Started,
                Some(TARGET),
            )
            .unwrap_err()
            .code(),
            tonic::Code::InvalidArgument
        );
    }
}
