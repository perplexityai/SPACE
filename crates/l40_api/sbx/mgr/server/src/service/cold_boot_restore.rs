//! Ordinary suspended restore that cold-boots the checkpoint's disk under an
//! explicit target execution environment without restoring VM memory or
//! mutating the source checkpoint.

use std::path::{Path, PathBuf};

use pplx_space_execution_spec::{EnvironmentReference, ExecutionMetadata};
use pplx_space_node_mgr_client::proto::{
    CreateBtrfsSnapshotRequest, DeleteBtrfsSnapshotRequest, RestoreInstanceSnapshotRequest,
};
use pplx_space_snapshot_model::LocalArtifactId;
use serde::{Deserialize, Serialize};
use tonic::Status;

use super::{
    SandboxManagerService, cleanup_support::read_node_execution_fence,
    create_support::SUSPEND_CHECKPOINT, environment_selection, tail_support::connect_node,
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

/// Armed rollback sidecar written before mutating `instance/` or SQLite
/// `execution_metadata`, and removed as soon as the attempt reaches `Started`.
/// Binding it to `checkpoint_local_artifact_id` ensures a stale backup left
/// behind by a crash or failed delete after `Started` can never roll back a
/// later suspend/restore cycle on the new environment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct ArmedColdBootRollback {
    checkpoint_local_artifact_id: Option<LocalArtifactId>,
    previous_execution: Option<ExecutionMetadata>,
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
/// mutation if the target is missing, incompatible with the disk's guest, or
/// cannot preserve a pinned/custom guest kernel.
pub(super) async fn resolve_cold_boot_target(
    node_client: &mut NodeManagerGrpcClient,
    target: EnvironmentReference,
    producer_execution: &ExecutionMetadata,
) -> Result<ExecutionMetadata, Status> {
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

    let armed = ArmedColdBootRollback {
        checkpoint_local_artifact_id: sandbox.current_local_artifact_id,
        previous_execution: sandbox.execution_metadata.clone(),
    };
    let armed_bytes = serde_json::to_vec(&armed)
        .map_err(|error| Status::internal(format!("serialize armed rollback sidecar: {error}")))?;
    crate::snapshot_scheduler::write_file_atomic(
        preserved_armed_path(cache_root, &sandbox.id),
        &armed_bytes,
    )
    .map_err(|error| Status::internal(format!("preserve armed rollback sidecar: {error}")))?;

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

fn should_rollback_cold_boot(
    armed: Option<&ArmedColdBootRollback>,
    current_local_artifact_id: Option<LocalArtifactId>,
) -> bool {
    armed.is_some_and(|record| {
        record.checkpoint_local_artifact_id.is_some()
            && record.checkpoint_local_artifact_id == current_local_artifact_id
    })
}

/// Restore preserved local `instance/`, `metadata.json`, and SQLite execution
/// metadata if a previous `ColdBootRestore` attempt failed or crashed before
/// reaching `Started`. Only rolls back when an armed sidecar is present and
/// matches the sandbox's current checkpoint artifact; any stale snapshot left
/// behind after a committed `Started` transition is discarded without touching
/// `instance/`.
pub(super) async fn rollback_interrupted_cold_boot_restore(
    service: &SandboxManagerService,
    sandbox: &crate::db::SandboxRow,
) -> Result<(), Status> {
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

    if !should_rollback_cold_boot(armed.as_ref(), sandbox.current_local_artifact_id) {
        // Stale leftover from a previously committed restore (e.g. crash or
        // delete failure after `Started` committed): discard without touching
        // the live disk or metadata.
        discard_preserved_cold_boot(cache_root, &service.node_manager, sandbox_id).await;
        return Ok(());
    }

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
            cache_root.join(sandbox_id).join("metadata.json"),
            &bytes,
        )
        .map_err(|error| Status::internal(format!("restore metadata.json: {error}")))?;
        let _ = std::fs::remove_file(&meta_path);
    }

    if let Some(execution) = armed.and_then(|record| record.previous_execution) {
        let db = service.db_conn()?;
        crate::db::upsert_sandbox_execution_metadata(&db, sandbox_id, &execution).map_err(
            |error| Status::internal(format!("restore prior execution metadata: {error}")),
        )?;
    }
    let _ = std::fs::remove_file(&armed_path);

    Ok(())
}

/// Disarm rollback and discard the temporary pre-boot snapshot and metadata
/// sidecars once a `ColdBootRestore` attempt has reached `Started`. Removes the
/// armed marker first so even a failed snapshot delete cannot trigger a later
/// rollback. Leaves `snapshot/` and S3 completely untouched.
pub(super) async fn discard_preserved_cold_boot(
    cache_root: &Path,
    node_manager: &crate::node_manager_transport::NodeManagerConnector,
    sandbox_id: &str,
) {
    let _ = std::fs::remove_file(preserved_armed_path(cache_root, sandbox_id));
    let _ = std::fs::remove_file(preserved_metadata_path(cache_root, sandbox_id));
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

    #[test]
    fn should_rollback_cold_boot_requires_matching_armed_artifact() {
        let first = LocalArtifactId::new();
        let second = LocalArtifactId::new();
        let armed = ArmedColdBootRollback {
            checkpoint_local_artifact_id: Some(first),
            previous_execution: None,
        };
        assert!(should_rollback_cold_boot(Some(&armed), Some(first)));
        assert!(!should_rollback_cold_boot(Some(&armed), Some(second)));
        assert!(!should_rollback_cold_boot(Some(&armed), None));
        assert!(!should_rollback_cold_boot(None, Some(first)));
        let empty = ArmedColdBootRollback {
            checkpoint_local_artifact_id: None,
            previous_execution: None,
        };
        assert!(!should_rollback_cold_boot(Some(&empty), None));
    }

    #[test]
    fn select_cold_boot_component_handles_stock_and_custom_kernels() {
        use pplx_space_cpu_arch::Arch;
        use pplx_space_execution_catalog::catalog::CompiledEnvironment;
        use pplx_space_execution_spec::{
            ArtifactComponentKind, ArtifactComponentMetadata, ArtifactVersion, ExecutionMetadata,
        };

        let envs = CompiledEnvironment::for_architecture(Arch::X86_64).expect("compiled envs");
        let target_env = envs
            .iter()
            .find(|e| e.definition().allows_pinned_guest_kernel())
            .expect("pinned-kernel-capable compiled environment");
        let target_ref = target_env.definition().reference();

        let base = target_env
            .definition()
            .execution_requirements()
            .expect("execution requirements");

        let base_kernel = &base.components()[0];

        // Stock compiled kernel (even without an environment binding) upgrades to target's stock kernel.
        let stock_kernel = target_env.kernel().expect("stock kernel");
        let stock_exec = ExecutionMetadata::new(
            base.runtime().clone(),
            base.guest(),
            None,
            vec![ArtifactComponentMetadata {
                kind: ArtifactComponentKind::Kernel,
                version: Some(stock_kernel.version.clone()),
                digest: Some(stock_kernel.sha256),
                role: base_kernel.role.clone(),
                format: base_kernel.format.clone(),
            }],
        )
        .unwrap();
        assert!(
            select_cold_boot_component(target_ref, &stock_exec)
                .expect("stock kernel upgrades cleanly")
                .is_none()
        );

        // Unbound custom kernel with sha256 digest is preserved when target allows pinned kernels.
        let custom_digest =
            "sha256:2222222222222222222222222222222222222222222222222222222222222222"
                .parse()
                .unwrap();
        let custom_exec = ExecutionMetadata::new(
            base.runtime().clone(),
            base.guest(),
            None,
            vec![ArtifactComponentMetadata {
                kind: ArtifactComponentKind::Kernel,
                version: Some(ArtifactVersion::parse("custom-6.6.0").unwrap()),
                digest: Some(custom_digest),
                role: base_kernel.role.clone(),
                format: base_kernel.format.clone(),
            }],
        )
        .unwrap();
        let preserved = select_cold_boot_component(target_ref, &custom_exec)
            .expect("custom kernel preserved")
            .expect("custom boot component returned");
        assert_eq!(preserved.digest, Some(custom_digest));

        // Unhashed custom kernel fails closed instead of silently switching to stock.
        let unhashed_custom = ExecutionMetadata::new(
            base.runtime().clone(),
            base.guest(),
            None,
            vec![ArtifactComponentMetadata {
                kind: ArtifactComponentKind::Kernel,
                version: Some(ArtifactVersion::parse("custom-unhashed").unwrap()),
                digest: None,
                role: None,
                format: None,
            }],
        )
        .unwrap();
        assert_eq!(
            select_cold_boot_component(target_ref, &unhashed_custom)
                .unwrap_err()
                .code(),
            tonic::Code::FailedPrecondition
        );
    }
}
