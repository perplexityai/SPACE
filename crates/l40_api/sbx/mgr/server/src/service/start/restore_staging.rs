//! Suspend checkpoint staging for restore: decides whether a suspended
//! sandbox restores from its local snapshot files or stages the selected
//! snapshot from object storage, and owns the restore transfer scope around
//! that stage-in.

use tonic::Status;

use crate::service::SandboxManagerService;
use crate::service::cleanup_support::read_node_execution_fence;
use crate::service::create_support::RestoredSnapshotProvenance;
use crate::service::recovery_cross_node::{
    RestoreSourceSelection, SuspendRestoreDecision, SuspendRestorePlacement, decide_suspend_restore,
};
use crate::service::restore_preparation;
use crate::service::suspend_snapshot_publication::canonical_suspend_snapshot_dir;

pub(super) const LOCAL_INSTANCE_DIR: &str = "instance";

fn snapshot_artifacts_materialized(
    dir: &std::path::Path,
    artifacts: &[crate::snapshot_upload::Artifact],
) -> bool {
    artifacts
        .iter()
        .all(|artifact| dir.join(artifact.local_name).exists())
}

pub(super) fn local_suspend_snapshot_materialized(
    cache_dir: &std::path::Path,
    sandbox_id: &str,
) -> bool {
    let sandbox_dir = cache_dir.join(sandbox_id);
    let snapshot_dir = canonical_suspend_snapshot_dir(&sandbox_dir);
    let instance_dir = sandbox_dir.join(LOCAL_INSTANCE_DIR);

    let plaintext_snapshot =
        snapshot_artifacts_materialized(&snapshot_dir, crate::snapshot_upload::COMMON_VM_ARTIFACTS);
    let encrypted_artifacts = crate::snapshot_upload::encrypted_vm_artifacts();
    let same_node_encrypted_snapshot =
        snapshot_artifacts_materialized(&instance_dir, &encrypted_artifacts);
    let cross_node_encrypted_snapshot =
        snapshot_artifacts_materialized(&snapshot_dir, &encrypted_artifacts);

    plaintext_snapshot || same_node_encrypted_snapshot || cross_node_encrypted_snapshot
}

pub(super) async fn prepare_suspend_restore_dir(
    service: &SandboxManagerService,
    owner: &pplx_space_accounts::SandboxOwner,
    sandbox_id: String,
    storage_uri: Option<String>,
    execution_generation: Option<pplx_space_sandbox_model::ExecutionGeneration>,
    activation_attempt_id: Option<pplx_space_sandbox_model::SandboxActivationAttemptId>,
    claim: Option<&crate::db::route_activation_claims::OpenRouteActivationClaim>,
) -> Result<RestoredSnapshotProvenance, crate::snapshot_restore::RestoreError> {
    use crate::snapshot_restore::RestoreError;
    let retire_scope = |
        transfer_scope_id: pplx_space_snapshot_model::TransferScopeId,
    | -> Result<(), crate::snapshot_restore::RestoreError> {
        let db = service.db.lock().map_err(|_| {
            crate::snapshot_restore::RestoreError::Other(
                "sandbox database mutex poisoned".to_string(),
            )
        })?;
        let retired = crate::db::retire_restore_transfer_scope_if_matches(
            &db,
            &sandbox_id,
            transfer_scope_id,
        )
        .map_err(|source| {
            crate::snapshot_restore::RestoreError::AdvanceRestorePhase { source }
        })?;
        if !retired {
            return Err(crate::snapshot_restore::RestoreError::Other(format!(
                "restore transfer scope ownership changed for {sandbox_id}; retry"
            )));
        }
        Ok(())
    };

    let existing_scope = {
        let db = service.db.lock().map_err(|_| {
            crate::snapshot_restore::RestoreError::Other(
                "sandbox database mutex poisoned".to_string(),
            )
        })?;
        crate::db::read::sandbox_view(&db, &sandbox_id)
            .restore_scope()
            .scope()
            .map_err(
                |source| crate::snapshot_restore::RestoreError::AdvanceRestorePhase { source },
            )?
    };
    if let Some(existing_scope) = existing_scope {
        service
            .cancel_restore_transfer_scope_and_remove_staging(&sandbox_id, &existing_scope)
            .await
            .map_err(|error| {
                crate::snapshot_restore::RestoreError::Other(format!(
                    "cancel previous restore transfer scope for {sandbox_id}: {error}"
                ))
            })?;
        retire_scope(existing_scope.transfer_scope_id)?;
    }

    let transfer_scope_id = service.create_restore_transfer_scope(
        &sandbox_id,
        execution_generation,
        activation_attempt_id,
    )?;
    let scope = crate::db::RestoreTransferScopeRow {
        transfer_scope_id,
        execution_generation,
        activation_attempt_id,
        staging_dir: crate::snapshot_restore::remote_restore_metadata_staging_dir(
            &sandbox_id,
            transfer_scope_id,
        )
        .to_string_lossy()
        .into_owned(),
    };
    // Capture authority before downloads, never refresh it when a stale request retries.
    let execution_fence = read_node_execution_fence(&service.db, &sandbox_id)
        .map_err(|error| crate::snapshot_restore::RestoreError::Other(error.to_string()))?
        .ok_or_else(|| {
            crate::snapshot_restore::RestoreError::Other(
                "restore execution identity is missing".into(),
            )
        })?;
    let prepared = match storage_uri.as_deref() {
        Some(storage_uri) => {
            crate::snapshot_restore::prepare_restore_dir_from_uri(
                &sandbox_id,
                owner,
                execution_fence,
                storage_uri,
                transfer_scope_id,
                &service.node_manager,
                service.template_resolver.as_ref(),
            )
            .await
        }
        None => {
            crate::snapshot_restore::prepare_restore_dir(
                &sandbox_id,
                owner,
                execution_fence,
                transfer_scope_id,
                &service.node_manager,
                service.template_resolver.as_ref(),
            )
            .await
        }
    };

    let prepared = match prepared {
        Ok(prepared) => prepared,
        Err(stage_error) => {
            service
                .cancel_restore_transfer_scope_and_remove_staging(&sandbox_id, &scope)
                .await
                .map_err(|cleanup_error| {
                    crate::snapshot_restore::RestoreError::Other(format!(
                        "{stage_error}; cancel failed in-place restore transfer scope \
                         {transfer_scope_id}: {cleanup_error}"
                    ))
                })?;
            retire_scope(transfer_scope_id)?;
            return Err(stage_error);
        }
    };

    let preparation = if let Some(claim) = claim
        && prepared.codec == crate::snapshot_restore::RestoreCodec::BtrfsSendV1
    {
        let source = pplx_space_artifact_model::ExactStorageUri::parse(&prepared.storage_uri)
            .map_err(|e| RestoreError::Other(e.to_string()))?;
        let handoff = restore_preparation::Preparation::new(
            sandbox_id
                .parse()
                .map_err(|_| RestoreError::Other("invalid restore sandbox".into()))?,
            transfer_scope_id,
            claim,
            execution_fence.current(),
            source,
            prepared
                .local_artifact_id
                .ok_or_else(|| RestoreError::Other("missing restore artifact identity".into()))?,
        );
        service
            .seal_preparation(
                &handoff,
                &service.cache_root().join(&sandbox_id),
                crate::state::SandboxState::Suspended,
            )
            .await
            .map_err(RestoreError::AdmissionRejected)?;
        Some(handoff)
    } else {
        retire_scope(transfer_scope_id)?;
        None
    };
    Ok(RestoredSnapshotProvenance {
        preparation,
        storage_uri: Some(prepared.storage_uri),
        local_artifact_id: prepared.local_artifact_id.map(|id| id.to_string()),
    })
}

pub(super) async fn stage_remote_suspend_restore_if_needed<F, Fut>(
    sandbox_id: &str,
    cache_dir: &std::path::Path,
    restore_placement: SuspendRestorePlacement,
    selected_uri: Option<&str>,
    restored_snapshot: &mut RestoredSnapshotProvenance,
    stage: F,
) -> Result<(), Status>
where
    F: FnOnce(String, Option<String>) -> Fut,
    Fut: std::future::Future<
            Output = Result<RestoredSnapshotProvenance, crate::snapshot_restore::RestoreError>,
        >,
{
    let local_snapshot_missing = !local_suspend_snapshot_materialized(cache_dir, sandbox_id);
    if !local_snapshot_missing
        && let Some(staged_uri) = selected_uri.and_then(|selected_uri| {
            (restored_snapshot.storage_uri.as_deref() == Some(selected_uri)).then_some(selected_uri)
        })
    {
        tracing::info!(
            sandbox_id,
            storage_uri = staged_uri,
            "restore: selected suspend snapshot was already staged earlier in this request"
        );
        return Ok(());
    }

    let remote_stage_reason = match decide_suspend_restore(
        restore_placement,
        selected_uri.is_some(),
        local_snapshot_missing,
    ) {
        SuspendRestoreDecision::UseLocal => None,
        SuspendRestoreDecision::StageRemote(reason) => Some(reason),
    };

    if let Some(remote_stage_reason) = remote_stage_reason {
        let local_instance_rootfs = cache_dir
            .join(sandbox_id)
            .join(LOCAL_INSTANCE_DIR)
            .join("rootfs.ext4");
        if remote_stage_reason == RestoreSourceSelection::RemoteLocalFilesMissing
            && local_instance_rootfs.exists()
        {
            return Err(Status::failed_precondition(format!(
                "sandbox {sandbox_id} is Suspended but instance/rootfs.ext4 is present; \
                 refusing to stage from S3 to avoid overwriting potentially-live \
                 guest writes"
            )));
        }

        use crate::snapshot_restore::RestoreError;
        let prepared = stage(sandbox_id.to_string(), selected_uri.map(ToOwned::to_owned)).await;
        match prepared {
            Ok(prepared) => {
                *restored_snapshot = prepared;
                tracing::info!(
                    sandbox_id,
                    reason = %remote_stage_reason,
                    storage_uri = restored_snapshot.storage_uri.as_deref(),
                    "restore: staged suspend snapshot from S3"
                );
            }
            Err(RestoreError::SnapshotNotRegistered(_))
                if remote_stage_reason == RestoreSourceSelection::RemoteLocalFilesMissing =>
            {
                return Err(Status::failed_precondition(format!(
                    "sandbox {sandbox_id} is Suspended but local snapshot files are \
                     missing and no S3 snapshot is registered to stage from"
                )));
            }
            Err(RestoreError::ClusterApiUnconfigured(_))
                if remote_stage_reason == RestoreSourceSelection::RemoteLocalFilesMissing =>
            {
                return Err(Status::failed_precondition(format!(
                    "sandbox {sandbox_id} is Suspended but local snapshot files are \
                     missing and no S3 snapshot is registered to stage from"
                )));
            }
            Err(
                RestoreError::SnapshotNotRegistered(_) | RestoreError::ClusterApiUnconfigured(_),
            ) => {
                return Err(Status::unavailable(format!(
                    "newer ready suspend snapshot for sandbox {sandbox_id} could not be staged"
                )));
            }
            Err(RestoreError::AdmissionRejected(status)) => return Err(status),
            Err(error @ RestoreError::RestoreSourceUnordered(..)) => {
                return Err(pplx_space_sbx_mgr_client::restore_source_unordered_status(
                    error.to_string(),
                ));
            }
            Err(error @ RestoreError::RootfsPolicy(..)) => {
                return Err(Status::failed_precondition(error.to_string()));
            }
            Err(reason) => {
                return Err(Status::unavailable(format!(
                    "suspend snapshot stage-in failed: {reason}"
                )));
            }
        }
    }

    Ok(())
}
