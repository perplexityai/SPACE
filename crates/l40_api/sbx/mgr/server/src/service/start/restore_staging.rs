//! Suspend checkpoint staging for restore: decides whether a suspended
//! sandbox restores from its local snapshot files or stages the selected
//! snapshot from object storage, and owns the restore transfer scope around
//! that stage-in.

use tonic::Status;

use crate::service::SandboxManagerService;
use crate::service::cleanup_support::read_node_execution_fence;
use crate::service::create_support::{self, RestoredSnapshotProvenance};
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

fn unlinked_regular_snapshot_artifact(path: &std::path::Path) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        std::fs::symlink_metadata(path)
            .map(|meta| meta.file_type().is_file() && meta.len() > 0 && meta.nlink() == 1)
            .unwrap_or(false)
    }
    #[cfg(not(unix))]
    {
        std::fs::symlink_metadata(path)
            .map(|meta| meta.file_type().is_file() && meta.len() > 0)
            .unwrap_or(false)
    }
}

fn regular_snapshot_artifacts_materialized(
    dir: &std::path::Path,
    artifacts: &[crate::snapshot_upload::Artifact],
) -> bool {
    artifacts
        .iter()
        .all(|artifact| unlinked_regular_snapshot_artifact(&dir.join(artifact.local_name)))
}

fn all_snapshot_artifacts_absent(
    dir: &std::path::Path,
    artifacts: &[crate::snapshot_upload::Artifact],
) -> bool {
    artifacts.iter().all(|artifact| {
        matches!(
            crate::rootfs_encryption::path_present(&dir.join(artifact.local_name)),
            Ok(false)
        )
    })
}

pub(in crate::service) fn local_suspend_snapshot_materialized_for_encryption(
    cache_dir: &std::path::Path,
    sandbox_id: &str,
    volume_encryption: bool,
) -> bool {
    let sandbox_dir = cache_dir.join(sandbox_id);
    let snapshot_dir = canonical_suspend_snapshot_dir(&sandbox_dir);
    let instance_dir = sandbox_dir.join(LOCAL_INSTANCE_DIR);

    if volume_encryption {
        let encrypted_artifacts = crate::snapshot_upload::encrypted_vm_artifacts();
        if all_snapshot_artifacts_absent(&snapshot_dir, &encrypted_artifacts) {
            regular_snapshot_artifacts_materialized(&instance_dir, &encrypted_artifacts)
        } else {
            // `reconstruct_encrypted_restore_devices` picks each encrypted file from
            // `snapshot/` independently when present, so any present or unreadable
            // entry there requires the complete regular non-empty pair in `snapshot/`
            // rather than mixing with `instance/`.
            regular_snapshot_artifacts_materialized(&snapshot_dir, &encrypted_artifacts)
        }
    } else {
        regular_snapshot_artifacts_materialized(
            &snapshot_dir,
            crate::snapshot_upload::COMMON_VM_ARTIFACTS,
        )
    }
}

pub(in crate::service) fn local_suspend_snapshot_materialized(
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

pub(in crate::service) async fn prepare_suspend_restore_dir(
    service: &SandboxManagerService,
    sandbox: &crate::db::SandboxRow,
    sandbox_id: String,
    storage_uri: Option<String>,
    execution_generation: Option<pplx_space_sandbox_model::ExecutionGeneration>,
    activation_attempt_id: Option<pplx_space_sandbox_model::SandboxActivationAttemptId>,
    claim: Option<&crate::db::route_activation_claims::OpenRouteActivationClaim>,
) -> Result<RestoredSnapshotProvenance, crate::snapshot_restore::RestoreError> {
    use crate::snapshot_restore::RestoreError;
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
    if let Some(previous) = &existing_scope {
        if !previous.admits_attempt(execution_generation, activation_attempt_id) {
            return Err(RestoreError::AdmissionRejected(Status::aborted(
                "restore transfer belongs to another activation",
            )));
        }
        service
            .cancel_restore_transfer_scope_and_remove_staging(&sandbox_id, previous)
            .await
            .map_err(|error| {
                crate::snapshot_restore::RestoreError::Other(format!(
                    "cancel previous restore transfer scope for {sandbox_id}: {error}"
                ))
            })?;
    }

    let transfer_scope_id = pplx_space_snapshot_model::TransferScopeId::new();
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
    if sandbox.node_execution_id != Some(execution_fence.current())
        || !crate::db::begin_in_place_restore(
            &*service.db_conn().map_err(RestoreError::AdmissionRejected)?,
            sandbox,
            existing_scope.as_ref(),
            &scope,
        )
        .map_err(|source| RestoreError::AdvanceRestorePhase { source })?
    {
        return Err(RestoreError::AdmissionRejected(Status::aborted(
            "restore execution changed before staging",
        )));
    }
    if !sandbox.volume_encryption {
        let (root, sid, db, scope_c, sbx, exec_id, unwind_fresh) = (
            service.cache_root().to_path_buf(),
            sandbox_id.clone(),
            service.db.clone(),
            scope.clone(),
            sandbox.clone(),
            execution_fence.current(),
            existing_scope.is_none(),
        );
        tokio::task::spawn_blocking(move || -> Result<(), RestoreError> {
            let db = db
                .lock()
                .map_err(|_| RestoreError::Other("sandbox database mutex poisoned".into()))?;
            let view = crate::db::read::sandbox_view(&db, &sid);
            let owned = view
                .restore_scope()
                .scope()
                .map_err(|source| RestoreError::AdvanceRestorePhase { source })?
                .is_some_and(|s| s.transfer_scope_id == scope_c.transfer_scope_id)
                && view
                    .node_execution_fence()
                    .map_err(|source| RestoreError::AdvanceRestorePhase { source })?
                    .is_some_and(|f| f.current() == exec_id);
            if !owned {
                return Err(RestoreError::AdmissionRejected(Status::aborted(
                    "restore execution changed before removing stale runtime.json",
                )));
            }
            if let Err(e) = crate::service::runtime_upgrade::node_effects::unlink_pinned_snapshot_file(
                &root,
                &sid,
                "runtime.json",
            ) {
                if unwind_fresh {
                    match crate::db::consume_prepared_checkpoint(&db, &sbx, &scope_c) {
                        Ok(true) => {}
                        Ok(false) => {
                            return Err(RestoreError::AdmissionRejected(Status::aborted(
                                "restore execution changed while unwinding stale runtime.json failure",
                            )));
                        }
                        Err(u) => {
                            tracing::warn!(sandbox_id = %sid, error = %u, "failed to unwind restore scope after stale runtime.json failure");
                            return Err(RestoreError::Other(format!(
                                "remove stale runtime.json: {e}; unwind scope failed: {u}"
                            )));
                        }
                    }
                }
                return Err(RestoreError::Other(format!(
                    "remove stale runtime.json: {e}"
                )));
            }
            Ok(())
        })
        .await
        .map_err(|e| RestoreError::Other(format!("remove stale runtime.json task failed: {e}")))??;
    }
    let owner = &sandbox.user;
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
            // Cancellation quiesces writers; it cannot undo canonical bytes
            // already received. Keep the fence until a restage publishes.
            return Err(stage_error);
        }
    };

    finish_in_place_restore(service, sandbox, transfer_scope_id, claim, prepared).await
}

pub(in crate::service) async fn finish_in_place_restore(
    service: &SandboxManagerService,
    sandbox: &crate::db::SandboxRow,
    transfer_scope_id: pplx_space_snapshot_model::TransferScopeId,
    claim: Option<&crate::db::route_activation_claims::OpenRouteActivationClaim>,
    prepared: crate::snapshot_restore::RestorePrepared,
) -> Result<RestoredSnapshotProvenance, crate::snapshot_restore::RestoreError> {
    use crate::snapshot_restore::RestoreError;
    let sandbox_id = &sandbox.id;
    let preparation = if let Some((claim, artifact)) = restore_preparation::admit_checkpoint(
        claim.map(restore_preparation::CheckpointClaim::Bound),
        &prepared.meta,
    )
    .await?
    {
        let source = pplx_space_artifact_model::ExactStorageUri::parse(&prepared.storage_uri)
            .map_err(|e| RestoreError::Other(e.to_string()))?;
        let handoff = restore_preparation::Preparation::new(
            sandbox_id
                .parse()
                .map_err(|_| RestoreError::Other("invalid restore sandbox".into()))?,
            transfer_scope_id,
            claim,
            sandbox
                .node_execution_id
                .ok_or_else(|| RestoreError::Other("missing restore execution".into()))?,
            source,
            artifact,
        );
        service
            .seal_preparation(
                &handoff,
                &service.cache_root().join(sandbox_id),
                Some(sandbox),
            )
            .await
            .map_err(RestoreError::AdmissionRejected)?;
        Some(handoff)
    } else {
        // A full, ordinary restage (including after disabling reuse) must
        // replace the old pin too. As for local adoption, legacy captures
        // without a producer id get a fresh local identity, not the old one.
        let scope = {
            let db = service.db_conn().map_err(RestoreError::AdmissionRejected)?;
            crate::db::read::sandbox_view(&db, sandbox_id)
                .restore_scope()
                .scope()
                .map_err(|source| RestoreError::AdvanceRestorePhase { source })?
                .filter(|scope| scope.transfer_scope_id == transfer_scope_id)
                .ok_or_else(|| {
                    RestoreError::AdmissionRejected(Status::aborted(
                        "in-place restore scope changed",
                    ))
                })?
        };
        if prepared.local_artifact_id.is_some()
            && prepared.artifact_kind != Some(pplx_space_snapshot_model::ArtifactKind::Full)
        {
            return Err(RestoreError::Other(
                "checkpoint restore requires a full artifact".into(),
            ));
        }
        let db = service.db_conn().map_err(RestoreError::AdmissionRejected)?;
        if !crate::db::repin_received_checkpoint(
            &db,
            sandbox,
            crate::db::CheckpointTransfer::StageOnly(&scope),
            prepared.local_artifact_id.unwrap_or_default(),
            &prepared.snapshot_dir.to_string_lossy(),
        )
        .map_err(|source| RestoreError::AdvanceRestorePhase { source })?
        {
            return Err(RestoreError::AdmissionRejected(Status::aborted(
                "in-place restore ownership changed",
            )));
        }
        None
    };
    Ok(RestoredSnapshotProvenance {
        preparation,
        storage_uri: Some(prepared.storage_uri),
        local_artifact_id: prepared.local_artifact_id.map(|id| id.to_string()),
        ..Default::default()
    })
}

pub(super) async fn stage_remote_suspend_restore_if_needed<F, Fut>(
    sandbox_id: &str,
    service: &SandboxManagerService,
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
    let cache_dir = service.cache_root();
    // Runtime files can finish before a failed receive. The scope rules out
    // local use, but does not authorize overwriting a possibly live instance,
    // even when the request already selected a remote URI.
    let pending = matches!(
        restore_placement,
        SuspendRestorePlacement::SourceNode | SuspendRestorePlacement::Legacy
    ) && service.checkpoint_replacement_pending(sandbox_id)?;
    if pending
        && ((service.sandbox_runtime_live)(sandbox_id)
            || create_support::sandbox_rootfs_exists_in(cache_dir, sandbox_id)
                .map_err(|e| Status::unavailable(format!("inspect suspended rootfs: {e}")))?)
    {
        return Err(Status::unavailable(
            "checkpoint replacement pending; refusing to overwrite a potentially live instance",
        ));
    }
    let local_snapshot_unusable =
        pending || !local_suspend_snapshot_materialized(cache_dir, sandbox_id);
    if !local_snapshot_unusable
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
        local_snapshot_unusable,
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
            Err(
                RestoreError::SnapshotNotRegistered(_) | RestoreError::ClusterApiUnconfigured(_),
            ) if remote_stage_reason == RestoreSourceSelection::RemoteLocalFilesMissing => {
                return Err(Status::failed_precondition(format!(
                    "sandbox {sandbox_id} is Suspended but has no usable local snapshot \
                     and no S3 snapshot is registered to stage from"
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
