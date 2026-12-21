use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::{LocalArtifactId, SnapshotId};

use super::restore_staging::{LOCAL_INSTANCE_DIR, local_suspend_snapshot_materialized};
use super::*;
use crate::db::CleanupCompletion;
use crate::service::recovery::tests::{insert_suspended_test_sandbox, recovery_test_service};
use crate::service::recovery_cross_node::{
    RestoreSourceSelection, SuspendRestoreDecision, decide_suspend_restore,
};
use crate::service::suspend_snapshot_publication::LOCAL_SNAPSHOT_DIR;
use crate::state::SandboxStatus;
use pplx_space_sandbox_model::ExecutionGeneration;

// A cold boot and a snapshot load give a sandbox the same rootfs limiter,
// sized by its row's assignment, with both buckets holding the configured
// burst; builders are exempt.
#[tokio::test]
async fn rootfs_rate_limiter_uses_the_assignment_and_configured_burst() {
    let service = SandboxManagerService::new_with_config(
        crate::db::test_conn(),
        crate::service::SandboxManagerServiceOptions::for_test(),
        crate::config::SandboxConfig {
            disk_io_burst_secs: std::num::NonZeroU32::new(3),
            ..Default::default()
        },
    );
    let limits = pplx_space_execution_spec::DiskIoLimits::try_new(5_000, 200).unwrap();
    let limiter = service
        .rootfs_rate_limiter(false, limits)
        .expect("sandbox is limited");

    // Runtime-core boot adapters cover device serialization. This layer owns
    // the assignment and the snapshot-load request.
    assert_eq!(limiter.bandwidth.size, 629_145_600);
    assert_eq!(limiter.bandwidth.refill_time_ms, 3000);
    assert_eq!(limiter.operations.size, 15_000);
    let loaded = drive_rate_limit_proto(limiter);
    assert_eq!(
        loaded.operations,
        Some(pplx_space_node_mgr_client::proto::TokenBucket {
            size: 15_000,
            refill_time_ms: 3_000,
        })
    );
    assert_eq!(
        loaded.bandwidth,
        Some(pplx_space_node_mgr_client::proto::TokenBucket {
            size: 629_145_600,
            refill_time_ms: 3_000,
        })
    );

    assert_eq!(service.rootfs_rate_limiter(true, limits), None);
}
use pplx_space_accounts::NodeId;
use pplx_space_node_model::NodeManagedBy;
use pplx_space_sandbox_model::{RouteGeneration, SandboxActivationAttemptId};

fn restore_artifact_as_new_request() -> StartRequest {
    let source_sandbox_id = SandboxId::new();
    let artifact_snapshot_id = SnapshotId::new();
    StartRequest {
        sandbox_id: SandboxId::new().to_string(),
        suspend_restore_storage_uri: Some(format!(
            "s3://snapshots/suspend/{source_sandbox_id}/{artifact_snapshot_id}?region=us-east-1"
        )),
        route_identity: Some(crate::proto::SpaceApiRouteIdentity {
            execution_generation: Some(7),
            ..Default::default()
        }),
        restore_artifact_as_new: Some(crate::proto::RestoreArtifactAsNewContext {
            source_sandbox_id: source_sandbox_id.to_string(),
            artifact_snapshot_id: artifact_snapshot_id.to_string(),
            target_owner: format!("user:{}", uuid::Uuid::now_v7()),
            artifact_kind: crate::proto::ArtifactKind::Disk as i32,
            disk_io_max_operations_per_sec: None,
            disk_io_max_bandwidth_mib_per_sec: None,
            volume_encryption: false,
        }),
        ..Default::default()
    }
}

#[test]
fn restore_artifact_as_new_parses_target_disk_io_assignment() {
    let mut request = restore_artifact_as_new_request();
    let restore = request.restore_artifact_as_new.as_mut().unwrap();
    restore.disk_io_max_operations_per_sec = Some(5_000);
    restore.disk_io_max_bandwidth_mib_per_sec = Some(200);

    let context = StartSandboxContext::from_request(&request).unwrap();

    assert_eq!(
        context
            .restore_artifact_as_new
            .unwrap()
            .target_disk_io_limits,
        Some(pplx_space_execution_spec::DiskIoLimits::try_new(5_000, 200).unwrap())
    );
}

#[test]
fn restore_artifact_as_new_rejects_partial_disk_io_assignment() {
    let mut request = restore_artifact_as_new_request();
    request
        .restore_artifact_as_new
        .as_mut()
        .unwrap()
        .disk_io_max_operations_per_sec = Some(5_000);

    let error = match StartSandboxContext::from_request(&request) {
        Ok(_) => panic!("partial disk I/O assignment must fail at the request boundary"),
        Err(error) => error,
    };

    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert!(error.message().contains("must either both be present"));
}

#[test]
fn restore_artifact_as_new_rejects_invalid_snapshot_id_at_request_boundary() {
    let mut request = restore_artifact_as_new_request();
    request
        .restore_artifact_as_new
        .as_mut()
        .unwrap()
        .artifact_snapshot_id = "not-a-snapshot-id".to_string();

    let error = match StartSandboxContext::from_request(&request) {
        Ok(_) => panic!("invalid snapshot identity must fail before restore I/O"),
        Err(error) => error,
    };

    assert_eq!(error.code(), tonic::Code::InvalidArgument);
}

#[test]
fn restore_artifact_as_new_normalizes_route_generation_before_validation() {
    let mut request = restore_artifact_as_new_request();
    request.route_identity = Some(crate::proto::SpaceApiRouteIdentity {
        route_generation: Some(7),
        ..Default::default()
    });

    let context = StartSandboxContext::from_request(&request)
        .expect("route generation supplies the restore execution generation");

    assert_eq!(
        context.execution_generation.map(ExecutionGeneration::get),
        Some(7)
    );
}

#[test]
fn missing_checkpoint_restore_requires_caller_route_provenance() {
    let error = resolve_missing_checkpoint_restore_route_identity(
        SandboxId::new(),
        SpaceApiRouteIdentity::default(),
    )
    .expect_err("a missing local row cannot safely infer an earlier generation");

    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert!(error.message().contains("authoritative route identity"));
}

#[test]
fn missing_checkpoint_restore_preserves_caller_generation() {
    let sandbox_id = SandboxId::new();
    let identity = resolve_missing_checkpoint_restore_route_identity(
        sandbox_id,
        SpaceApiRouteIdentity {
            sandbox_id: Some(sandbox_id),
            route_generation: Some(RouteGeneration::new(8).unwrap()),
            current_node_id: Some(NodeId::new()),
            substrate_kind: Some(NodeManagedBy::Space),
            execution_generation: Some(ExecutionGeneration::new(8).unwrap()),
            activation_attempt_id: Some(SandboxActivationAttemptId::new()),
            ..Default::default()
        },
    )
    .expect("the control plane supplies missing-row provenance");

    assert_eq!(
        identity.execution_generation.map(ExecutionGeneration::get),
        Some(8)
    );
}

#[test]
fn missing_checkpoint_restore_accepts_complete_kubernetes_identity() {
    let sandbox_id = SandboxId::new();
    let identity = resolve_missing_checkpoint_restore_route_identity(
        sandbox_id,
        SpaceApiRouteIdentity {
            sandbox_id: Some(sandbox_id),
            route_generation: Some(RouteGeneration::new(8).unwrap()),
            current_node_id: Some(NodeId::new()),
            substrate_kind: Some(NodeManagedBy::Kubernetes),
            execution_generation: Some(ExecutionGeneration::new(8).unwrap()),
            activation_attempt_id: Some(SandboxActivationAttemptId::new()),
            pod_uid: Some("019f8000-0000-7000-8000-0000000000cc".parse().unwrap()),
        },
    )
    .expect("a complete Kubernetes identity is authoritative for a missing-row restore");

    assert_eq!(identity.substrate_kind, Some(NodeManagedBy::Kubernetes));
    assert!(identity.pod_uid.is_some());
}

#[test]
fn restore_artifact_as_new_rejects_invalid_owner_at_request_boundary() {
    let mut request = restore_artifact_as_new_request();
    request
        .restore_artifact_as_new
        .as_mut()
        .unwrap()
        .target_owner = String::new();

    let error = match StartSandboxContext::from_request(&request) {
        Ok(_) => panic!("invalid target owner must fail before restore I/O"),
        Err(error) => error,
    };

    assert_eq!(error.code(), tonic::Code::InvalidArgument);
}

#[test]
fn restore_artifact_as_new_rejects_uri_identity_mismatch_at_request_boundary() {
    let mut request = restore_artifact_as_new_request();
    request
        .restore_artifact_as_new
        .as_mut()
        .unwrap()
        .artifact_snapshot_id = SnapshotId::new().to_string();

    let error = match StartSandboxContext::from_request(&request) {
        Ok(_) => panic!("snapshot URI mismatch must fail before restore I/O"),
        Err(error) => error,
    };

    assert_eq!(error.code(), tonic::Code::InvalidArgument);
}

#[test]
fn restore_artifact_as_new_rejects_uri_source_mismatch_at_request_boundary() {
    let mut request = restore_artifact_as_new_request();
    let artifact_snapshot_id = request
        .restore_artifact_as_new
        .as_ref()
        .unwrap()
        .artifact_snapshot_id
        .clone();
    request.suspend_restore_storage_uri = Some(format!(
        "s3://snapshots/suspend/{}/{artifact_snapshot_id}?region=us-east-1",
        SandboxId::new()
    ));

    let error = match StartSandboxContext::from_request(&request) {
        Ok(_) => panic!("source sandbox URI mismatch must fail before restore I/O"),
        Err(error) => error,
    };

    assert_eq!(error.code(), tonic::Code::InvalidArgument);
}

/// A retry may resume an adopted artifact under seal, but cannot recreate
/// the sandbox if Delete removed it while the retry waited for staging.
#[tokio::test]
async fn restoring_artifact_as_new_rematerializes_even_when_sealed() {
    use crate::service::recovery_cross_node::tests::{
        UNOWNED_STAGING_DIR, insert_remote_restoring_row,
    };

    for deleted in [false, true] {
        let mut request = restore_artifact_as_new_request();
        let id = request.sandbox_id.clone();
        let conn = crate::db::test_conn();
        let source = request
            .suspend_restore_storage_uri
            .as_deref()
            .unwrap()
            .parse()
            .unwrap();
        insert_remote_restoring_row(
            &conn,
            &id,
            &crate::restore_operation::RemoteRestoreOperation::metadata_staging(source),
        );
        // A retry can claim this legacy scope, but its unowned path stops
        // cleanup before any transfer. Delete removes it along with the row.
        let scope_id = pplx_space_snapshot_model::TransferScopeId::new();
        assert!(
            crate::db::insert_restore_transfer_scope(
                &conn,
                &id,
                scope_id,
                None,
                None,
                UNOWNED_STAGING_DIR
            )
            .unwrap()
        );
        let service = SandboxManagerService::for_test(conn);
        let attempt = SandboxActivationAttemptId::new();
        let identity = request.route_identity.as_mut().unwrap();
        identity.current_node_id = Some(service.local_node_id.unwrap().to_string());
        identity.activation_attempt_id = Some(attempt.to_string());
        service.activation_seal.seal(&service.db, 7).unwrap();
        let staging = service.auto_lifecycle.staging_lock(&id);
        let held = staging.lock().await;
        let before = Arc::strong_count(&staging);
        let mut retry = Box::pin(service.start_sandbox(request, false));
        assert!(futures_util::poll!(&mut retry).is_pending());
        assert!(Arc::strong_count(&staging) > before, "retry waits to stage");
        service.activation_seal.assert_quiesced();
        if deleted {
            crate::db::delete_sandbox(&service.db_conn().unwrap(), &id).unwrap();
        }
        drop(held);
        let error = retry.await.unwrap_err();
        let db = service.db_conn().unwrap();
        let scope = crate::db::restore_transfer_scope(&db, &id).unwrap();
        let row = crate::db::read::sandbox(&db, &id).unwrap();
        if deleted {
            assert!(
                scope.is_none(),
                "retry minted a scope after Delete: {error}"
            );
            assert!(row.is_none());
        } else {
            let scope = scope.expect("the interrupted restore keeps its scope");
            assert_eq!(scope.transfer_scope_id, scope_id);
            assert_eq!(scope.activation_attempt_id, Some(attempt), "{error}");
            assert!(row.unwrap().is_retryable_interrupted_restore());
        }
        assert_eq!(error.code(), tonic::Code::Unavailable, "{error}");
    }
}

fn write_cache_file(cache_dir: &std::path::Path, sandbox_id: &str, relative_path: &str) {
    let path = cache_dir.join(sandbox_id).join(relative_path);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, b"artifact").unwrap();
}

fn write_suspend_snapshot_files(
    cache_dir: &std::path::Path,
    sandbox_id: &str,
    local_dir: &str,
    artifacts: &[crate::snapshot_upload::Artifact],
) {
    for artifact in artifacts {
        write_cache_file(
            cache_dir,
            sandbox_id,
            &format!("{local_dir}/{}", artifact.local_name),
        );
    }
}

/// A restore the control plane refused to choose a source for fails for
/// good, `FAILED_PRECONDITION`, whether the node lost its local copy or
/// stages a newer remote one: a retry would ask the same question.
#[tokio::test]
async fn an_ambiguous_restore_source_is_permanent_not_a_retry_response() {
    // No selected URI: the stage-in asks the control plane where to restore
    // from, and it refuses.
    let sandbox_id = SandboxId::new().to_string();
    let mut provenance = RestoredSnapshotProvenance::default();
    let error = stage_remote_suspend_restore_if_needed(
        &sandbox_id,
        &SandboxManagerService::for_test(crate::db::test_conn()),
        SuspendRestorePlacement::RemoteOnly,
        None,
        None,
        None,
        &mut provenance,
        |sandbox_id, _| async move {
            Err(crate::snapshot_restore::RestoreError::RestoreSourceUnordered(sandbox_id))
        },
    )
    .await
    .unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert!(
        pplx_space_sbx_mgr_client::status_is_restore_source_unordered(&error),
        "{error:?}"
    );
    assert!(
        error.message().contains("can't be ordered"),
        "{}",
        error.message()
    );
    assert!(provenance.storage_uri.is_none());
}

#[tokio::test]
async fn restore_rootfs_policy_failure_is_permanent_not_a_retry_response() {
    let sandbox_id = SandboxId::new().to_string();
    let mut provenance = RestoredSnapshotProvenance::default();
    let error = stage_remote_suspend_restore_if_needed(
        &sandbox_id,
        &SandboxManagerService::for_test(crate::db::test_conn()),
        SuspendRestorePlacement::RemoteOnly,
        Some("s3://test/selected-snapshot?region=us-east-1"),
        None,
        None,
        &mut provenance,
        |_, _| async {
            Err(crate::snapshot_restore::RestoreError::RootfsPolicy(
                pplx_space_sandbox_model::sandbox_storage::RootfsSizeError::TooLarge {
                    requested_bytes: u64::MAX,
                    maximum_bytes: 128 * 1024 * 1024 * 1024,
                },
            ))
        },
    )
    .await
    .unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert!(provenance.storage_uri.is_none());
}

async fn run_selected_remote_stage_for_test(
    cache_dir: &std::path::Path,
    sandbox_id: &str,
    storage_uri: &str,
    mut restored_snapshot: RestoredSnapshotProvenance,
    stage_local_artifact_id: Option<LocalArtifactId>,
) -> (Vec<(String, Option<String>)>, RestoredSnapshotProvenance) {
    let stage_calls = Arc::new(std::sync::Mutex::new(Vec::new()));
    let mut service = SandboxManagerService::for_test(crate::db::test_conn());
    service.create_cache_dir = Some(cache_dir.to_owned());
    stage_remote_suspend_restore_if_needed(
        sandbox_id,
        &service,
        SuspendRestorePlacement::RemoteOnly,
        Some(storage_uri),
        None,
        None,
        &mut restored_snapshot,
        {
            let stage_calls = Arc::clone(&stage_calls);
            move |sandbox_id, storage_uri| {
                stage_calls
                    .lock()
                    .expect("stage call lock poisoned")
                    .push((sandbox_id, storage_uri.clone()));
                let storage_uri = storage_uri.expect("selected restore URI");
                async move {
                    Ok(RestoredSnapshotProvenance {
                        preparation: None,
                        storage_uri: Some(storage_uri),
                        local_artifact_id: stage_local_artifact_id.map(|id| id.to_string()),
                    })
                }
            }
        },
    )
    .await
    .expect("selected remote restore stage decision should succeed");
    let stage_calls = Arc::try_unwrap(stage_calls)
        .expect("stage call tracker still shared")
        .into_inner()
        .expect("stage call lock poisoned");
    (stage_calls, restored_snapshot)
}

#[tokio::test]
async fn selected_remote_stage_retries_a_fenced_local_checkpoint_but_not_a_live_instance() {
    use crate::db::{RestoreTransferScopeRow, begin_in_place_restore};
    use pplx_space_snapshot_model::TransferScopeId;

    let selected = "s3://snapshots/suspend/selected?region=us-east-1";
    for (placement, uri) in [
        (SuspendRestorePlacement::SourceNode, Some(selected)),
        (SuspendRestorePlacement::Legacy, None),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let id = SandboxId::new().to_string();
        let conn = crate::db::test_conn();
        insert_suspended_test_sandbox(&conn, &id);
        let mut service = SandboxManagerService::new_with_options(
            conn,
            crate::service::SandboxManagerServiceOptions::for_test_in(dir.path()),
        );
        let stage = async |service: &SandboxManagerService, expected_calls| {
            let mut calls = 0;
            let result = stage_remote_suspend_restore_if_needed(
                &id,
                service,
                placement,
                uri,
                None,
                None,
                &mut RestoredSnapshotProvenance::default(),
                |sandbox, source| {
                    assert_eq!(sandbox, id);
                    assert_eq!(source.as_deref(), uri);
                    calls += 1;
                    std::future::ready(Ok(RestoredSnapshotProvenance::default()))
                },
            )
            .await;
            assert_eq!(calls, expected_calls);
            result
        };
        write_suspend_snapshot_files(
            service.cache_root(),
            &id,
            LOCAL_SNAPSHOT_DIR,
            crate::snapshot_upload::COMMON_VM_ARTIFACTS,
        );
        stage(&service, 0).await.expect("healthy local checkpoint");

        // A failed receive can leave both runtime files but no instance.
        let scope = TransferScopeId::new();
        let owner = RestoreTransferScopeRow {
            transfer_scope_id: scope,
            execution_generation: None,
            activation_attempt_id: None,
            staging_dir: crate::snapshot_restore::remote_restore_metadata_staging_dir(&id, scope)
                .to_string_lossy()
                .into_owned(),
        };
        let row = service.lookup_sandbox(&id).unwrap();
        assert!(begin_in_place_restore(&service.db_conn().unwrap(), &row, None, &owner).unwrap());
        stage(&service, 1)
            .await
            .expect("retry must enter ordinary staging");
        write_cache_file(service.cache_root(), &id, "instance/rootfs.ext4");
        assert_eq!(
            stage(&service, 0).await.unwrap_err().code(),
            tonic::Code::Unavailable
        );
        std::fs::remove_file(service.cache_root().join(&id).join("instance/rootfs.ext4")).unwrap();
        service.sandbox_runtime_live = Arc::new(|_| true);
        assert_eq!(
            stage(&service, 0).await.unwrap_err().code(),
            tonic::Code::Unavailable
        );
        assert_eq!(
            crate::db::restore_transfer_scope(&service.db_conn().unwrap(), &id).unwrap(),
            Some(owner)
        );
    }
}

#[test]
fn local_suspend_snapshot_materialized_accepts_plaintext_snapshot() {
    let tmp = tempfile::tempdir().unwrap();
    let sandbox_id = "019d84bd-280d-7331-99c6-b63377f3a3a2";
    write_suspend_snapshot_files(
        tmp.path(),
        sandbox_id,
        LOCAL_SNAPSHOT_DIR,
        crate::snapshot_upload::COMMON_VM_ARTIFACTS,
    );

    let materialized = local_suspend_snapshot_materialized(tmp.path(), sandbox_id);

    assert!(materialized);
}

#[test]
fn local_suspend_snapshot_materialized_rejects_partial_plaintext_snapshot() {
    let tmp = tempfile::tempdir().unwrap();
    let sandbox_id = "019d84bd-280d-7331-99c6-b63377f3a3a2";
    let first_artifact = crate::snapshot_upload::COMMON_VM_ARTIFACTS
        .iter()
        .next()
        .unwrap();
    write_cache_file(
        tmp.path(),
        sandbox_id,
        &format!("{LOCAL_SNAPSHOT_DIR}/{}", first_artifact.local_name),
    );

    let materialized = local_suspend_snapshot_materialized(tmp.path(), sandbox_id);

    assert!(!materialized);
}

#[test]
fn local_suspend_snapshot_materialized_accepts_same_node_encrypted_snapshot() {
    let tmp = tempfile::tempdir().unwrap();
    let sandbox_id = "019d84bd-280d-7331-99c6-b63377f3a3a2";
    let encrypted_artifacts = crate::snapshot_upload::encrypted_vm_artifacts();
    write_suspend_snapshot_files(
        tmp.path(),
        sandbox_id,
        LOCAL_INSTANCE_DIR,
        &encrypted_artifacts,
    );

    let materialized = local_suspend_snapshot_materialized(tmp.path(), sandbox_id);

    assert!(materialized);
}

#[test]
fn local_suspend_snapshot_materialized_accepts_cross_node_encrypted_snapshot() {
    let tmp = tempfile::tempdir().unwrap();
    let sandbox_id = "019d84bd-280d-7331-99c6-b63377f3a3a2";
    let encrypted_artifacts = crate::snapshot_upload::encrypted_vm_artifacts();
    write_suspend_snapshot_files(
        tmp.path(),
        sandbox_id,
        LOCAL_SNAPSHOT_DIR,
        &encrypted_artifacts,
    );

    let materialized = local_suspend_snapshot_materialized(tmp.path(), sandbox_id);

    assert!(materialized);
}

#[test]
fn local_suspend_snapshot_materialized_rejects_incomplete_in_place_restage() {
    let tmp = tempfile::tempdir().unwrap();
    let sandbox_id = "019d84bd-280d-7331-99c6-b63377f3a3a2";
    write_suspend_snapshot_files(
        tmp.path(),
        sandbox_id,
        LOCAL_SNAPSHOT_DIR,
        crate::snapshot_upload::COMMON_VM_ARTIFACTS,
    );
    let encrypted_artifacts = crate::snapshot_upload::encrypted_vm_artifacts();
    write_suspend_snapshot_files(
        tmp.path(),
        sandbox_id,
        LOCAL_INSTANCE_DIR,
        &encrypted_artifacts,
    );
    let snapshot_dir = tmp.path().join(sandbox_id).join(LOCAL_SNAPSHOT_DIR);
    std::fs::write(snapshot_dir.join(".restage-in-progress"), b"in-progress\n").unwrap();

    assert!(!local_suspend_snapshot_materialized(tmp.path(), sandbox_id));

    crate::snapshot_restore::clear_in_place_restage_incomplete(&snapshot_dir).unwrap();
    assert!(local_suspend_snapshot_materialized(tmp.path(), sandbox_id));
}

#[tokio::test]
async fn incomplete_marked_restage_retries_staging_with_existing_rootfs() {
    let tmp = tempfile::tempdir().unwrap();
    let sandbox_id = SandboxId::new().to_string();
    let pin = LocalArtifactId::new();
    let storage_uri = format!("s3://space-test/suspend_snapshots/{sandbox_id}?region=us-east-1");
    let service = SandboxManagerService::new_with_options(
        crate::db::test_conn(),
        crate::service::SandboxManagerServiceOptions::for_test_in(tmp.path()),
    );
    let snapshot_dir = service
        .cache_root()
        .join(&sandbox_id)
        .join(LOCAL_SNAPSHOT_DIR);
    let instance_dir = service
        .cache_root()
        .join(&sandbox_id)
        .join(LOCAL_INSTANCE_DIR);
    std::fs::create_dir_all(&snapshot_dir).unwrap();
    std::fs::create_dir_all(&instance_dir).unwrap();
    std::fs::write(instance_dir.join("rootfs.ext4"), b"staged-rootfs").unwrap();
    std::fs::write(snapshot_dir.join(".restage-in-progress"), b"in-progress\n").unwrap();

    let stage_calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let stage_calls_clone = std::sync::Arc::clone(&stage_calls);
    let uri_clone = storage_uri.clone();
    let mut restored_snapshot = RestoredSnapshotProvenance::default();

    stage_remote_suspend_restore_if_needed(
        &sandbox_id,
        &service,
        SuspendRestorePlacement::SourceNode,
        None,
        Some(pin),
        Some(pin),
        &mut restored_snapshot,
        move |_, _| {
            let calls = std::sync::Arc::clone(&stage_calls_clone);
            let uri = uri_clone.clone();
            async move {
                calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(RestoredSnapshotProvenance {
                    preparation: None,
                    storage_uri: Some(uri),
                    local_artifact_id: Some(pin.to_string()),
                })
            }
        },
    )
    .await
    .expect("incomplete marked restage must retry staging even with existing instance/rootfs.ext4");

    assert_eq!(stage_calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(
        restored_snapshot.local_artifact_id.as_deref(),
        Some(pin.to_string().as_str()),
        "retried staging should report the restaged artifact pin"
    );
}

#[tokio::test]
async fn selected_remote_stage_skips_when_cross_node_encrypted_snapshot_already_staged() {
    let tmp = tempfile::tempdir().unwrap();
    let sandbox_id = SandboxId::new().to_string();
    let storage_uri = format!("s3://space-test/suspend_snapshots/{sandbox_id}?region=us-east-1");
    let local_artifact_id = LocalArtifactId::new();
    let encrypted_artifacts = crate::snapshot_upload::encrypted_vm_artifacts();
    write_suspend_snapshot_files(
        tmp.path(),
        &sandbox_id,
        LOCAL_SNAPSHOT_DIR,
        &encrypted_artifacts,
    );
    let restored_snapshot = RestoredSnapshotProvenance {
        preparation: None,
        storage_uri: Some(storage_uri.clone()),
        local_artifact_id: Some(local_artifact_id.to_string()),
    };

    let (stage_calls, restored_snapshot) = run_selected_remote_stage_for_test(
        tmp.path(),
        &sandbox_id,
        &storage_uri,
        restored_snapshot,
        None,
    )
    .await;

    assert!(stage_calls.is_empty());
    assert_eq!(restored_snapshot.storage_uri, Some(storage_uri));
    assert_eq!(
        restored_snapshot.local_artifact_id,
        Some(local_artifact_id.to_string())
    );
}

#[test]
fn local_suspend_snapshot_materialized_rejects_partial_encrypted_snapshot() {
    let tmp = tempfile::tempdir().unwrap();
    let sandbox_id = "019d84bd-280d-7331-99c6-b63377f3a3a2";
    let encrypted_artifacts = crate::snapshot_upload::encrypted_vm_artifacts();
    let first_artifact = encrypted_artifacts.first().unwrap();
    write_cache_file(
        tmp.path(),
        sandbox_id,
        &format!("{LOCAL_SNAPSHOT_DIR}/{}", first_artifact.local_name),
    );

    let materialized = local_suspend_snapshot_materialized(tmp.path(), sandbox_id);

    assert!(!materialized);
}

#[test]
fn local_restore_keeps_local_generation_without_a_selected_remote_uri() {
    let decision =
        decide_suspend_restore(SuspendRestorePlacement::Legacy, false, false, None, None);

    assert_eq!(decision, SuspendRestoreDecision::UseLocal);
}

#[test]
fn selected_remote_uri_keeps_local_generation_on_the_trusted_source_node() {
    let decision =
        decide_suspend_restore(SuspendRestorePlacement::SourceNode, true, false, None, None);

    assert_eq!(decision, SuspendRestoreDecision::UseLocal);
}

#[test]
fn selected_remote_uri_replaces_residual_local_generation_on_another_node() {
    let decision =
        decide_suspend_restore(SuspendRestorePlacement::OtherNode, true, false, None, None);

    assert_eq!(
        decision,
        SuspendRestoreDecision::StageRemote(RestoreSourceSelection::UriSelected)
    );
}

#[test]
fn source_node_without_local_bytes_resolves_remote_from_cluster_api() {
    // Local suspend snapshot missing on the source node with no URI threaded
    // into the request: route to a remote stage so the latest ready backup is
    // resolved from cluster-api, instead of failing closed.
    let decision =
        decide_suspend_restore(SuspendRestorePlacement::SourceNode, false, true, None, None);

    assert_eq!(
        decision,
        SuspendRestoreDecision::StageRemote(RestoreSourceSelection::LocalFilesMissing)
    );
}

#[test]
fn other_node_without_remote_uri_resolves_remote_from_cluster_api() {
    let decision =
        decide_suspend_restore(SuspendRestorePlacement::OtherNode, false, true, None, None);

    assert_eq!(
        decision,
        SuspendRestoreDecision::StageRemote(RestoreSourceSelection::LocalFilesMissing)
    );
}

#[test]
fn legacy_missing_local_restore_falls_back_to_remote_lookup() {
    let decision = decide_suspend_restore(SuspendRestorePlacement::Legacy, false, true, None, None);

    assert_eq!(
        decision,
        SuspendRestoreDecision::StageRemote(RestoreSourceSelection::LocalFilesMissing)
    );
}

#[test]
fn expected_artifact_pin_governs_whether_source_node_keeps_or_replaces_local_bytes() {
    let stale_pin = LocalArtifactId::new();
    let fresh_pin = LocalArtifactId::new();

    for placement in [
        SuspendRestorePlacement::SourceNode,
        SuspendRestorePlacement::Legacy,
    ] {
        assert_eq!(
            decide_suspend_restore(placement, true, false, Some(fresh_pin), Some(fresh_pin)),
            SuspendRestoreDecision::UseLocal,
            "{placement:?}: matching pin reuses local snapshot"
        );
        for local_pin in [None, Some(stale_pin)] {
            assert_eq!(
                decide_suspend_restore(placement, true, false, local_pin, Some(fresh_pin)),
                SuspendRestoreDecision::StageRemote(RestoreSourceSelection::UriSelected),
                "{placement:?} local={local_pin:?}: stale or missing pin stages selected URI"
            );
            assert_eq!(
                decide_suspend_restore(placement, false, false, local_pin, Some(fresh_pin)),
                SuspendRestoreDecision::StageRemote(RestoreSourceSelection::LocalArtifactMismatch),
                "{placement:?} local={local_pin:?}: stale or missing pin without URI stages from cluster-api"
            );
        }
    }
}

#[tokio::test]
async fn selected_remote_stage_runs_even_with_local_snapshot_files() {
    let sandbox_id = SandboxId::new().to_string();
    let storage_uri = format!("s3://space-test/suspend_snapshots/{sandbox_id}?region=us-east-1");
    let local_artifact_id = LocalArtifactId::new();
    let cache_dir = tempfile::tempdir().unwrap();
    write_suspend_snapshot_files(
        cache_dir.path(),
        &sandbox_id,
        LOCAL_SNAPSHOT_DIR,
        crate::snapshot_upload::COMMON_VM_ARTIFACTS,
    );
    let restored_snapshot = RestoredSnapshotProvenance::default();

    let (stage_calls, restored_snapshot) = run_selected_remote_stage_for_test(
        cache_dir.path(),
        &sandbox_id,
        &storage_uri,
        restored_snapshot,
        Some(local_artifact_id),
    )
    .await;

    assert_eq!(stage_calls, vec![(sandbox_id, Some(storage_uri.clone()))]);
    assert_eq!(restored_snapshot.storage_uri, Some(storage_uri));
    assert_eq!(
        restored_snapshot.local_artifact_id,
        Some(local_artifact_id.to_string())
    );
}

#[tokio::test]
async fn selected_remote_stage_runs_when_selected_uri_differs_from_staged_uri() {
    let sandbox_id = SandboxId::new().to_string();
    let selected_uri =
        format!("s3://space-test/suspend_snapshots/{sandbox_id}/selected?region=us-east-1");
    let staged_uri =
        format!("s3://space-test/suspend_snapshots/{sandbox_id}/staged?region=us-east-1");
    let local_artifact_id = LocalArtifactId::new();
    let cache_dir = tempfile::tempdir().unwrap();
    write_suspend_snapshot_files(
        cache_dir.path(),
        &sandbox_id,
        LOCAL_SNAPSHOT_DIR,
        crate::snapshot_upload::COMMON_VM_ARTIFACTS,
    );
    let restored_snapshot = RestoredSnapshotProvenance {
        preparation: None,
        storage_uri: Some(staged_uri),
        local_artifact_id: None,
    };

    let (stage_calls, restored_snapshot) = run_selected_remote_stage_for_test(
        cache_dir.path(),
        &sandbox_id,
        &selected_uri,
        restored_snapshot,
        Some(local_artifact_id),
    )
    .await;

    assert_eq!(stage_calls, vec![(sandbox_id, Some(selected_uri.clone()))]);
    assert_eq!(restored_snapshot.storage_uri, Some(selected_uri));
    assert_eq!(
        restored_snapshot.local_artifact_id,
        Some(local_artifact_id.to_string())
    );
}

#[tokio::test]
async fn selected_remote_stage_runs_when_already_staged_snapshot_is_partial() {
    let sandbox_id = SandboxId::new().to_string();
    let storage_uri = format!("s3://space-test/suspend_snapshots/{sandbox_id}?region=us-east-1");
    let local_artifact_id = LocalArtifactId::new();
    let cache_dir = tempfile::tempdir().unwrap();
    let first_artifact = crate::snapshot_upload::COMMON_VM_ARTIFACTS.first().unwrap();
    write_cache_file(
        cache_dir.path(),
        &sandbox_id,
        &format!("{LOCAL_SNAPSHOT_DIR}/{}", first_artifact.local_name),
    );
    let restored_snapshot = RestoredSnapshotProvenance {
        preparation: None,
        storage_uri: Some(storage_uri.clone()),
        local_artifact_id: None,
    };

    let (stage_calls, restored_snapshot) = run_selected_remote_stage_for_test(
        cache_dir.path(),
        &sandbox_id,
        &storage_uri,
        restored_snapshot,
        Some(local_artifact_id),
    )
    .await;

    assert_eq!(stage_calls, vec![(sandbox_id, Some(storage_uri.clone()))]);
    assert_eq!(restored_snapshot.storage_uri, Some(storage_uri));
    assert_eq!(
        restored_snapshot.local_artifact_id,
        Some(local_artifact_id.to_string())
    );
}

#[test]
fn restore_placement_accepts_local_bytes_only_on_named_source_node() {
    assert_eq!(
        suspend_restore_placement(Some("node-a"), Some("node-a"), true),
        SuspendRestorePlacement::SourceNode
    );
    assert_eq!(
        suspend_restore_placement(Some("node-a"), Some("node-b"), true),
        SuspendRestorePlacement::OtherNode
    );
}

// A Direct node has no SPACE_NODE_ID; its node-id file names it.
#[test]
fn restore_placement_recognises_the_source_node_from_the_node_id_file() {
    let dir = tempfile::tempdir().unwrap();
    let node_id_path = dir.path().join("node-id");
    let node_id = NodeId::new().to_string();
    std::fs::write(&node_id_path, format!("{node_id}\n")).unwrap();
    let request = StartRequest {
        sandbox_id: SandboxId::new().to_string(),
        checkpoint: Some(SUSPEND_CHECKPOINT.to_string()),
        suspend_restore_source_node: Some(node_id),
        ..Default::default()
    };

    let context = StartSandboxContext::from_request_on_node(
        &request,
        &NodeIdentitySource::node_id_file(node_id_path),
    )
    .unwrap();

    assert_eq!(
        context.restore_placement,
        SuspendRestorePlacement::SourceNode
    );
}

#[tokio::test]
async fn restore_releases_artifact_lock_while_waiting_for_cleanup_completion() {
    use crate::service::tests::service_tests::service_for_teardown_test;
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    let cleanup_id = request_interrupted_restore_cleanup(&conn, &id);
    let service = service_for_teardown_test(conn);
    *service.cleanup_executor.dispatch.lock().unwrap() =
        Some(Arc::new(|_, _| Box::pin(async { Ok(()) })));
    let request = StartRequest {
        sandbox_id: id.clone(),
        checkpoint: Some(SUSPEND_CHECKPOINT.to_owned()),
        ..Default::default()
    };
    let mut context = StartSandboxContext::from_request(&request).unwrap();
    let result = tokio::time::timeout(
        Duration::from_secs(2),
        service.restore_suspended_checkpoint_start(
            &request,
            service.lookup_sandbox(&id).unwrap(),
            &mut context,
            RestoredSnapshotProvenance::default(),
            Some(cleanup_id),
        ),
    )
    .await
    .expect("restore and cleanup must not wait on each other's artifact lock");
    result.expect_err("missing suspend evidence must prevent restore after cleanup");
    assert_eq!(
        service.lookup_sandbox(&id).unwrap().state,
        SandboxStatus::from(SandboxState::Quarantined)
    );
    service.shutdown_token.cancel();
    service.task_tracker.close();
    service.task_tracker.wait().await;
}

/// A suspended `id` whose local restore was interrupted, as the activation
/// cleanup guard hands it to cleanup: the restore's claim arms a
/// `mark_suspended` episode and the guard requests it, leaving the row
/// `cleanup_required` with the episode's intent. Returns the episode.
fn request_interrupted_restore_cleanup(
    conn: &crate::db::Connection,
    id: &str,
) -> SandboxCleanupEpisodeId {
    insert_suspended_test_sandbox(conn, id);
    let episode = crate::db::test_fixtures::begin_activation(
        conn,
        id,
        SandboxState::Suspended,
        crate::db::ActivationKind::Restore,
        None,
        None,
    )
    .unwrap()
    .expect("the suspended row must admit a restore");
    let outcome = crate::db::request_cleanup_episode(
        conn,
        id,
        episode.id,
        SandboxQuarantineReasonCode::RestoreActivationInterrupted,
        "restore activation interrupted",
    )
    .unwrap();
    let crate::db::CleanupEpisodeRequestOutcome::Requested = outcome else {
        panic!("the armed episode must be requested: {outcome:?}");
    };
    episode.id
}

// Template validation applies the effective memory budget before the runtime
// adapter sees the balloon. Runtime-core owns provider configuration rendering.
#[test]
fn template_balloon_is_validated_against_effective_memory() {
    use crate::service::validation::template_runtime_defaults;
    let parse = |metadata: &str, memory_mib: u32| {
        let template = tempfile::tempdir().unwrap();
        std::fs::write(template.path().join("metadata.json"), metadata).unwrap();
        template_runtime_defaults(template.path().to_str().unwrap())
            .balloon
            .for_memory_mib(memory_mib)
    };
    assert_eq!(
        parse(r#"{"vcpu":2,"memory_mib":8192}"#, 8192).unwrap(),
        None
    );
    for (metadata, memory_mib) in [
        (r#"{"balloon":{"mode":"deflate"}}"#, 8192),
        (r#"{"balloon":{"mode":"hint","amount_mib":1}}"#, 8192),
        (r#"{"balloon":{"mode":"inflate","amount_mib":1024}}"#, 8192),
        (
            r#"{"balloon":{"mode":"inflate","amount_mib":1024,"deflate_on_oom":true}}"#,
            1024,
        ),
    ] {
        let error = parse(metadata, memory_mib).unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{metadata}");
        assert!(error.message().contains("balloon"), "{metadata}: {error}");
    }
    let balloon = parse(
        r#"{"balloon":{"mode":"inflate","amount_mib":1024,"deflate_on_oom":true}}"#,
        8192,
    )
    .unwrap()
    .unwrap();
    assert_eq!(balloon.amount_mib(), 1024);
}

// Each refusal happens before Start persists anything or contacts
// node-manager, so the row keeps the state the caller observed. Rows that carry
// a template hash would otherwise continue to template-manager, which every
// test service fails to reach; only the hash-less row is meant to reach
// template resolution.
/// On a sealed node, a warm start of a stopped sandbox is refused with the
/// sealed refusal under its artifact lock, before anything is staged: the
/// row stays stopped with its pinned disk. Its checkpoint is staged already,
/// so a warm start the seal didn't refuse there would restage the row at
/// once, before its activation's own admission.
#[tokio::test]
async fn a_sealed_node_refuses_a_warm_start_before_it_restages_the_row() {
    let scratch = tempfile::tempdir().unwrap();
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    crate::service::tests::service_tests::insert_test_sandbox(&conn, &id, SandboxState::Stopped);
    let service = SandboxManagerService::new_with_options(
        conn,
        crate::service::SandboxManagerServiceOptions::for_test_in(scratch.path()),
    );
    let pin = LocalArtifactId::new();
    let execution = service.lookup_sandbox(&id).unwrap().node_execution_id;
    service
        .local_artifacts()
        .publish_stopped(&id, execution, pin, "/tmp/stopped-disk")
        .unwrap();
    let snapshot_dir = crate::service::suspend_snapshot_publication::canonical_suspend_snapshot_dir(
        &service.cache_root().join(&id),
    );
    std::fs::create_dir_all(&snapshot_dir).unwrap();
    std::fs::write(snapshot_dir.join("vmstate"), b"vmstate").unwrap();
    service.activation_seal.seal(&service.db, 3).unwrap();

    let refused = service
        .start_sandbox(
            StartRequest {
                sandbox_id: id.clone(),
                from_warm: true,
                ..Default::default()
            },
            false,
        )
        .await
        .unwrap_err();

    assert_eq!(
        refused.code(),
        tonic::Code::FailedPrecondition,
        "{refused:?}"
    );
    assert!(
        refused
            .message()
            .starts_with(crate::activation_seal::ACTIVATIONS_SEALED_MARKER),
        "{refused:?}"
    );
    let row = service.lookup_sandbox(&id).unwrap();
    assert_eq!(row.state, SandboxStatus::from(SandboxState::Stopped));
    assert_eq!(row.current_local_artifact_id, Some(pin));
}

/// A row in `state` as `insert_test_sandbox` writes it, without a template
/// hash.
fn insert_hashless_sandbox(conn: &crate::db::Connection, id: &str, state: SandboxState) {
    let uuid8 = pplx_space_sandbox_model::SandboxRuntimeLabel::from_sandbox_id(id.parse().unwrap());
    let user = pplx_space_accounts::SandboxOwner::parse("user").unwrap();
    crate::db::insert_sandbox(
        conn,
        crate::db::InsertSandboxParams {
            guest_image: Default::default(),
            id,
            uuid8: &uuid8,
            state: state.into(),
            template: "seed",
            template_hash: None,
            user: &user,
            runtime: "fc",
            snapshots_enabled: false,
            rootfs_size_mb: None,
            disk_io_limits: Default::default(),
            pool_template: None,
            volume_encryption: false,
            process_env: &std::collections::BTreeMap::new(),
            auto_lifecycle: &pplx_space_auto_lifecycle::AutoLifecyclePolicy::disabled(),
            network_policy_override: None,
            network_policy_generation: 0,
            network_policy_authority: crate::db::PolicyAuthority::Cluster,
            auto_lifecycle_authority: crate::db::PolicyAuthority::Cluster,
        },
    )
    .unwrap();
}

#[tokio::test(start_paused = true)]
async fn start_refusals_before_activation_leave_the_row_state_unchanged() {
    use crate::service::tests::service_tests::insert_test_sandbox;

    struct Case {
        name: &'static str,
        state: SandboxState,
        template_hash: bool,
        hugepages: bool,
        restrict_to_template_manager_owned: bool,
        code: tonic::Code,
        message: &'static str,
    }
    let cases = [
        Case {
            name: "template-manager may start only its own sandboxes",
            state: SandboxState::Stopped,
            template_hash: true,
            hugepages: false,
            restrict_to_template_manager_owned: true,
            code: tonic::Code::PermissionDenied,
            message: "only call Start for template-owned sandboxes",
        },
        Case {
            name: "failed row needs deletion before any start",
            state: SandboxState::Failed,
            template_hash: true,
            hugepages: false,
            restrict_to_template_manager_owned: false,
            code: tonic::Code::FailedPrecondition,
            message: "requires explicit deletion before cold start",
        },
        Case {
            name: "warm start needs file-backed memory",
            state: SandboxState::Stopped,
            template_hash: true,
            hugepages: true,
            restrict_to_template_manager_owned: false,
            code: tonic::Code::FailedPrecondition,
            message: "file-backed memory",
        },
        Case {
            name: "warm start of a started row stages nothing",
            state: SandboxState::Started,
            template_hash: true,
            hugepages: false,
            restrict_to_template_manager_owned: false,
            code: tonic::Code::FailedPrecondition,
            message: "from a warm snapshot while local state is started",
        },
        Case {
            name: "warm start of a paused row stages nothing",
            state: SandboxState::Paused,
            template_hash: true,
            hugepages: false,
            restrict_to_template_manager_owned: false,
            code: tonic::Code::FailedPrecondition,
            message: "from a warm snapshot while local state is paused",
        },
        Case {
            name: "warm start never resolves a template by name alone",
            state: SandboxState::Stopped,
            template_hash: false,
            hugepages: false,
            restrict_to_template_manager_owned: false,
            code: tonic::Code::FailedPrecondition,
            message: "without its saved template hash",
        },
    ];
    for case in cases {
        let conn = crate::db::test_conn();
        let id = SandboxId::new().to_string();
        if case.template_hash {
            insert_test_sandbox(&conn, &id, case.state);
        } else {
            insert_hashless_sandbox(&conn, &id, case.state);
        }
        let service = SandboxManagerService::new_with_config(
            conn,
            crate::service::SandboxManagerServiceOptions::for_test(),
            crate::config::SandboxConfig {
                hugepages: case.hugepages,
                ..Default::default()
            },
        );
        let request = StartRequest {
            sandbox_id: id.clone(),
            from_warm: true,
            ..Default::default()
        };

        let error = service
            .start_sandbox(request, case.restrict_to_template_manager_owned)
            .await
            .expect_err(case.name);

        assert_eq!(error.code(), case.code, "{}: {error:?}", case.name);
        assert!(
            error.message().contains(case.message),
            "{}: {error:?}",
            case.name
        );
        assert_eq!(
            service.lookup_sandbox(&id).unwrap().state,
            SandboxStatus::from(case.state),
            "{}",
            case.name
        );
    }
}

// Without a local row a suspend-checkpoint Start restores from the cluster's
// latest ready backup. A node with no cluster API cannot have one, so the
// caller gets the original not-found answer rather than a retryable error, and
// no sandbox row appears. The child process pins the cluster API endpoint
// variables so the result does not depend on the host environment. The restore
// transfer scope row is deliberately not asserted: this path currently leaves
// the scope it opened behind, and that outcome is not an agreed contract.
#[test]
fn missing_row_restore_without_a_cluster_api_reports_the_sandbox_not_found() {
    use pplx_space_node_api_client::cluster::{
        CLUSTER_API_ENDPOINT_ENV, CLUSTER_API_ENDPOINT_ENV_LEGACY,
    };
    if !pplx_space_test_env::enter_test_process(&[
        (CLUSTER_API_ENDPOINT_ENV, None),
        (CLUSTER_API_ENDPOINT_ENV_LEGACY, None),
    ]) {
        return;
    }

    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let service = crate::service::tests::service_tests::service_for_teardown_test(
                crate::db::test_conn(),
            );
            let id = SandboxId::new().to_string();
            let request = StartRequest {
                sandbox_id: id.clone(),
                checkpoint: Some(SUSPEND_CHECKPOINT.to_owned()),
                route_identity: Some(crate::proto::SpaceApiRouteIdentity {
                    sandbox_id: Some(id.clone()),
                    route_generation: Some(3),
                    current_node_id: Some(service.local_node_id.unwrap().to_string()),
                    substrate_kind: crate::proto::SandboxSubstrateKind::Direct as i32,
                    execution_generation: Some(3),
                    activation_attempt_id: Some(SandboxActivationAttemptId::new().to_string()),
                    pod_uid: None,
                }),
                ..Default::default()
            };

            // This first materialization already counts. A seal landing
            // during the staging wait must not replace the lookup's answer.
            let held = service.auto_lifecycle.staging_lock(&id).lock_owned().await;
            let mut start = Box::pin(service.start_sandbox(request, false));
            assert!(futures_util::poll!(&mut start).is_pending());
            service.activation_seal.seal(&service.db, 7).unwrap();
            drop(held);
            let error = start
                .await
                .expect_err("no cluster API means no registered snapshot");

            service.activation_seal.assert_quiesced();
            assert_eq!(error.code(), tonic::Code::NotFound, "{error:?}");
            assert_eq!(error.message(), format!("sandbox not found: {id}"));
            assert!(
                crate::db::get_sandbox(&service.db_conn().unwrap(), &id)
                    .unwrap()
                    .is_none()
            );
        });
}

pub(in crate::service) fn received_suspend(
    scratch: &std::path::Path,
    shape: crate::service::recovery_cross_node::tests::Checkpoint,
) -> (
    SandboxManagerService,
    crate::service::restore_preparation::Preparation,
    crate::snapshot_restore::RestorePrepared,
    StartRequest,
) {
    let conn = crate::db::test_conn();
    let staging = scratch.join("received");
    let (meta, route, prepared) =
        crate::service::recovery_cross_node::tests::received_checkpoint(&conn, &staging, shape);
    let mut service = SandboxManagerService::new_with_options(
        conn,
        crate::service::SandboxManagerServiceOptions::for_test_in(scratch),
    );
    service.reuse_restore_preparation = true;
    let storage_uri = prepared.source.as_wire().to_owned();
    let request = StartRequest {
        sandbox_id: meta.sandbox_id.clone(),
        checkpoint: Some(SUSPEND_CHECKPOINT.into()),
        suspend_restore_storage_uri: Some(storage_uri.clone()),
        suspend_restore_source_node: Some("another-node".into()),
        route_identity: space_api_route_identity_to_wire(&route),
        ..Default::default()
    };
    let ctx = StartSandboxContext::from_request_on_node(
        &request,
        &NodeIdentitySource::node_id_file(scratch.join("node-id")),
    )
    .unwrap();
    assert_eq!(
        ctx.preparation_claim(&service).as_ref(),
        Some(&prepared.claim)
    );
    std::fs::create_dir_all(service.cache_root()).unwrap();
    let root = service.cache_root().join(&meta.sandbox_id);
    std::fs::rename(staging, &root).unwrap();
    let staged = crate::snapshot_restore::RestorePrepared {
        storage_uri,
        snapshot_dir: root.join("snapshot"),
        artifact_kind: meta.artifact_kind,
        local_artifact_id: meta.local_artifact_id,
        artifact_origin: meta.artifact_origin,
        meta,
    };
    (service, prepared, staged, request)
}

// An in-place restore first cancels any previous transfer scope. When that
// scope cannot be cancelled, the restore stops and keeps the previous scope row
// as the record of work still to clean up; it opens no new scope.
//
// The cancel fails deterministically only because
// `cancel_restore_transfer_scope_and_remove_staging` compares the recorded
// staging path with the sandbox and scope ids before it connects to the
// volume-manager socket. If that check moves after the connect, this test
// waits out the connect-retry budget instead.
#[tokio::test]
async fn suspend_restore_dir_keeps_a_previous_scope_it_cannot_cancel() {
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    crate::service::tests::service_tests::insert_test_sandbox(&conn, &id, SandboxState::Suspended);
    let previous = crate::db::RestoreTransferScopeRow {
        transfer_scope_id: pplx_space_snapshot_model::TransferScopeId::new(),
        execution_generation: Some(ExecutionGeneration::new(2).unwrap()),
        activation_attempt_id: Some("019c0000-0000-7000-8000-000000000002".parse().unwrap()),
        staging_dir: "/synthetic/foreign/staging".to_owned(),
    };
    assert!(
        crate::db::insert_restore_transfer_scope(
            &conn,
            &id,
            previous.transfer_scope_id,
            previous.execution_generation,
            previous.activation_attempt_id,
            &previous.staging_dir,
        )
        .unwrap()
    );
    let service = SandboxManagerService::for_test(conn);

    // A stale caller must not even try to cancel the current writer. The
    // invalid path below would fail differently if it reached cancellation.
    let row = service.lookup_sandbox(&id).unwrap();
    for (generation, attempt) in [
        (
            Some(ExecutionGeneration::new(1).unwrap()),
            previous.activation_attempt_id,
        ),
        (
            previous.execution_generation,
            Some("019c0000-0000-7000-8000-000000000001".parse().unwrap()),
        ),
    ] {
        let error = prepare_suspend_restore_dir(
            &service,
            &row,
            id.clone(),
            None,
            generation,
            attempt,
            None,
            None,
        )
        .await
        .unwrap_err();
        assert!(
            matches!(error, crate::snapshot_restore::RestoreError::AdmissionRejected(status)
            if status.code() == tonic::Code::Aborted)
        );
    }

    let error = prepare_suspend_restore_dir(
        &service,
        &row,
        id.clone(),
        Some("s3://snapshots/suspend/synthetic?region=us-east-1".to_owned()),
        Some(ExecutionGeneration::new(3).unwrap()),
        Some(SandboxActivationAttemptId::new()),
        None,
        None,
    )
    .await
    .expect_err("an uncancelled previous scope must stop the restore");

    assert_eq!(
        crate::db::restore_transfer_scope(&service.db_conn().unwrap(), &id).unwrap(),
        Some(previous),
        "{error:?}"
    );
    assert!(
        error
            .to_string()
            .contains("cancel previous restore transfer scope"),
        "{error:?}"
    );
}

/// The shape the cluster-controller sends to materialize an evacuated stopped
/// sandbox: its own id, a suspend checkpoint, and the exact URI of the disk
/// artifact the drain published for it.
fn materialize_stopped_request() -> StartRequest {
    materialize_stopped_request_for(&SandboxId::new().to_string())
}

pub(in crate::service) fn materialize_stopped_request_for(sandbox_id: &str) -> StartRequest {
    let artifact_snapshot_id = pplx_space_snapshot_model::SnapshotId::new();
    StartRequest {
        sandbox_id: sandbox_id.to_string(),
        checkpoint: Some(SUSPEND_CHECKPOINT.to_string()),
        suspend_restore_storage_uri: Some(format!(
            "s3://snapshots/suspend/{sandbox_id}/{artifact_snapshot_id}?region=us-east-1"
        )),
        target_state: crate::proto::WakeTargetState::Stopped as i32,
        expected_local_artifact_id: Some(
            pplx_space_snapshot_model::LocalArtifactId::new().to_string(),
        ),
        route_identity: Some(crate::proto::SpaceApiRouteIdentity {
            execution_generation: Some(7),
            ..Default::default()
        }),
        ..Default::default()
    }
}

#[test]
fn a_stopped_target_carries_through_the_request_boundary() {
    let context = StartSandboxContext::from_request(&materialize_stopped_request()).unwrap();

    assert_eq!(context.target_state, SandboxState::Stopped);
}

/// The property, in operator terms: asking for `stopped` can never turn into a
/// running microVM.
///
/// The stopped target is only reachable through the cross-node restore that
/// stages a disk artifact. Every other request shape that could carry it ends
/// in a boot — a fresh cold start, a checkpoint restore with no artifact to
/// stage, or a fork, which cold-boots the child by design. Refusing them at
/// the wire is the first half of "never reaches the hypervisor"; the
/// short-circuit in the start path is the second.
#[test]
fn a_stopped_target_is_refused_on_every_request_shape_that_would_boot() {
    let fresh_cold = StartRequest {
        checkpoint: None,
        suspend_restore_storage_uri: None,
        ..materialize_stopped_request()
    };
    let checkpoint_without_an_artifact = StartRequest {
        suspend_restore_storage_uri: None,
        ..materialize_stopped_request()
    };
    let uri_without_a_checkpoint = StartRequest {
        checkpoint: None,
        ..materialize_stopped_request()
    };

    for (description, request) in [
        ("a fresh cold start", fresh_cold),
        (
            "a checkpoint restore naming no artifact",
            checkpoint_without_an_artifact,
        ),
        (
            "an artifact URI with no checkpoint",
            uri_without_a_checkpoint,
        ),
    ] {
        let error = StartSandboxContext::from_request(&request)
            .err()
            .unwrap_or_else(|| panic!("{description} must not accept a stopped target"));
        assert_eq!(error.code(), tonic::Code::InvalidArgument, "{description}");
        assert!(
            error
                .message()
                .contains("stopped target state requires a suspend checkpoint"),
            "{description} produced the wrong refusal: {error}"
        );
    }
}

/// Fork and evacuation have opposite postconditions on the artifact pin — the
/// fork arm drops it so the staged disk stays an immutable source, the
/// evacuation arm keeps it because it is the sandbox's own disk. A request
/// asking for both would have to satisfy both.
///
/// It cannot be asked for, and the two refusals that prevent it both predate
/// this change: restore-as-new requires an empty checkpoint, and it requires
/// the `Started` target. The stopped materialization requires the opposite of
/// each. This asserts the property from both sides rather than adding a third
/// check, which would name itself as the mechanism and never run.
#[test]
fn a_stopped_target_and_a_fork_cannot_be_requested_together() {
    let source_sandbox_id = SandboxId::new();
    let artifact_snapshot_id = pplx_space_snapshot_model::SnapshotId::new();
    let fork_context = crate::proto::RestoreArtifactAsNewContext {
        source_sandbox_id: source_sandbox_id.to_string(),
        artifact_snapshot_id: artifact_snapshot_id.to_string(),
        target_owner: format!("user:{}", uuid::Uuid::now_v7()),
        artifact_kind: crate::proto::ArtifactKind::Disk as i32,
        disk_io_max_operations_per_sec: None,
        disk_io_max_bandwidth_mib_per_sec: None,
        volume_encryption: false,
    };
    let fork_storage_uri = format!(
        "s3://snapshots/suspend/{source_sandbox_id}/{artifact_snapshot_id}?region=us-east-1"
    );

    // With the checkpoint the stopped target requires, the fork arm refuses on
    // its cold-start requirement.
    let with_checkpoint = StartRequest {
        suspend_restore_storage_uri: Some(fork_storage_uri.clone()),
        restore_artifact_as_new: Some(fork_context.clone()),
        ..materialize_stopped_request()
    };
    let error = StartSandboxContext::from_request(&with_checkpoint)
        .err()
        .expect("a fork carrying a suspend checkpoint must be refused");
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert!(
        error.message().contains("requires a cold start"),
        "unexpected refusal: {error}"
    );

    // Without it, the fork arm refuses on its target: restore-as-new
    // cold-boots the child, so it cannot land in `stopped`.
    let without_checkpoint = StartRequest {
        checkpoint: None,
        suspend_restore_storage_uri: Some(fork_storage_uri),
        restore_artifact_as_new: Some(fork_context),
        ..materialize_stopped_request()
    };
    let error = StartSandboxContext::from_request(&without_checkpoint)
        .err()
        .expect("a fork asking for a stopped target must be refused");
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert!(
        error
            .message()
            .contains("cold-boots into the started lifecycle"),
        "unexpected refusal: {error}"
    );
}

/// The property, in operator terms: "your bytes are here" must never be
/// answered for older bytes.
///
/// A sandbox that ran and stopped on a node earlier leaves the same shape an
/// evacuation does — `Stopped`, pinning a `disk`/`stop` artifact — so the
/// lifecycle cannot distinguish them. If the node reported convergence on the
/// state match alone, the cluster would be free to retire the source while
/// this node still held the older rootfs, and the user would silently get it
/// back.
///
/// The request names the artifact it expects, so the decision is a local
/// comparison. Every way of failing to be that artifact is refused: a
/// different id, no pin at all, and a pin of the wrong kind or origin — the
/// last because an id alone does not say the bytes are an evacuated disk
/// rather than a suspend checkpoint or a user's named snapshot.
#[test]
fn only_the_requested_artifact_lets_a_stopped_row_pass() {
    use crate::db::edges;
    use pplx_space_snapshot_model::LocalArtifactId;
    let pinned = LocalArtifactId::new();
    let other = LocalArtifactId::new();

    // Rows are built through the writers that leave each shape, each in a
    // database of its own because an artifact id is the catalog's key.
    let row = |build: &dyn Fn(&crate::db::Connection, &str)| {
        let conn = crate::db::test_conn();
        let id = SandboxId::new().to_string();
        insert_suspended_test_sandbox(&conn, &id);
        build(&conn, &id);
        crate::db::get_sandbox(&conn, &id).unwrap().unwrap()
    };
    let apply = |conn: &crate::db::Connection, id: &str, edge: &'static crate::db::Edge| {
        crate::db::test_fixtures::state_write_fixtures::apply_edge(conn, id, edge);
    };
    let evacuated = row(&|conn, id| stop_pinning_disk_artifact(conn, id, pinned));

    verify_stopped_materialization(&evacuated, pinned)
        .expect("a row pinning exactly the requested stop-origin disk is the materialization");

    for (description, candidate, expected) in [
        (
            "a row pinning a different artifact — residue from an earlier life",
            row(&|conn, id| stop_pinning_disk_artifact(conn, id, other)),
            pinned,
        ),
        (
            "a stopped row with no pin at all",
            row(&|conn, id| {
                let outcome = crate::db::stop_suspended_for_auto_lifecycle(conn, id).unwrap();
                let crate::db::StateWriteOutcome::Applied { .. } = outcome else {
                    panic!("the suspended row must stop: {outcome:?}");
                };
            }),
            pinned,
        ),
        (
            // The auto-lifecycle Stop kept a suspended row's pin before it
            // learned to drop it, so older releases left this shape.
            "a pin of the right id but a suspend checkpoint's kind and origin",
            row(&|conn, id| {
                crate::db::adopt_suspended_local_artifact(conn, id, pinned, "/tmp/snapshot")
                    .unwrap()
                    .then_some(())
                    .expect("the suspended row must adopt the checkpoint");
                apply(conn, id, &edges::AUTO_LIFECYCLE_STOP_SUSPENDED);
            }),
            pinned,
        ),
        (
            // Releases before f2184a1e restaged a full process-snapshot rollback's
            // stopped row as suspended without dropping its pin, so a node may still
            // hold this shape; the rollback now drops the pin first.
            "a row that is not stopped",
            row(&|conn, id| {
                stop_pinning_disk_artifact(conn, id, pinned);
                apply(conn, id, &edges::PROCESS_SNAPSHOT_ROLLBACK_RESTAGE);
            }),
            pinned,
        ),
    ] {
        let error = verify_stopped_materialization(&candidate, expected)
            .expect_err(&format!("{description} must not pass as materialized"));
        assert_eq!(
            error.code(),
            tonic::Code::FailedPrecondition,
            "{description}"
        );
    }
}

/// The second stopped boundary sits after the pending cleanup.
///
/// Production reaches this point from the `CleanupRestoring` arm; the fixture
/// is the `cleanup_required` row with a `MarkSuspended` intent that arm leaves,
/// handed straight to `restore_suspended_checkpoint_start`.
/// `restore_suspended_checkpoint_start` runs that cleanup synchronously before
/// the second stopped boundary; in a unit test the cleanup fails for want of a
/// node-manager, so the error has to come from the cleanup executor rather
/// than from `verify_stopped_materialization` answering first. The boundary's
/// own refusal of the row a cleanup leaves is
/// `a_stopped_target_refuses_a_suspended_row_after_the_cleanup`.
#[tokio::test]
async fn the_second_stopped_boundary_sits_after_the_pending_cleanup() {
    let conn = crate::db::test_conn();
    let sandbox_id = SandboxId::new().to_string();
    insert_suspended_test_sandbox(&conn, &sandbox_id);
    // The shape a restore that finds a pending `mark_suspended` intent hands
    // to cleanup: the intent, and a row that the cleanup will move to
    // `suspended`, not to `stopped`.
    crate::db::test_fixtures::begin_activation(
        &conn,
        &sandbox_id,
        SandboxState::Suspended,
        crate::db::ActivationKind::Restore,
        None,
        None,
    )
    .unwrap()
    .expect("the suspended row must admit a restore");
    crate::db::mark_cleanup_required(
        &conn,
        &sandbox_id,
        true,
        CleanupCompletion::MarkSuspended,
        "checkpoint retry found an ambiguous restoring runtime",
    )
    .unwrap();
    let handed_off = crate::db::read::sandbox(&conn, &sandbox_id)
        .unwrap()
        .unwrap();
    (handed_off.state == SandboxStatus::CLEANUP_REQUIRED
        && handed_off.cleanup_completion == Some(CleanupCompletion::MarkSuspended))
    .then_some(())
    .expect("the restoring row must be handed to cleanup");
    let service = recovery_test_service(conn);
    let request = materialize_stopped_request_for(&sandbox_id);
    let mut ctx = StartSandboxContext::from_request(&request).unwrap();
    let sandbox = service.lookup_sandbox(&sandbox_id).unwrap();

    let error = service
        .restore_suspended_checkpoint_start(
            &request,
            sandbox,
            &mut ctx,
            RestoredSnapshotProvenance::default(),
            None,
        )
        .await
        .expect_err("a unit test has no node-manager to complete the retirement with");

    // The cleanup was attempted — the boundary did not answer this row. The
    // synchronous cleanup runs through the durable cleanup executor, whose
    // context names the failure; a boundary placed above the cleanup would
    // instead answer with `verify_stopped_materialization`'s refusal.
    assert!(
        error.message().contains("durable sandbox cleanup"),
        "the pending cleanup must be driven, not skipped; got: {error}"
    );
    assert!(
        !error.message().contains("cannot materialize"),
        "the stopped boundary must not answer before the cleanup; got: {error}"
    );
}

/// Stop suspended `sandbox_id` and pin `pin`, a `stop`-origin disk artifact,
/// as the auto-lifecycle Stop and the stopped publication write them.
fn stop_pinning_disk_artifact(
    conn: &crate::db::Connection,
    sandbox_id: &str,
    pin: pplx_space_snapshot_model::LocalArtifactId,
) {
    let outcome = crate::db::stop_suspended_for_auto_lifecycle(conn, sandbox_id).unwrap();
    let crate::db::StateWriteOutcome::Applied { .. } = outcome else {
        panic!("the suspended row must stop: {outcome:?}");
    };
    let execution = crate::db::read::sandbox(conn, sandbox_id)
        .unwrap()
        .unwrap()
        .node_execution_id;
    crate::db::publish_stopped_artifact(conn, sandbox_id, execution, pin, "/tmp/disk").unwrap();
}

/// What a resumed materialization returns once its retry has finished.
///
/// The `ResumeRestoring` arm re-stages the disk artifact, finalizes the row,
/// and re-reads it — leaving `Stopped`, which is the state this drives the
/// function with. Everything after that point in
/// `restore_suspended_checkpoint_start` restores and launches a VM, and it
/// opens with an `expected suspended` precondition that a `Stopped` row fails.
/// So the resumed materialization has to be answered before it, and this is
/// the assertion that the answer is placed there: delete the stopped return
/// and this call comes back `FailedPrecondition … expected suspended` instead.
///
/// The sibling tests in `service::tests` cover the entry into this function;
/// they stop at the staging-lock deferral, so this is the half that reaches
/// past it without needing object storage.
#[tokio::test]
async fn a_resumed_stopped_materialization_is_answered_before_the_launch() {
    let conn = crate::db::test_conn();
    let sandbox_id = SandboxId::new().to_string();
    insert_suspended_test_sandbox(&conn, &sandbox_id);
    let pin = pplx_space_snapshot_model::LocalArtifactId::new();
    stop_pinning_disk_artifact(&conn, &sandbox_id, pin);
    let service = recovery_test_service(conn);
    let mut request = materialize_stopped_request_for(&sandbox_id);
    // The resumed row pins what the retry staged, so the request has to expect
    // that same artifact — a mismatch here is the stale-row refusal, not this
    // test's subject.
    request.expected_local_artifact_id = Some(pin.to_string());
    let mut ctx = StartSandboxContext::from_request(&request).unwrap();
    let sandbox = service.lookup_sandbox(&sandbox_id).unwrap();

    let response = service
        .restore_suspended_checkpoint_start(
            &request,
            sandbox,
            &mut ctx,
            RestoredSnapshotProvenance::default(),
            None,
        )
        .await
        .expect("a resumed materialization must be reported, not refused for not being suspended")
        .into_inner();

    // Only the identity is asserted on the reply: `materialized_stopped_response`
    // builds it with `..Default::default()`, so `pid == 0` and
    // `route_identity.is_none()` would hold even with the behaviour they name
    // removed. What can actually fail is that the call succeeded at all, and
    // what the row looks like afterwards.
    assert_eq!(response.sandbox_id, sandbox_id);
    let row = service.lookup_sandbox(&sandbox_id).unwrap();
    assert_eq!(row.state, SandboxStatus::from(SandboxState::Stopped));
    assert_eq!(
        row.current_local_artifact_id,
        Some(pin),
        "answering the resume must not disturb the pin the retry just wrote"
    );
}

/// Names the branch the stopped short-circuit has to get in front of.
///
/// A `Suspended` row under a suspend checkpoint classifies as
/// `ResumeSuspendCheckpoint`, whose handler restores the VM and launches it.
/// `a_stopped_target_refuses_a_row_it_did_not_materialize` in
/// `service::tests` asserts that a stopped target refuses that same row
/// instead; this is the half that shows the alternative was a launch.
#[test]
fn a_suspended_row_under_a_checkpoint_is_a_launching_fixture() {
    assert_eq!(
        interrupted_restore_action(SUSPEND_CHECKPOINT, SandboxState::Suspended, None, false),
        InterruptedRestoreAction::ResumeSuspendCheckpoint
    );
}

/// A stopped target with no expected artifact id is refused at the wire, so no
/// boundary can be reached without the evidence it compares.
#[test]
fn a_stopped_target_requires_the_expected_artifact_id() {
    let mut request = materialize_stopped_request();
    request.expected_local_artifact_id = None;

    let error = StartSandboxContext::from_request(&request)
        .err()
        .expect("a stopped target without the expected artifact id must be refused");

    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert!(
        error
            .message()
            .contains("requires expected_local_artifact_id"),
        "unexpected refusal: {error}"
    );
}

#[test]
fn the_stopped_target_selects_the_evacuation_finalize_arm() {
    let request = materialize_stopped_request();
    let expected: pplx_space_snapshot_model::LocalArtifactId = request
        .expected_local_artifact_id
        .as_deref()
        .unwrap()
        .parse()
        .unwrap();
    let ctx = StartSandboxContext::from_request(&request).unwrap();

    assert_eq!(
        ctx.restore_target,
        CrossNodeRestoreTarget::StoppedDiskArtifact { expected },
        "the target must carry the artifact the finalize compares against"
    );

    // Every other target keeps taking the historical checkpoint arm.
    for target_state in [
        crate::proto::WakeTargetState::Started,
        crate::proto::WakeTargetState::Paused,
    ] {
        let mut other = materialize_stopped_request();
        other.target_state = target_state as i32;
        other.expected_local_artifact_id = None;
        let ctx = StartSandboxContext::from_request(&other).unwrap();
        assert_eq!(
            ctx.restore_target,
            CrossNodeRestoreTarget::SuspendedCheckpoint { expected: None },
            "{target_state:?} without a pin must keep taking the unpinned checkpoint arm"
        );

        other.expected_local_artifact_id = Some(expected.to_string());
        let pinned_ctx = StartSandboxContext::from_request(&other).unwrap();
        assert_eq!(
            pinned_ctx.restore_target,
            CrossNodeRestoreTarget::SuspendedCheckpoint {
                expected: Some(expected),
            },
            "{target_state:?} with a pin must carry expected into SuspendedCheckpoint"
        );
    }
}

/// The checkpoint launch refuses a stopped target on its own, so a path that
/// reaches it without passing through a `Start` stopped boundary fails rather
/// than booting. The same row and launch with a `Started` target get past the
/// refusal, which is what makes the refusal observable here.
#[tokio::test]
async fn a_checkpoint_launch_refuses_a_stopped_target() {
    let conn = crate::db::test_conn();
    let sandbox_id = SandboxId::new().to_string();
    insert_suspended_test_sandbox(&conn, &sandbox_id);
    let service = recovery_test_service(conn);
    let sandbox = service.lookup_sandbox(&sandbox_id).unwrap();

    for target_state in [SandboxState::Stopped, SandboxState::Started] {
        let outcome = tokio::time::timeout(
            std::time::Duration::from_secs(20),
            service.start_from_checkpoint(StartFromCheckpointLaunch {
                vcpu: None,
                activation_auto_lifecycle: None,
                operation_activation_attempt_id: None,
                sandbox: &sandbox,
                blocking: false,
                netns_path: None,
                target_state,
                execution_generation: None,
                space_api_route_identity: Default::default(),
                route_identity_provenance:
                    crate::auto_lifecycle_delete_receipts::RouteIdentityProvenance::Unfenced,
                open_activation_claim_eligible: false,
                restored_snapshot: RestoredSnapshotProvenance::default(),
                expected_node_execution: None,
            }),
        )
        .await
        .expect("the launch must not hang in a unit test");
        let refused = matches!(
            &outcome,
            Err(status) if status.message().contains("a checkpoint launch never runs for it")
        );
        assert_eq!(
            refused,
            target_state == SandboxState::Stopped,
            "{target_state:?}: {:?}",
            outcome.map(|_| ())
        );
    }
}

/// `expected_local_artifact_id` compares a staged suspend or stopped-disk
/// sidecar. Sent without the `suspend` checkpoint it would be silently ignored,
/// so cold and non-suspend starts refuse it at the wire instead.
#[test]
fn an_expected_artifact_without_the_suspend_checkpoint_is_refused() {
    let request = materialize_stopped_request();
    StartSandboxContext::from_request(&request).expect("the stopped request is valid");

    for checkpoint in [None, Some(String::new()), Some("rolling-0".to_string())] {
        let mut cold = request.clone();
        cold.target_state = crate::proto::WakeTargetState::Started as i32;
        cold.checkpoint = checkpoint.clone();
        cold.suspend_restore_storage_uri = None;
        let error = StartSandboxContext::from_request(&cold)
            .err()
            .unwrap_or_else(|| {
                panic!("checkpoint={checkpoint:?} with an expected artifact must be refused")
            });
        assert_eq!(
            error.code(),
            tonic::Code::InvalidArgument,
            "checkpoint={checkpoint:?}"
        );
        assert!(
            error
                .message()
                .contains("expected_local_artifact_id requires the suspend checkpoint"),
            "checkpoint={checkpoint:?}: {error}"
        );

        cold.expected_local_artifact_id = None;
        StartSandboxContext::from_request(&cold).unwrap_or_else(|error| {
            panic!("checkpoint={checkpoint:?} without the id stays valid: {error}")
        });
    }
}

#[tokio::test]
async fn stale_local_pin_with_instance_rootfs_stages_expected_artifact_and_refuses_mismatch() {
    let cache_dir = tempfile::tempdir().unwrap();
    let sandbox_id = SandboxId::new().to_string();
    let stale_pin = LocalArtifactId::new();
    let fresh_pin = LocalArtifactId::new();
    let service = SandboxManagerService::new_with_options(
        crate::db::test_conn(),
        crate::service::SandboxManagerServiceOptions::for_test_in(cache_dir.path()),
    );
    write_suspend_snapshot_files(
        service.cache_root(),
        &sandbox_id,
        LOCAL_SNAPSHOT_DIR,
        crate::snapshot_upload::COMMON_VM_ARTIFACTS,
    );
    let instance_dir = service
        .cache_root()
        .join(&sandbox_id)
        .join(LOCAL_INSTANCE_DIR);
    std::fs::create_dir_all(&instance_dir).unwrap();
    std::fs::write(instance_dir.join("rootfs.ext4"), b"stale-rootfs").unwrap();

    // A mismatched remote sidecar maps to permanent FailedPrecondition rather
    // than retryable Unavailable.
    let mut provenance = RestoredSnapshotProvenance::default();
    let mismatch = stage_remote_suspend_restore_if_needed(
        &sandbox_id,
        &service,
        SuspendRestorePlacement::SourceNode,
        None,
        Some(stale_pin),
        Some(fresh_pin),
        &mut provenance,
        |_, _| async move {
            Err(
                crate::snapshot_restore::RestoreError::SuspendedRestoreArtifactMismatch {
                    expected: fresh_pin,
                    staged: Some(stale_pin),
                },
            )
        },
    )
    .await
    .expect_err("mismatched remote sidecar must fail");
    assert_eq!(mismatch.code(), tonic::Code::FailedPrecondition);

    // When the remote sidecar matches `fresh_pin`, staging proceeds even with
    // `instance/rootfs.ext4` present from the stale local checkpoint and
    // records the staged artifact pin on `provenance`.
    stage_remote_suspend_restore_if_needed(
        &sandbox_id,
        &service,
        SuspendRestorePlacement::SourceNode,
        None,
        Some(stale_pin),
        Some(fresh_pin),
        &mut provenance,
        |_, _| async move {
            Ok(RestoredSnapshotProvenance {
                preparation: None,
                storage_uri: Some("s3://space-test/fresh?region=us-east-1".to_string()),
                local_artifact_id: Some(fresh_pin.to_string()),
            })
        },
    )
    .await
    .expect("stale local pin should stage fresh remote checkpoint");
    assert_eq!(
        provenance.local_artifact_id.as_deref(),
        Some(fresh_pin.to_string().as_str())
    );
}

#[tokio::test]
async fn dropped_row_source_node_discards_local_memory_and_stages_disk_while_matching_pin_uses_local()
 {
    let cache_dir = tempfile::tempdir().expect("temp cache dir");
    let sandbox_id = SandboxId::new().to_string();
    let checkpoint_pin = LocalArtifactId::new();
    let disk_pin = LocalArtifactId::new();
    let disk_uri = "s3://space-test/dropped-disk?region=us-east-1";

    let service = SandboxManagerService::new_with_options(
        crate::db::test_conn(),
        crate::service::SandboxManagerServiceOptions::for_test_in(cache_dir.path()),
    );
    let snapshot_dir = service
        .cache_root()
        .join(&sandbox_id)
        .join(LOCAL_SNAPSHOT_DIR);
    std::fs::create_dir_all(&snapshot_dir).unwrap();
    std::fs::write(snapshot_dir.join("vmstate"), b"checkpoint-vmstate").unwrap();
    std::fs::write(snapshot_dir.join("memory"), b"checkpoint-memory").unwrap();
    std::fs::write(snapshot_dir.join("snapshot.luks"), b"checkpoint-luks").unwrap();
    std::fs::write(snapshot_dir.join("snapshot.json"), b"{}").unwrap();
    let instance_dir = service
        .cache_root()
        .join(&sandbox_id)
        .join(LOCAL_INSTANCE_DIR);
    std::fs::create_dir_all(&instance_dir).unwrap();
    std::fs::write(instance_dir.join("rootfs.ext4"), b"checkpoint-rootfs").unwrap();

    // A row never dropped names its full checkpoint (`checkpoint_pin`), so a
    // same-node restore keeps its local bytes even when S3 also holds a backup.
    let mut keep_local_provenance = RestoredSnapshotProvenance::default();
    stage_remote_suspend_restore_if_needed(
        &sandbox_id,
        &service,
        SuspendRestorePlacement::SourceNode,
        Some("s3://space-test/full-backup?region=us-east-1"),
        Some(checkpoint_pin),
        Some(checkpoint_pin),
        &mut keep_local_provenance,
        |_, _| async { panic!("same-node matching pin must not stage from S3") },
    )
    .await
    .expect("matching full checkpoint pin should use local copy");
    assert!(keep_local_provenance.storage_uri.is_none());
    assert!(snapshot_dir.join("vmstate").exists());
    assert!(snapshot_dir.join("memory").exists());

    // On a dropped row's source node, the restore request sends `RemoteOnly`
    // (no source-node annotation), the disk URI, and `disk_pin` (`!= checkpoint_pin`).
    // Even if scheduled onto that node, `decide_suspend_restore` stages the
    // disk from S3 and `remove_stale_checkpoint_runtime_files` discards the
    // node-held `vmstate`, `memory`, and `snapshot.luks`.
    for placement in [
        SuspendRestorePlacement::RemoteOnly,
        SuspendRestorePlacement::SourceNode,
    ] {
        std::fs::write(snapshot_dir.join("vmstate"), b"checkpoint-vmstate").unwrap();
        std::fs::write(snapshot_dir.join("memory"), b"checkpoint-memory").unwrap();
        std::fs::write(snapshot_dir.join("snapshot.luks"), b"checkpoint-luks").unwrap();

        let staged_snapshot_dir = snapshot_dir.clone();
        let mut dropped_provenance = RestoredSnapshotProvenance::default();
        stage_remote_suspend_restore_if_needed(
            &sandbox_id,
            &service,
            placement,
            Some(disk_uri),
            Some(checkpoint_pin),
            Some(disk_pin),
            &mut dropped_provenance,
            |_, uri| {
                let staged_snapshot_dir = staged_snapshot_dir.clone();
                async move {
                    assert_eq!(uri.as_deref(), Some(disk_uri));
                    crate::snapshot_restore::remove_stale_checkpoint_runtime_files(
                        &staged_snapshot_dir,
                    )
                    .await?;
                    Ok(RestoredSnapshotProvenance {
                        preparation: None,
                        storage_uri: Some(disk_uri.to_string()),
                        local_artifact_id: Some(disk_pin.to_string()),
                    })
                }
            },
        )
        .await
        .expect("dropped row on source node should discard memory and stage disk");
        assert_eq!(
            dropped_provenance.local_artifact_id.as_deref(),
            Some(disk_pin.to_string().as_str())
        );
        assert!(!snapshot_dir.join("vmstate").exists());
        assert!(!snapshot_dir.join("memory").exists());
        assert!(!snapshot_dir.join("snapshot.luks").exists());
        assert!(snapshot_dir.join("snapshot.json").exists());
    }
}

/// The second stopped boundary refuses a `Suspended` row — the shape a driven
/// cleanup leaves — rather than letting the `expected suspended` path carry it
/// to the launch. The assertion is the boundary's own message, so a refusal
/// from anywhere past it would fail the test.
#[tokio::test]
async fn a_stopped_target_refuses_a_suspended_row_after_the_cleanup() {
    let conn = crate::db::test_conn();
    let sandbox_id = SandboxId::new().to_string();
    insert_suspended_test_sandbox(&conn, &sandbox_id);
    let service = recovery_test_service(conn);
    let request = materialize_stopped_request_for(&sandbox_id);
    let mut ctx = StartSandboxContext::from_request(&request).unwrap();
    let sandbox = service.lookup_sandbox(&sandbox_id).unwrap();

    let error = service
        .restore_suspended_checkpoint_start(
            &request,
            sandbox,
            &mut ctx,
            RestoredSnapshotProvenance::default(),
            None,
        )
        .await
        .expect_err("a suspended row is not the requested stopped materialization");

    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert!(
        error
            .message()
            .contains("as stopped while local state is suspended"),
        "the stopped boundary must refuse it, not the launch backstop: {error}"
    );
    let row = service.lookup_sandbox(&sandbox_id).unwrap();
    assert_eq!(row.state, SandboxStatus::from(SandboxState::Suspended));
}

/// The stopped boundary vouches for an inert disk, not just a row: a `Stopped`
/// row that pins exactly the requested artifact is refused when its rootfs is
/// missing or its Firecracker runtime is still live, and the otherwise-identical
/// row with the rootfs present and no live runtime converges. A rootfs check
/// that errors is refused too, with its own reason. Both probes assert
/// they are asked about this sandbox, so a wrong-id probe can't pass. Both `Start`
/// return sites are driven — the first boundary through `start_sandbox`, the
/// second through `restore_suspended_checkpoint_start` — so neither can vouch
/// for a live VM.
#[tokio::test]
async fn a_stopped_row_is_reported_materialized_only_when_inert_and_present() {
    // (rootfs probe answer — `None` is an I/O error, runtime live, expected refusal)
    let cases = [
        (Some(true), false, None),
        (
            Some(true),
            true,
            Some((tonic::Code::FailedPrecondition, "its runtime is still live")),
        ),
        (
            Some(false),
            false,
            Some((tonic::Code::FailedPrecondition, "its rootfs is missing")),
        ),
        (
            None,
            false,
            Some((
                tonic::Code::FailedPrecondition,
                "its rootfs could not be checked",
            )),
        ),
    ];
    for (rootfs_present, runtime_live, refusal) in cases {
        let conn = crate::db::test_conn();
        let sandbox_id = SandboxId::new().to_string();
        insert_suspended_test_sandbox(&conn, &sandbox_id);
        let pin = pplx_space_snapshot_model::LocalArtifactId::new();
        stop_pinning_disk_artifact(&conn, &sandbox_id, pin);
        let service = SandboxManagerService::new_with_options(
            conn,
            crate::service::SandboxManagerServiceOptions {
                sandbox_runtime_live: std::sync::Arc::new({
                    let expected_id = sandbox_id.clone();
                    move |id| {
                        assert_eq!(
                            id, expected_id,
                            "the liveness probe asked about another sandbox"
                        );
                        runtime_live
                    }
                }),
                sandbox_rootfs_present: std::sync::Arc::new({
                    let expected_id = sandbox_id.clone();
                    move |id| {
                        assert_eq!(
                            id, expected_id,
                            "the rootfs probe asked about another sandbox"
                        );
                        rootfs_present.ok_or_else(|| {
                            std::io::Error::from(std::io::ErrorKind::PermissionDenied)
                        })
                    }
                }),
                ..crate::service::SandboxManagerServiceOptions::for_test()
            },
        );
        let mut request = materialize_stopped_request_for(&sandbox_id);
        request.expected_local_artifact_id = Some(pin.to_string());

        let first = tokio::time::timeout(
            std::time::Duration::from_secs(20),
            service.start_sandbox(request.clone(), false),
        )
        .await
        .expect("a stopped target must not wait on a launch");
        let mut ctx = StartSandboxContext::from_request(&request).unwrap();
        let sandbox = service.lookup_sandbox(&sandbox_id).unwrap();
        let second = tokio::time::timeout(
            std::time::Duration::from_secs(20),
            service.restore_suspended_checkpoint_start(
                &request,
                sandbox,
                &mut ctx,
                RestoredSnapshotProvenance::default(),
                None,
            ),
        )
        .await
        .expect("the second boundary answers from local state without waiting");

        for (site, outcome) in [("first boundary", first), ("second boundary", second)] {
            match refusal {
                None => assert_eq!(
                    outcome
                        .unwrap_or_else(|error| panic!(
                            "{site}: an inert, present row converges: {error}"
                        ))
                        .into_inner()
                        .sandbox_id,
                    sandbox_id
                ),
                Some((code, reason)) => {
                    let error = outcome.expect_err(&format!(
                        "{site}: rootfs={rootfs_present:?} live={runtime_live} must not be vouched for"
                    ));
                    assert_eq!(error.code(), code, "{site}");
                    assert!(
                        error.message().contains(reason),
                        "{site}: unexpected refusal: {error}"
                    );
                }
            }
        }
    }
}

/// The stopped boundary applies the route-identity fence before it vouches for
/// an existing row: a request aimed at another node is refused, though the row
/// pins exactly the artifact it names.
#[tokio::test]
async fn a_stopped_row_is_not_vouched_for_to_a_request_fenced_elsewhere() {
    let conn = crate::db::test_conn();
    let sandbox_id = SandboxId::new().to_string();
    insert_suspended_test_sandbox(&conn, &sandbox_id);
    let pin = pplx_space_snapshot_model::LocalArtifactId::new();
    stop_pinning_disk_artifact(&conn, &sandbox_id, pin);
    let service = recovery_test_service(conn);
    let mut request = materialize_stopped_request_for(&sandbox_id);
    request.expected_local_artifact_id = Some(pin.to_string());
    request.route_identity = Some(crate::proto::SpaceApiRouteIdentity {
        route_generation: Some(7),
        execution_generation: Some(7),
        current_node_id: Some("019f8000-0000-7000-8000-0000000000ee".to_string()),
        ..Default::default()
    });

    let error = tokio::time::timeout(
        std::time::Duration::from_secs(20),
        service.start_sandbox(request, false),
    )
    .await
    .expect("a stopped target must not wait on a launch")
    .expect_err("a request fenced to another node must not be told the sandbox converged");

    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert!(
        error
            .message()
            .contains("runtime activation identity targets node"),
        "the route-identity fence must be what refuses it: {error}"
    );
}

/// The second stopped boundary applies the route-identity fence itself: a
/// `Stopped` row a concurrent materialization finalized reaches it without the
/// resume arm, so a request fenced to another node must still be refused.
#[tokio::test]
async fn the_second_stopped_boundary_fences_the_request_too() {
    let conn = crate::db::test_conn();
    let sandbox_id = SandboxId::new().to_string();
    insert_suspended_test_sandbox(&conn, &sandbox_id);
    let pin = pplx_space_snapshot_model::LocalArtifactId::new();
    stop_pinning_disk_artifact(&conn, &sandbox_id, pin);
    let service = recovery_test_service(conn);
    let mut request = materialize_stopped_request_for(&sandbox_id);
    request.expected_local_artifact_id = Some(pin.to_string());
    request.route_identity = Some(crate::proto::SpaceApiRouteIdentity {
        route_generation: Some(7),
        execution_generation: Some(7),
        current_node_id: Some("019f8000-0000-7000-8000-0000000000ee".to_string()),
        ..Default::default()
    });
    let mut ctx = StartSandboxContext::from_request(&request).unwrap();
    let sandbox = service.lookup_sandbox(&sandbox_id).unwrap();

    let error = service
        .restore_suspended_checkpoint_start(
            &request,
            sandbox,
            &mut ctx,
            RestoredSnapshotProvenance::default(),
            None,
        )
        .await
        .expect_err("a request fenced to another node must not be told the sandbox converged");

    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert!(
        error
            .message()
            .contains("runtime activation identity targets node"),
        "the route-identity fence must be what refuses it: {error}"
    );
}

/// A cold boot of a `created` row passes the VM launch-time admission as a
/// cold activation. While the node is sealed the admission refuses it, and
/// the row stays `created`. After the unseal the row's local owner holds no
/// route identity, so the start is refused at the route-identity check that
/// follows admission, before it claims the row.
#[tokio::test]
async fn cold_boot_is_admitted_as_a_cold_activation() {
    use crate::service::start_support::REQUESTED_VM_ACTIVATIONS;
    use crate::service::tests::service_tests::insert_test_sandbox;
    use pplx_space_template_mgr_client::proto::GetTemplateResponse;

    let template = tempfile::tempdir().unwrap();
    std::fs::write(
        template.path().join("metadata.json"),
        serde_json::json!({
            "arch": std::env::consts::ARCH,
            "spaced_version": pplx_space_spaced_protocol::spaced_version(),
            "spaced_compatibility_family": pplx_space_spaced_guest_protocol::spaced_compatibility_family(),
        })
        .to_string(),
    )
    .unwrap();
    let template_dir = template.path().to_str().unwrap().to_owned();
    let templates = Arc::new(crate::template_resolver::fake::FakeTemplateResolver::new(
        move || {
            Ok(tonic::Response::new(GetTemplateResponse {
                template_dir: template_dir.clone(),
                arch: std::env::consts::ARCH.into(),
                network_policy_authority: crate::db::PolicyAuthority::Local.as_proto_i32(),
                auto_lifecycle_authority: crate::db::PolicyAuthority::Local.as_proto_i32(),
                ..Default::default()
            }))
        },
    ));
    let conn = crate::db::test_conn();
    let sandbox_id = SandboxId::new().to_string();
    insert_test_sandbox(&conn, &sandbox_id, SandboxState::Created);
    let scratch = tempfile::tempdir().unwrap();
    let service = SandboxManagerService::new_with_options(
        conn,
        crate::service::SandboxManagerServiceOptions {
            template_resolver: templates,
            ..crate::service::SandboxManagerServiceOptions::for_test_in(scratch.path())
        },
    );

    let admitted = Arc::new(std::sync::Mutex::new(Vec::new()));
    let start = || {
        REQUESTED_VM_ACTIVATIONS.scope(
            Arc::clone(&admitted),
            service.start_sandbox(
                StartRequest {
                    sandbox_id: sandbox_id.clone(),
                    ..Default::default()
                },
                false,
            ),
        )
    };
    service.activation_seal.seal(&service.db, 1).unwrap();
    let sealed = start()
        .await
        .expect_err("a sealed node refuses the cold boot");
    assert_eq!(sealed.code(), tonic::Code::FailedPrecondition, "{sealed:?}");
    assert!(
        sealed
            .message()
            .contains(crate::activation_seal::ACTIVATIONS_SEALED_MARKER),
        "{sealed:?}"
    );
    assert_eq!(
        service.lookup_sandbox(&sandbox_id).unwrap().state,
        SandboxStatus::from(SandboxState::Created)
    );
    assert_eq!(
        std::mem::take(&mut *admitted.lock().unwrap()),
        vec![ActivationAdmissionKind::Cold]
    );

    service.activation_seal.unseal(&service.db, 1).unwrap();
    let error = start()
        .await
        .expect_err("a local owner's start has no route identity to activate with");

    assert!(
        error
            .message()
            .contains("requires an authoritative route identity"),
        "the start stops at the route-identity check after admission: {error}"
    );
    assert_eq!(
        *admitted.lock().unwrap(),
        vec![ActivationAdmissionKind::Cold]
    );
    assert_eq!(
        service.lookup_sandbox(&sandbox_id).unwrap().state,
        SandboxStatus::from(SandboxState::Created)
    );
    service.activation_seal.assert_quiesced();
}

#[tokio::test]
async fn already_staged_shortcut_restages_when_sqlite_pin_was_superseded() {
    let cache_dir = tempfile::tempdir().unwrap();
    let sandbox_id = SandboxId::new().to_string();
    let service = SandboxManagerService::new_with_options(
        crate::db::test_conn(),
        crate::service::SandboxManagerServiceOptions::for_test_in(cache_dir.path()),
    );
    let snapshot_dir = service
        .cache_root()
        .join(&sandbox_id)
        .join(LOCAL_SNAPSHOT_DIR);
    std::fs::create_dir_all(&snapshot_dir).unwrap();
    std::fs::write(snapshot_dir.join("vmstate"), b"vmstate-B").unwrap();
    std::fs::write(snapshot_dir.join("memory"), b"memory-B").unwrap();

    let artifact_a = LocalArtifactId::new();
    let artifact_b = LocalArtifactId::new();
    let uri_a = "s3://bucket/prefix/a";
    let mut provenance = RestoredSnapshotProvenance {
        preparation: None,
        storage_uri: Some(uri_a.to_string()),
        local_artifact_id: Some(artifact_a.to_string()),
    };

    // Request A staged A earlier, then Request B superseded SQLite to pin B.
    // The shortcut must check the current SQLite pin (B) and restage A instead
    // of launching B.
    let restaged = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let restaged_cb = std::sync::Arc::clone(&restaged);
    stage_remote_suspend_restore_if_needed(
        &sandbox_id,
        &service,
        SuspendRestorePlacement::SourceNode,
        Some(uri_a),
        Some(artifact_b),
        Some(artifact_a),
        &mut provenance,
        move |_, uri| {
            let restaged_cb = std::sync::Arc::clone(&restaged_cb);
            async move {
                restaged_cb.store(true, std::sync::atomic::Ordering::SeqCst);
                assert_eq!(uri.as_deref(), Some(uri_a));
                Ok(RestoredSnapshotProvenance {
                    preparation: None,
                    storage_uri: Some(uri_a.to_string()),
                    local_artifact_id: Some(artifact_a.to_string()),
                })
            }
        },
    )
    .await
    .expect("superseded pin should restage expected artifact A");

    assert!(restaged.load(std::sync::atomic::Ordering::SeqCst));
    assert_eq!(
        provenance.local_artifact_id.as_deref(),
        Some(artifact_a.to_string().as_str())
    );
}

#[tokio::test]
async fn unpinned_encrypted_disk_restore_is_refused_before_mutating_retained_encrypted_backing() {
    let cache_dir = tempfile::tempdir().unwrap();
    let sandbox_id = SandboxId::new().to_string();
    let service = SandboxManagerService::new_with_options(
        crate::db::test_conn(),
        crate::service::SandboxManagerServiceOptions::for_test_in(cache_dir.path()),
    );
    let sandbox_dir = service.cache_root().join(&sandbox_id);
    let snapshot_dir = sandbox_dir.join(LOCAL_SNAPSHOT_DIR);
    let instance_dir = sandbox_dir.join(LOCAL_INSTANCE_DIR);
    std::fs::create_dir_all(&snapshot_dir).unwrap();
    std::fs::create_dir_all(&instance_dir).unwrap();
    // Retained encrypted backing from checkpoint A in instance/.
    std::fs::write(instance_dir.join("snapshot.luks"), b"luks-A").unwrap();
    std::fs::write(instance_dir.join("cow.luks"), b"cow-A").unwrap();

    let mut disk_meta: crate::snapshot_upload::SnapshotMeta =
        serde_json::from_value(serde_json::json!({
            "version": 1,
            "sandbox_id": sandbox_id,
            "size_bytes": 0,
            "created_at": "2026-01-01T00:00:00Z",
            "encrypted": true,
            "artifact_kind": "disk",
            "local_artifact_id": LocalArtifactId::new().to_string(),
            "source": {
                "runtime": "fc",
                "template_id": "base"
            }
        }))
        .unwrap();
    disk_meta.encrypted = true;
    disk_meta.artifact_kind = Some(pplx_space_snapshot_model::ArtifactKind::Disk);

    let mut provenance = RestoredSnapshotProvenance::default();
    let err = stage_remote_suspend_restore_if_needed(
        &sandbox_id,
        &service,
        SuspendRestorePlacement::RemoteOnly,
        Some("s3://bucket/prefix/disk-b"),
        None,
        None,
        &mut provenance,
        move |_, _| {
            let disk_meta = disk_meta.clone();
            async move {
                crate::snapshot_restore::validate_in_place_suspended_restore_metadata(
                    &disk_meta, None,
                )?;
                unreachable!("disk-only metadata must be rejected before staging")
            }
        },
    )
    .await
    .expect_err("unpinned encrypted disk restore must be refused before mutating checkpoint");

    assert_eq!(err.code(), tonic::Code::FailedPrecondition);
    assert_eq!(
        std::fs::read(instance_dir.join("snapshot.luks")).unwrap(),
        b"luks-A"
    );
}

mod encrypted_cold_start;

/// A guest gets the smallest of its request, `sandbox.toml`'s maximum and the
/// node's guest maximum, and the clamp names which limit cut it, so a drift
/// between the API's ceiling and the node is attributed to the right one.
#[tokio::test]
async fn memory_policy_clamps_to_the_smallest_limit_and_names_it() {
    use crate::metrics::sandbox::memory_clamp::MemoryClampCap;

    let node = NodeSandboxMemoryPolicy {
        cgroup_memory_mib: 16_512,
        guest_memory_max_mib: 16_384,
        headroom_mib: 128,
        headroom_guest_mib_per_mib: None,
    };
    let service = |max_memory_mib| {
        SandboxManagerService::new_with_config(
            crate::db::test_conn(),
            crate::service::SandboxManagerServiceOptions::for_test(),
            crate::config::SandboxConfig {
                max_memory_mib,
                ..Default::default()
            },
        )
    };
    let unconfigured = service(None);
    let configured_below_node = service(Some(8_192));
    for (service, requested, effective, cgroup, clamped_by) in [
        (&unconfigured, 16_384, 16_384, 16_512, None),
        (
            &unconfigured,
            26_624,
            16_384,
            16_512,
            Some(MemoryClampCap::Node),
        ),
        (&configured_below_node, 8_192, 8_192, 8_320, None),
        (
            &configured_below_node,
            12_288,
            8_192,
            8_320,
            Some(MemoryClampCap::SandboxConfig),
        ),
        (
            &configured_below_node,
            26_624,
            8_192,
            8_320,
            Some(MemoryClampCap::SandboxConfig),
        ),
    ] {
        let resolved = service.resolve_sandbox_memory_policy(requested, node);
        assert_eq!(resolved.requested_memory_mib, requested);
        assert_eq!(resolved.effective_memory_mib, effective, "{requested} MiB");
        assert_eq!(resolved.cgroup_memory_mib, cgroup, "{requested} MiB");
        assert_eq!(resolved.clamped_by(), clamped_by, "{requested} MiB");
    }
    // Both limits at the same size: the node's is named.
    let resolved = service(Some(16_384)).resolve_sandbox_memory_policy(32_768, node);
    assert_eq!(resolved.clamped_by(), Some(MemoryClampCap::Node));
}
