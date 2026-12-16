use super::*;
use crate::node_manager_transport::fake::FakeNodeManager;
use crate::service::SandboxOwner;
use pplx_space_cpu_arch::Arch;
use pplx_space_execution_catalog::catalog::CompiledEnvironment;
use pplx_space_execution_spec::{
    ArtifactComponentKind, ArtifactComponentMetadata, ArtifactVersion, ExecutionMetadata,
    RuntimeKind,
};
use pplx_space_node_mgr_client::proto::{
    CreateBtrfsSnapshotRequest, CreateBtrfsSnapshotResponse, DeleteBtrfsSnapshotRequest,
    DeleteBtrfsSnapshotResponse,
};
use pplx_space_sandbox_model::{SandboxId, SandboxRuntimeLabel};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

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
fn classify_cold_boot_rollback_requires_consistent_identity_and_preserves_ambiguity() {
    let first = LocalArtifactId::new();
    let second = LocalArtifactId::new();
    let armed = ArmedColdBootRollback {
        attempt_id: None,
        execution_generation: None,
        target_environment: None,
        checkpoint_local_artifact_id: Some(first),
        checkpoint_storage_uri: Some("s3://bucket/snap-1".to_string()),
        snapshot_dir_identity: None,
        snapshot_vmstate_sha256: None,
        metadata_existed: None,
        instance_existed: None,
        committed: false,
        previous_execution: None,
    };
    assert_eq!(
        classify_cold_boot_rollback(Some(&armed), Some(first), None, None, None),
        ColdBootRollbackDecision::Rollback
    );
    assert_eq!(
        classify_cold_boot_rollback(Some(&armed), Some(second), None, None, None),
        ColdBootRollbackDecision::DiscardStale
    );
    // Missing local pin is ambiguous even when a storage URI is present: keep armed.
    assert_eq!(
        classify_cold_boot_rollback(Some(&armed), None, None, None, None),
        ColdBootRollbackDecision::KeepArmed
    );
    assert_eq!(
        classify_cold_boot_rollback(
            Some(&armed),
            None,
            Some(RollbackStorageUri::Staged("s3://bucket/snap-1")),
            None,
            None,
        ),
        ColdBootRollbackDecision::KeepArmed
    );
    assert_eq!(
        classify_cold_boot_rollback(None, Some(first), None, None, None),
        ColdBootRollbackDecision::DiscardStale
    );

    // Remote-only checkpoint identity matches by storage_uri when local artifact ID is absent.
    let dir_id = SnapshotDirIdentity { dev: 7, ino: 256 };
    let remote = ArmedColdBootRollback {
        attempt_id: None,
        execution_generation: None,
        target_environment: None,
        checkpoint_local_artifact_id: None,
        checkpoint_storage_uri: Some("s3://bucket/snap-1".to_string()),
        snapshot_dir_identity: Some(dir_id),
        snapshot_vmstate_sha256: Some("abc123".to_string()),
        metadata_existed: Some(false),
        instance_existed: Some(false),
        committed: false,
        previous_execution: None,
    };
    assert_eq!(
        classify_cold_boot_rollback(
            Some(&remote),
            None,
            Some(RollbackStorageUri::Staged("s3://bucket/snap-1")),
            None,
            None,
        ),
        ColdBootRollbackDecision::Rollback
    );
    assert_eq!(
        classify_cold_boot_rollback(
            Some(&remote),
            None,
            Some(RollbackStorageUri::UnstagedRequest("s3://bucket/snap-1")),
            None,
            None,
        ),
        ColdBootRollbackDecision::Rollback
    );
    // Unstaged request URI mismatch must keep backup A armed until B is verified/staged.
    assert_eq!(
        classify_cold_boot_rollback(
            Some(&remote),
            None,
            Some(RollbackStorageUri::UnstagedRequest("s3://bucket/snap-2")),
            None,
            None,
        ),
        ColdBootRollbackDecision::KeepArmed
    );
    // Verified staged URI mismatch settles A's backup.
    assert_eq!(
        classify_cold_boot_rollback(
            Some(&remote),
            None,
            Some(RollbackStorageUri::Staged("s3://bucket/snap-2")),
            None,
            None,
        ),
        ColdBootRollbackDecision::DiscardStale
    );
    // URI-only retry without a request URI: rolls back ONLY when both directory
    // identity AND vmstate SHA-256 match (reused Btrfs subvolume root inode with
    // different vmstate stays KeepArmed).
    assert_eq!(
        classify_cold_boot_rollback(Some(&remote), None, None, None, None),
        ColdBootRollbackDecision::KeepArmed
    );
    assert_eq!(
        classify_cold_boot_rollback(Some(&remote), None, None, Some(dir_id), Some("different")),
        ColdBootRollbackDecision::KeepArmed
    );
    assert_eq!(
        classify_cold_boot_rollback(Some(&remote), None, None, Some(dir_id), Some("abc123")),
        ColdBootRollbackDecision::Rollback
    );
    // A local pin alone does not prove a newer checkpoint (adoption assigns a
    // fresh ID to pre-existing vmstate): fail closed unless a staged URI
    // mismatch proves a different checkpoint.
    assert_eq!(
        classify_cold_boot_rollback(
            Some(&remote),
            Some(first),
            Some(RollbackStorageUri::Staged("s3://bucket/snap-1")),
            None,
            None,
        ),
        ColdBootRollbackDecision::KeepArmed
    );
    assert_eq!(
        classify_cold_boot_rollback(
            Some(&remote),
            Some(first),
            None,
            Some(dir_id),
            Some("abc123")
        ),
        ColdBootRollbackDecision::KeepArmed
    );
    assert_eq!(
        classify_cold_boot_rollback(
            Some(&remote),
            Some(first),
            Some(RollbackStorageUri::Staged("s3://bucket/snap-2")),
            None,
            None,
        ),
        ColdBootRollbackDecision::DiscardStale
    );

    let empty = ArmedColdBootRollback {
        attempt_id: None,
        execution_generation: None,
        target_environment: None,
        checkpoint_local_artifact_id: None,
        checkpoint_storage_uri: None,
        snapshot_dir_identity: None,
        snapshot_vmstate_sha256: None,
        metadata_existed: None,
        instance_existed: None,
        committed: false,
        previous_execution: None,
    };
    assert_eq!(
        classify_cold_boot_rollback(Some(&empty), None, None, None, None),
        ColdBootRollbackDecision::DiscardStale
    );
}

#[test]
fn select_cold_boot_component_handles_stock_and_custom_kernels() {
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
    let custom_digest = "sha256:2222222222222222222222222222222222222222222222222222222222222222"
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

#[tokio::test]
async fn resolve_cold_boot_target_rejects_uncertified_edges_before_node_lookup() {
    use pplx_space_node_mgr_client::proto::{
        ResolveExecutionEnvironmentRequest, ResolveExecutionEnvironmentResponse,
    };

    let envs = CompiledEnvironment::for_architecture(Arch::X86_64).expect("compiled envs");
    let source_env = envs
        .iter()
        .find(|e| !e.upgrade_targets().is_empty())
        .expect("compiled env with certified upgrade edge");
    let source_exec = source_env
        .definition()
        .execution_requirements()
        .expect("source execution");
    let certified_target = source_env.upgrade_targets()[0];
    super::super::runtime_upgrade::check_certified_upgrade_edge(&source_exec, certified_target)
        .expect("certified edge passes");

    let lookups = Arc::new(AtomicUsize::new(0));
    let lookups_seen = lookups.clone();
    let node = FakeNodeManager::default()
        .unary(
            "ResolveExecutionEnvironment",
            move |_: ResolveExecutionEnvironmentRequest| -> Result<ResolveExecutionEnvironmentResponse, Status> {
                lookups_seen.fetch_add(1, Ordering::SeqCst);
                Err(Status::internal("should not reach node-manager for uncertified edge"))
            },
        )
        .serve();
    let mut client = connect_node(&node.connector()).await.unwrap();

    // Same-environment move is rejected before node-manager lookup.
    assert_eq!(
        resolve_cold_boot_target(
            &mut client,
            source_env.definition().reference(),
            &source_exec,
        )
        .await
        .unwrap_err()
        .code(),
        tonic::Code::FailedPrecondition
    );

    // Arbitrary uncertified target reference is rejected before node-manager lookup.
    assert_eq!(
        resolve_cold_boot_target(&mut client, TARGET.parse().unwrap(), &source_exec)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    assert_eq!(
        lookups.load(Ordering::SeqCst),
        0,
        "uncertified targets must fail before querying node-manager"
    );
}

fn insert_suspended_test_sandbox(
    conn: &crate::db::Connection,
    id: SandboxId,
    execution: Option<&ExecutionMetadata>,
) {
    crate::db::insert_sandbox(
        conn,
        crate::db::InsertSandboxParams {
            guest_image: Default::default(),
            id: &id.to_string(),
            uuid8: &SandboxRuntimeLabel::from_sandbox_id(id),
            state: SandboxState::Suspended.into(),
            template: "cold-boot-test",
            template_hash: None,
            user: &SandboxOwner::parse("user").unwrap(),
            runtime: RuntimeKind::Firecracker.alias(),
            snapshots_enabled: false,
            rootfs_size_mb: Some(2048),
            disk_io_limits: Default::default(),
            pool_template: None,
            volume_encryption: false,
            process_env: &Default::default(),
            auto_lifecycle: &pplx_space_auto_lifecycle::AutoLifecyclePolicy::disabled(),
            network_policy_override: None,
            network_policy_generation: 0,
            network_policy_authority: crate::db::PolicyAuthority::Cluster,
            auto_lifecycle_authority: crate::db::PolicyAuthority::Cluster,
        },
    )
    .unwrap();
    if let Some(exec) = execution {
        crate::db::upsert_sandbox_execution_metadata(conn, &id.to_string(), exec).unwrap();
    }
}

#[tokio::test]
async fn preserve_publishes_armed_marker_only_after_snapshot_and_clears_stale_without_instance() {
    let dir = tempfile::tempdir().unwrap();
    let cache = dir.path().join("cache");
    let db_path = dir.path().join("sandbox.sqlite");
    crate::db::create_test_schema_on_disk(&db_path);
    let conn = crate::db::Connection::open_at(&db_path).unwrap();
    let id = SandboxId::new();
    let artifact_id = LocalArtifactId::new();
    insert_suspended_test_sandbox(&conn, id, None);

    // 1) When instance/ exists and CreateBtrfsSnapshot fails, armed marker must NOT exist.
    std::fs::create_dir_all(cache.join(id.to_string()).join("instance")).unwrap();
    let deletes = Arc::new(AtomicUsize::new(0));
    let deletes_seen = deletes.clone();
    let node_fail = FakeNodeManager::default()
        .unary(
            "DeleteBtrfsSnapshot",
            move |_: DeleteBtrfsSnapshotRequest| {
                deletes_seen.fetch_add(1, Ordering::SeqCst);
                Ok(DeleteBtrfsSnapshotResponse::default())
            },
        )
        .unary(
            "CreateBtrfsSnapshot",
            |_: CreateBtrfsSnapshotRequest| -> Result<CreateBtrfsSnapshotResponse, Status> {
                Err(Status::internal("snapshot failed"))
            },
        )
        .serve();
    let service = SandboxManagerService::new_with_options(
        conn,
        crate::service::SandboxManagerServiceOptions {
            node_manager: node_fail.connector(),
            create_cache_dir: Some(cache.clone()),
            ..crate::service::SandboxManagerServiceOptions::for_test()
        },
    );
    service
        .local_artifacts
        .adopt_suspended(&id.to_string(), artifact_id, "/tmp/snapshot")
        .unwrap();
    let row = service.lookup_sandbox(&id.to_string()).unwrap();
    let mut client = connect_node(&service.node_manager).await.unwrap();
    let err = preserve_before_cold_boot(&service, &mut client, &row, None, None, None)
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::Internal);
    assert_eq!(deletes.load(Ordering::SeqCst), 1);
    assert!(
        !preserved_armed_path(&cache, &id.to_string()).exists(),
        "failed snapshot must not publish armed rollback sidecar"
    );

    // 2) When instance/ is absent, stale snapshot is STILL deleted before arming.
    std::fs::remove_dir_all(cache.join(id.to_string()).join("instance")).unwrap();
    preserve_before_cold_boot(&service, &mut client, &row, None, None, None)
        .await
        .expect("preserve succeeds without instance/");
    assert_eq!(deletes.load(Ordering::SeqCst), 2);
    assert!(preserved_armed_path(&cache, &id.to_string()).exists());

    // 3) When DeleteBtrfsSnapshot fails without instance/, preserve fails and
    // does NOT publish the armed rollback marker.
    std::fs::remove_file(preserved_armed_path(&cache, &id.to_string())).unwrap();
    let node_del_fail = FakeNodeManager::default()
        .unary(
            "DeleteBtrfsSnapshot",
            |_: DeleteBtrfsSnapshotRequest| -> Result<DeleteBtrfsSnapshotResponse, Status> {
                Err(Status::internal("stale delete failed"))
            },
        )
        .serve();
    let mut fail_client = connect_node(&node_del_fail.connector()).await.unwrap();
    let err = preserve_before_cold_boot(&service, &mut fail_client, &row, None, None, None)
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::Internal);
    assert!(
        !preserved_armed_path(&cache, &id.to_string()).exists(),
        "failed stale-snapshot delete must not publish armed rollback sidecar"
    );

    // 4) Refuses to arm when neither local artifact ID nor storage URI is available.
    let mut unpinned_row = row.clone();
    unpinned_row.current_local_artifact_id = None;
    let err = preserve_before_cold_boot(&service, &mut client, &unpinned_row, None, None, None)
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::FailedPrecondition);

    service.shutdown_token.cancel();
    service.task_tracker.close();
    service.task_tracker.wait().await;
}

#[tokio::test]
async fn rollback_clears_execution_metadata_when_previous_binding_was_none() {
    let dir = tempfile::tempdir().unwrap();
    let cache = dir.path().join("cache");
    let db_path = dir.path().join("sandbox.sqlite");
    crate::db::create_test_schema_on_disk(&db_path);
    let conn = crate::db::Connection::open_at(&db_path).unwrap();
    let id = SandboxId::new();
    let artifact_id = LocalArtifactId::new();
    let envs = CompiledEnvironment::for_architecture(Arch::X86_64).expect("compiled envs");
    let target_exec = envs[1].definition().execution_requirements().unwrap();

    // Start with a sandbox whose SQLite execution_metadata was written to E1
    // during an aborted ColdBootRestore, while the armed record recorded None.
    insert_suspended_test_sandbox(&conn, id, Some(&target_exec));
    let sandbox_dir = cache.join(id.to_string());
    std::fs::create_dir_all(&sandbox_dir).unwrap();
    let armed = ArmedColdBootRollback {
        attempt_id: None,
        execution_generation: None,
        target_environment: None,
        checkpoint_local_artifact_id: Some(artifact_id),
        checkpoint_storage_uri: None,
        snapshot_dir_identity: None,
        snapshot_vmstate_sha256: None,
        metadata_existed: Some(false),
        instance_existed: Some(false),
        committed: false,
        previous_execution: None,
    };
    // Simulate a partial E1 metadata.json, a stale leftover metadata backup from
    // an earlier failed arm, and a partial instance/ written before the cold
    // boot failed: rollback must honor metadata_existed=false (removing live
    // metadata.json instead of restoring the stale backup) and retire instance/.
    std::fs::write(sandbox_dir.join("metadata.json"), br#"{"partial":true}"#).unwrap();
    std::fs::write(
        preserved_metadata_path(&cache, &id.to_string()),
        br#"{"stale":true}"#,
    )
    .unwrap();
    std::fs::create_dir_all(sandbox_dir.join("instance")).unwrap();
    std::fs::write(sandbox_dir.join("instance/rootfs.ext4"), b"e1-writes").unwrap();
    std::fs::write(
        preserved_armed_path(&cache, &id.to_string()),
        serde_json::to_vec(&armed).unwrap(),
    )
    .unwrap();

    let service = SandboxManagerService::new_with_options(
        conn,
        crate::service::SandboxManagerServiceOptions {
            create_cache_dir: Some(cache.clone()),
            ..crate::service::SandboxManagerServiceOptions::for_test()
        },
    );
    service
        .local_artifacts
        .adopt_suspended(&id.to_string(), artifact_id, "/tmp/snapshot")
        .unwrap();
    let row = service.lookup_sandbox(&id.to_string()).unwrap();
    assert_eq!(row.execution_metadata, Some(target_exec.clone()));

    rollback_interrupted_cold_boot_restore(&service, &row, None)
        .await
        .expect("rollback clears aborted execution binding");

    let after = service.lookup_sandbox(&id.to_string()).unwrap();
    assert_eq!(
        after.execution_metadata, None,
        "rollback must clear execution_metadata when previous_execution was None"
    );
    assert!(!preserved_armed_path(&cache, &id.to_string()).exists());
    assert!(
        !sandbox_dir.join("metadata.json").exists(),
        "rollback must remove partial metadata.json when metadata_existed was false"
    );
    assert!(
        !sandbox_dir.join("instance").exists(),
        "rollback must retire partial instance/ when instance_existed was false"
    );

    // URI-only retry: calling rollback without any identity yet leaves the
    // armed sidecar intact; retrying with the matching pre-stage URI rolls back
    // the aborted execution metadata and removes the armed marker.
    let id_uri = SandboxId::new();
    let db = service.db_conn().unwrap();
    insert_suspended_test_sandbox(&db, id_uri, Some(&target_exec));
    drop(db);
    let uri_dir = cache.join(id_uri.to_string());
    std::fs::create_dir_all(&uri_dir).unwrap();
    let uri_armed = ArmedColdBootRollback {
        attempt_id: None,
        execution_generation: None,
        target_environment: None,
        checkpoint_local_artifact_id: None,
        checkpoint_storage_uri: Some("s3://bucket/snap-uri".to_string()),
        snapshot_dir_identity: None,
        snapshot_vmstate_sha256: None,
        metadata_existed: None,
        instance_existed: None,
        committed: false,
        previous_execution: None,
    };
    std::fs::write(
        preserved_armed_path(&cache, &id_uri.to_string()),
        serde_json::to_vec(&uri_armed).unwrap(),
    )
    .unwrap();
    let uri_row = service.lookup_sandbox(&id_uri.to_string()).unwrap();

    // Without any identity, rollback does not discard the armed marker.
    assert_eq!(
        rollback_interrupted_cold_boot_restore(&service, &uri_row, None)
            .await
            .expect("unknown identity preserves armed marker"),
        ColdBootRollbackOutcome::KeptArmed
    );
    assert!(preserved_armed_path(&cache, &id_uri.to_string()).exists());

    // With the matching pre-stage URI, rollback clears aborted execution and disarms.
    assert_eq!(
        rollback_interrupted_cold_boot_restore(
            &service,
            &uri_row,
            Some(RollbackStorageUri::UnstagedRequest("s3://bucket/snap-uri")),
        )
        .await
        .expect("matching pre-stage URI rolls back"),
        ColdBootRollbackOutcome::Settled
    );
    assert_eq!(
        service
            .lookup_sandbox(&id_uri.to_string())
            .unwrap()
            .execution_metadata,
        None
    );
    assert!(!preserved_armed_path(&cache, &id_uri.to_string()).exists());

    service.shutdown_token.cancel();
    service.task_tracker.close();
    service.task_tracker.wait().await;
}

#[tokio::test]
async fn cold_boot_start_rejects_unauthorized_peer_principal() {
    use crate::proto::sandbox_manager_server::SandboxManager;
    use pplx_space_host_layout::identities::users;
    use pplx_space_uds_peer_auth::PeerIdentity;

    let conn = crate::db::test_conn();
    let service = SandboxManagerService::new_with_options(
        conn,
        crate::service::SandboxManagerServiceOptions::for_test(),
    );
    let mut request = tonic::Request::new(crate::proto::StartRequest {
        sandbox_id: SandboxId::new().to_string(),
        checkpoint: Some(SUSPEND_COLD_BOOT_CHECKPOINT.to_string()),
        cold_boot_target_environment: Some(TARGET.to_string()),
        ..Default::default()
    });
    request.extensions_mut().insert(PeerIdentity::new(
        users::SPACE_TMPLMGR.uid,
        users::SPACE_TMPLMGR.primary_group.gid,
        None,
    ));

    let err = SandboxManager::start(&service, request)
        .await
        .expect_err("space-tmplmgr must not trigger ColdBootRestore via Start");
    assert_eq!(err.code(), tonic::Code::PermissionDenied);

    service.shutdown_token.cancel();
    service.task_tracker.close();
    service.task_tracker.wait().await;
}

#[tokio::test]
async fn cold_boot_reattach_rejects_mismatched_live_environment() {
    let conn = crate::db::test_conn();
    let id = SandboxId::new();
    let envs = CompiledEnvironment::for_architecture(Arch::X86_64).expect("compiled envs");
    let e0_exec = envs[0].definition().execution_requirements().unwrap();
    let e0_ref = envs[0].definition().reference();
    let e1_ref = envs[1].definition().reference();

    crate::service::tests::service_tests::insert_test_sandbox_with_runtime(
        &conn,
        &id.to_string(),
        SandboxState::Started,
    );
    crate::db::upsert_sandbox_execution_metadata(&conn, &id.to_string(), &e0_exec).unwrap();

    let service = crate::service::tests::service_tests::service_with_runtime_probe(conn, true);

    // Mismatched target (live E0 vs requested E1) must fail closed.
    let err = service
        .start_sandbox(
            crate::proto::StartRequest {
                sandbox_id: id.to_string(),
                checkpoint: Some(SUSPEND_COLD_BOOT_CHECKPOINT.to_string()),
                cold_boot_target_environment: Some(e1_ref.to_string()),
                ..Default::default()
            },
            false,
        )
        .await
        .expect_err("reattach must fail when live environment != cold_boot_target_environment");
    assert_eq!(err.code(), tonic::Code::FailedPrecondition);

    // Matching target (live E0 == requested E0) reattaches cleanly.
    let resp = service
        .start_sandbox(
            crate::proto::StartRequest {
                sandbox_id: id.to_string(),
                checkpoint: Some(SUSPEND_COLD_BOOT_CHECKPOINT.to_string()),
                cold_boot_target_environment: Some(e0_ref.to_string()),
                ..Default::default()
            },
            false,
        )
        .await
        .expect("reattach succeeds when live environment matches target")
        .into_inner();
    assert_eq!(resp.sandbox_id, id.to_string());

    service.shutdown_token.cancel();
    service.task_tracker.close();
    service.task_tracker.wait().await;
}

#[tokio::test]
async fn late_discard_does_not_delete_newer_attempts_backup() {
    let dir = tempfile::tempdir().unwrap();
    let cache = dir.path().join("cache");
    let db_path = dir.path().join("sandbox.sqlite");
    crate::db::create_test_schema_on_disk(&db_path);
    let conn = crate::db::Connection::open_at(&db_path).unwrap();
    let id = SandboxId::new();
    let artifact_id = LocalArtifactId::new();
    insert_suspended_test_sandbox(&conn, id, None);

    let sandbox_dir = cache.join(id.to_string());
    let snap_path = preserved_snapshot_path(&cache, &id.to_string());
    std::fs::create_dir_all(&snap_path).unwrap();
    std::fs::write(sandbox_dir.join("metadata.json"), b"{}").unwrap();

    let deletes = Arc::new(AtomicUsize::new(0));
    let deletes_seen = deletes.clone();
    let node = FakeNodeManager::default()
        .unary(
            "DeleteBtrfsSnapshot",
            move |_: DeleteBtrfsSnapshotRequest| {
                deletes_seen.fetch_add(1, Ordering::SeqCst);
                Ok(DeleteBtrfsSnapshotResponse::default())
            },
        )
        .serve();
    let service = SandboxManagerService::new_with_options(
        conn,
        crate::service::SandboxManagerServiceOptions {
            node_manager: node.connector(),
            create_cache_dir: Some(cache.clone()),
            ..crate::service::SandboxManagerServiceOptions::for_test()
        },
    );
    service
        .local_artifacts
        .adopt_suspended(&id.to_string(), artifact_id, "/tmp/snapshot")
        .unwrap();
    let row = service.lookup_sandbox(&id.to_string()).unwrap();
    let mut client = connect_node(&service.node_manager).await.unwrap();

    // Create the local pre-boot snapshot/vmstate dir BEFORE arming so both
    // attempts capture its directory identity.
    let snap_dir = super::super::suspend_snapshot_publication::canonical_suspend_snapshot_dir(
        &cache.join(id.to_string()),
    );
    std::fs::create_dir_all(&snap_dir).unwrap();
    std::fs::write(snap_dir.join("vmstate"), b"e0-vmstate").unwrap();

    // Arm attempt 1, then a later attempt 2 overwrites the backup.
    let attempt_1 = preserve_before_cold_boot(&service, &mut client, &row, None, None, None)
        .await
        .expect("arm attempt 1");
    let attempt_2 = preserve_before_cold_boot(&service, &mut client, &row, None, None, None)
        .await
        .expect("arm attempt 2");
    assert_ne!(attempt_1, attempt_2);
    let deletes_before_late_discard = deletes.load(Ordering::SeqCst);

    // A delayed finalizer for attempt 1 must leave attempt 2's backup and snapshot untouched.
    discard_preserved_cold_boot(&service, &id.to_string(), attempt_1, true).await;
    assert_eq!(
        deletes.load(Ordering::SeqCst),
        deletes_before_late_discard,
        "late discard must not delete newer attempt's snapshot"
    );
    assert!(preserved_armed_path(&cache, &id.to_string()).exists());
    assert!(preserved_metadata_path(&cache, &id.to_string()).exists());
    assert!(snap_dir.join("vmstate").exists());

    // When the cleanup fence is held (e.g. concurrent suspend publication),
    // discard defers without retiring snapshot/ or clearing the armed marker.
    {
        let super::super::cleanup_support::CleanupLockTryResult::Acquired(_fence) =
            service.try_cleanup_fence(&id.to_string())
        else {
            panic!("expected cleanup fence to be available");
        };
        discard_preserved_cold_boot(&service, &id.to_string(), attempt_2, true).await;
        assert!(preserved_armed_path(&cache, &id.to_string()).exists());
        assert!(snap_dir.join("vmstate").exists());
    }

    // If snapshot retirement fails (lane blocked by a file), armed marker stays intact for retry.
    let lane = super::super::suspend_snapshot_publication::suspend_snapshot_staging_parent_dir(
        &cache.join(id.to_string()),
    );
    let _ = std::fs::remove_dir_all(&lane);
    std::fs::write(&lane, b"block-lane").unwrap();
    discard_preserved_cold_boot(&service, &id.to_string(), attempt_2, true).await;
    assert!(
        preserved_armed_path(&cache, &id.to_string()).exists(),
        "armed marker must stay intact when snapshot retirement fails"
    );
    assert!(snap_dir.join("vmstate").exists());
    std::fs::remove_file(&lane).unwrap();
    std::fs::create_dir_all(preserved_snapshot_path(&cache, &id.to_string())).unwrap();

    // Discarding attempt 2 once unblocked retires the matching snapshot/ and removes both sidecars.
    discard_preserved_cold_boot(&service, &id.to_string(), attempt_2, true).await;
    assert_eq!(
        deletes.load(Ordering::SeqCst),
        deletes_before_late_discard + 1
    );
    assert!(!snap_dir.exists());
    assert!(!preserved_armed_path(&cache, &id.to_string()).exists());
    assert!(!preserved_metadata_path(&cache, &id.to_string()).exists());

    // If a concurrent suspend replaced snapshot/ with a brand-new checkpoint
    // directory (new inode) before a delayed finalizer runs, settlement leaves
    // the newer snapshot/ untouched while disarming the obsolete backup.
    std::fs::create_dir_all(&snap_dir).unwrap();
    std::fs::write(snap_dir.join("vmstate"), b"e0-vmstate-old").unwrap();
    let attempt_3 = preserve_before_cold_boot(&service, &mut client, &row, None, None, None)
        .await
        .expect("arm attempt 3");
    let replaced_staging = cache.join(id.to_string()).join("new-suspend-staging");
    std::fs::create_dir_all(&replaced_staging).unwrap();
    std::fs::write(replaced_staging.join("vmstate"), b"e1-vmstate-new").unwrap();
    std::fs::remove_dir_all(&snap_dir).unwrap();
    std::fs::rename(&replaced_staging, &snap_dir).unwrap();
    discard_preserved_cold_boot(&service, &id.to_string(), attempt_3, true).await;
    assert_eq!(
        std::fs::read(snap_dir.join("vmstate")).unwrap(),
        b"e1-vmstate-new",
        "settlement must never retire a newer suspend checkpoint at snapshot/"
    );
    assert!(!preserved_armed_path(&cache, &id.to_string()).exists());

    service.shutdown_token.cancel();
    service.task_tracker.close();
    service.task_tracker.wait().await;
}

#[tokio::test]
async fn reattach_cleanup_only_discards_matching_committed_generation_and_preserves_newer_backup() {
    let dir = tempfile::tempdir().unwrap();
    let cache = dir.path().join("cache");
    let db_path = dir.path().join("sandbox.sqlite");
    crate::db::create_test_schema_on_disk(&db_path);
    let conn = crate::db::Connection::open_at(&db_path).unwrap();
    let id = SandboxId::new();
    let envs = CompiledEnvironment::for_architecture(Arch::X86_64).expect("compiled envs");
    let target_exec = envs[1].definition().execution_requirements().unwrap();
    let target_env = target_exec.environment().unwrap();
    let gen1 = pplx_space_sandbox_model::ExecutionGeneration::new(1).unwrap();
    let gen2 = pplx_space_sandbox_model::ExecutionGeneration::new(2).unwrap();

    insert_suspended_test_sandbox(&conn, id, Some(&target_exec));
    conn.execute(
        "UPDATE sandboxes SET state = 'started', space_api_route_execution_generation = 1 WHERE id = ?1",
        [&id.to_string()],
    )
    .unwrap();

    let sandbox_dir = cache.join(id.to_string());
    std::fs::create_dir_all(&sandbox_dir).unwrap();
    let write_armed = |gen_opt, target_opt| {
        let armed = ArmedColdBootRollback {
            attempt_id: Some(Uuid::now_v7()),
            execution_generation: gen_opt,
            target_environment: target_opt,
            checkpoint_local_artifact_id: Some(LocalArtifactId::new()),
            checkpoint_storage_uri: None,
            snapshot_dir_identity: None,
            snapshot_vmstate_sha256: None,
            metadata_existed: None,
            instance_existed: None,
            committed: false,
            previous_execution: None,
        };
        std::fs::write(
            preserved_armed_path(&cache, &id.to_string()),
            serde_json::to_vec(&armed).unwrap(),
        )
        .unwrap();
    };

    let service = SandboxManagerService::new_with_options(
        conn,
        crate::service::SandboxManagerServiceOptions {
            create_cache_dir: Some(cache.clone()),
            ..crate::service::SandboxManagerServiceOptions::for_test()
        },
    );

    // 1) A newer attempt's backup (gen2) must not be deleted by a gen1 reattach.
    write_armed(Some(gen2), Some(target_env));
    discard_committed_cold_boot_on_reattach(&service, &id.to_string(), Some(gen1), target_env)
        .await;
    assert!(
        preserved_armed_path(&cache, &id.to_string()).exists(),
        "reattach for gen1 must not delete gen2's armed backup"
    );

    // 2) Unfenced reattach (None) must not delete any armed backup.
    write_armed(Some(gen1), Some(target_env));
    discard_committed_cold_boot_on_reattach(&service, &id.to_string(), None, target_env).await;
    assert!(preserved_armed_path(&cache, &id.to_string()).exists());

    // 3) Matching committed Started row (gen1) and armed sidecar (gen1) is discarded.
    discard_committed_cold_boot_on_reattach(&service, &id.to_string(), Some(gen1), target_env)
        .await;
    assert!(!preserved_armed_path(&cache, &id.to_string()).exists());

    // 4) Startup/exit recovery settles a committed Started row's matching backup
    //    even with a dead runtime, while leaving mismatched generation or target alone.
    let other_env = envs[0]
        .definition()
        .execution_requirements()
        .unwrap()
        .environment()
        .unwrap();
    write_armed(Some(gen2), Some(target_env));
    settle_committed_cold_boot_on_startup(&service, &id.to_string()).await;
    assert!(preserved_armed_path(&cache, &id.to_string()).exists());

    write_armed(Some(gen1), Some(other_env));
    settle_committed_cold_boot_on_startup(&service, &id.to_string()).await;
    assert!(preserved_armed_path(&cache, &id.to_string()).exists());

    // Retry after snapshot/ was already retired: the directory is absent.
    write_armed(Some(gen1), Some(target_env));
    settle_committed_cold_boot_on_startup(&service, &id.to_string()).await;
    assert!(!preserved_armed_path(&cache, &id.to_string()).exists());

    write_armed(Some(gen1), Some(target_env));
    // 5) When the cleanup fence is held (concurrent suspend publication), both
    //    reattach and startup/periodic settlement defer and keep armed evidence
    //    plus snapshot/ intact; once released, retry settles cleanly.
    let snap_dir = super::super::suspend_snapshot_publication::canonical_suspend_snapshot_dir(
        &cache.join(id.to_string()),
    );
    std::fs::create_dir_all(&snap_dir).unwrap();
    std::fs::write(snap_dir.join("vmstate"), b"e1-new-checkpoint").unwrap();
    {
        let super::super::cleanup_support::CleanupLockTryResult::Acquired(_fence) =
            service.try_cleanup_fence(&id.to_string())
        else {
            panic!("expected cleanup fence to be available");
        };
        discard_committed_cold_boot_on_reattach(&service, &id.to_string(), Some(gen1), target_env)
            .await;
        settle_committed_cold_boot_on_startup(&service, &id.to_string()).await;
        assert!(preserved_armed_path(&cache, &id.to_string()).exists());
        assert!(snap_dir.join("vmstate").exists());
    }
    // Retry after fence release disarms the obsolete backup while leaving the
    // newer snapshot/ (whose inode does not match armed snapshot_dir_identity)
    // completely untouched.
    settle_committed_cold_boot_on_startup(&service, &id.to_string()).await;
    assert!(!preserved_armed_path(&cache, &id.to_string()).exists());
    assert_eq!(
        std::fs::read(snap_dir.join("vmstate")).unwrap(),
        b"e1-new-checkpoint"
    );

    // 6) Committed Paused rows also settle cleanly on startup/periodic recovery
    //    without rolling back committed disk state.
    {
        let db = service.db.lock().unwrap();
        db.execute(
            "UPDATE sandboxes SET state = 'paused' WHERE id = ?1",
            [id.to_string()],
        )
        .unwrap();
    }
    write_armed(Some(gen1), Some(target_env));
    settle_committed_cold_boot_on_startup(&service, &id.to_string()).await;
    assert!(
        !preserved_armed_path(&cache, &id.to_string()).exists(),
        "committed Paused row must clear its armed cold-boot marker"
    );

    // 7) If startup/periodic settlement deferred on a busy cleanup fence while
    //    Started/Paused and runtime-exit cleanup later commits Stopped, durable
    //    commit proof lets a later Stopped pass settle the backup — while an
    //    arbitrary Stopped row without commit proof is never touched.
    write_armed(Some(gen1), Some(target_env));
    {
        let super::super::cleanup_support::CleanupLockTryResult::Acquired(_fence) =
            service.try_cleanup_fence(&id.to_string())
        else {
            panic!("expected cleanup fence to be available");
        };
        settle_committed_cold_boot_on_startup(&service, &id.to_string()).await;
        assert!(preserved_armed_path(&cache, &id.to_string()).exists());
    }
    {
        let db = service.db.lock().unwrap();
        crate::db::test_fixtures::state_write_fixtures::stop(&db, &id.to_string());
    }
    let stopped_row = service.lookup_sandbox(&id.to_string()).unwrap();
    assert_eq!(
        stopped_row.state,
        crate::state::SandboxStatus::from(SandboxState::Stopped)
    );
    assert_eq!(
        stopped_row.space_api_route_identity.execution_generation,
        Some(gen1),
        "MarkStopped must retain execution_generation for committed cold-boot settlement"
    );
    assert_eq!(
        stopped_row
            .execution_metadata
            .as_ref()
            .and_then(pplx_space_execution_spec::ExecutionMetadata::environment),
        Some(target_env),
        "MarkStopped must retain execution_metadata for committed cold-boot settlement"
    );
    settle_committed_cold_boot_on_startup(&service, &id.to_string()).await;
    assert!(
        !preserved_armed_path(&cache, &id.to_string()).exists(),
        "Stopped row with durable commit proof must settle after earlier busy fence"
    );
    // An arbitrary Stopped row without commit proof must NOT be settled.
    write_armed(Some(gen1), Some(target_env));
    settle_committed_cold_boot_on_startup(&service, &id.to_string()).await;
    assert!(
        preserved_armed_path(&cache, &id.to_string()).exists(),
        "Stopped row without durable commit proof must not be treated as committed"
    );

    // 8) probe_snapshot_dir_identity distinguishes NotFound from I/O errors
    //    (e.g. ENOTDIR when a parent path component is a regular file).
    let file_parent = dir.path().join("not-a-dir");
    std::fs::write(&file_parent, b"x").unwrap();
    assert!(matches!(
        probe_snapshot_dir_identity(&dir.path().join("missing-snap")),
        Ok(SnapshotDirIdentityProbe::NotFound)
    ));
    assert!(
        probe_snapshot_dir_identity(&file_parent.join("snapshot")).is_err(),
        "non-NotFound metadata error must not be conflated with absence"
    );

    service.shutdown_token.cancel();
    service.task_tracker.close();
    service.task_tracker.wait().await;
}

#[tokio::test]
async fn discard_retains_marker_on_snapshot_delete_or_proof_failure_and_stop_records_commit() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let cache = dir.path().join("cache");
    let db_path = dir.path().join("sandbox.sqlite");
    crate::db::create_test_schema_on_disk(&db_path);
    let conn = crate::db::Connection::open_at(&db_path).unwrap();
    let id = SandboxId::new();
    let envs = CompiledEnvironment::for_architecture(Arch::X86_64).expect("compiled envs");
    let e1_exec = envs[1].definition().execution_requirements().unwrap();
    let e1_env = e1_exec.environment().unwrap();
    insert_suspended_test_sandbox(&conn, id, Some(&e1_exec));
    conn.execute(
        "UPDATE sandboxes SET state = 'started', space_api_route_execution_generation = 4 WHERE id = ?1",
        [&id.to_string()],
    )
    .unwrap();

    let sandbox_dir = cache.join(id.to_string());
    let snap_dir = sandbox_dir.join("snapshot");
    std::fs::create_dir_all(&snap_dir).unwrap();
    std::fs::write(snap_dir.join("vmstate"), b"fake-vmstate").unwrap();
    let snap_id = match probe_snapshot_dir_identity(&snap_dir).unwrap() {
        SnapshotDirIdentityProbe::Present(identity) => identity,
        other => panic!("expected present snapshot dir, got {other:?}"),
    };
    let attempt_id = Uuid::now_v7();
    let armed = ArmedColdBootRollback {
        attempt_id: Some(attempt_id),
        execution_generation: Some(pplx_space_sandbox_model::ExecutionGeneration::new(4).unwrap()),
        target_environment: Some(e1_env),
        checkpoint_local_artifact_id: Some(LocalArtifactId::new()),
        checkpoint_storage_uri: None,
        snapshot_dir_identity: Some(snap_id),
        snapshot_vmstate_sha256: probe_snapshot_vmstate_sha256(&snap_dir).unwrap(),
        metadata_existed: Some(false),
        instance_existed: Some(false),
        committed: false,
        previous_execution: None,
    };
    let armed_path = preserved_armed_path(&cache, &id.to_string());
    std::fs::write(&armed_path, serde_json::to_vec(&armed).unwrap()).unwrap();

    let service = SandboxManagerService::new_with_options(
        conn,
        crate::service::SandboxManagerServiceOptions {
            create_cache_dir: Some(cache.clone()),
            ..crate::service::SandboxManagerServiceOptions::for_test()
        },
    );

    // 1) Ambiguous/corrupt armed marker decode fails closed with Unavailable
    //    (privilege-independent) so Stop/exit recovery never skips commit proof.
    let valid_armed_bytes = std::fs::read(&armed_path).unwrap();
    std::fs::write(&armed_path, b"{not-valid-json").unwrap();
    let decode_err = record_committed_before_stop(&service, &id.to_string())
        .await
        .expect_err("corrupt armed marker must fail closed before MarkStopped");
    assert_eq!(decode_err.code(), tonic::Code::Unavailable);
    std::fs::write(&armed_path, &valid_armed_bytes).unwrap();

    // 2) Failed commit-proof persistence (unwritable sandbox dir, skipped only
    //    when running with CAP_DAC_OVERRIDE/root) must NOT retire snapshot/ or
    //    remove the armed marker, AND must refuse Stop/exit-recovery admission.
    if pplx_space_test_env::unprivileged_or_skip(
        "refuse unwritable armed marker updates without CAP_DAC_OVERRIDE",
    ) {
        std::fs::set_permissions(&sandbox_dir, std::fs::Permissions::from_mode(0o555)).unwrap();
        discard_preserved_cold_boot(&service, &id.to_string(), attempt_id, true).await;
        let stop_err = record_committed_before_stop(&service, &id.to_string())
            .await
            .expect_err("MarkStopped admission must refuse when commit-proof persistence fails");
        assert_eq!(stop_err.code(), tonic::Code::Unavailable);
        std::fs::set_permissions(&sandbox_dir, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert!(
            armed_path.exists(),
            "failed proof persistence must keep armed marker"
        );
        assert!(
            snap_dir.exists(),
            "failed proof persistence must not retire snapshot/"
        );
    }

    // 3) Once writable again, retry of record_committed_before_stop succeeds and
    //    persists committed=true while row is Started so MarkStopped preserves proof.
    record_committed_before_stop(&service, &id.to_string())
        .await
        .expect("retry of commit-proof persistence must succeed once writable");
    let persisted: ArmedColdBootRollback =
        serde_json::from_slice(&std::fs::read(&armed_path).unwrap()).unwrap();
    assert!(
        persisted.committed,
        "record_committed_before_stop must persist committed=true before Stop transitions row"
    );

    // 3) When preserved btrfs snapshot directory exists and node-manager
    //    connection fails, discard_preserved_cold_boot_locked must keep the
    //    armed marker for retry rather than orphaning the snapshot.
    let preserved_snap = preserved_snapshot_path(&cache, &id.to_string());
    std::fs::create_dir_all(&preserved_snap).unwrap();
    discard_preserved_cold_boot_locked(&cache, &service.node_manager, &id.to_string()).await;
    assert!(
        armed_path.exists(),
        "interrupted btrfs snapshot delete must keep armed marker for retry"
    );
    std::fs::remove_dir_all(&preserved_snap).unwrap();
    discard_preserved_cold_boot_locked(&cache, &service.node_manager, &id.to_string()).await;
    assert!(
        !armed_path.exists(),
        "armed marker must be removed once preserved snapshot is gone"
    );

    // 4) Replay-safe rollback: if SQLite repair fails AFTER metadata.json is
    //    restored, preserved metadata.json and the armed marker both remain on
    //    disk so a retry can replay rollback to completion without stranding.
    let replay_id = SandboxId::new();
    let replay_artifact = LocalArtifactId::new();
    let db = service.db_conn().unwrap();
    insert_suspended_test_sandbox(&db, replay_id, Some(&e1_exec));
    // Install a temporary SQLite trigger that rejects the first execution_metadata
    // clear so rollback fails right after restoring metadata.json.
    db.execute_batch(
        "CREATE TEMP TRIGGER fail_meta_clear BEFORE UPDATE OF execution_metadata_json ON sandboxes \
         BEGIN SELECT RAISE(ABORT, 'injected sqlite repair failure'); END;",
    )
    .unwrap();
    drop(db);
    service
        .local_artifacts
        .adopt_suspended(&replay_id.to_string(), replay_artifact, "/tmp/snapshot")
        .unwrap();
    let replay_dir = cache.join(replay_id.to_string());
    std::fs::create_dir_all(&replay_dir).unwrap();
    std::fs::write(replay_dir.join("metadata.json"), br#"{"e1":true}"#).unwrap();
    let replay_meta_backup = preserved_metadata_path(&cache, &replay_id.to_string());
    std::fs::write(&replay_meta_backup, br#"{"e0":true}"#).unwrap();
    let replay_armed_path = preserved_armed_path(&cache, &replay_id.to_string());
    let replay_armed = ArmedColdBootRollback {
        attempt_id: Some(Uuid::now_v7()),
        execution_generation: None,
        target_environment: Some(e1_env),
        checkpoint_local_artifact_id: Some(replay_artifact),
        checkpoint_storage_uri: None,
        snapshot_dir_identity: None,
        snapshot_vmstate_sha256: None,
        metadata_existed: Some(true),
        instance_existed: Some(false),
        committed: false,
        previous_execution: None,
    };
    std::fs::write(
        &replay_armed_path,
        serde_json::to_vec(&replay_armed).unwrap(),
    )
    .unwrap();

    let replay_row = service.lookup_sandbox(&replay_id.to_string()).unwrap();
    let err = rollback_interrupted_cold_boot_restore(&service, &replay_row, None)
        .await
        .expect_err("injected SQLite failure must fail rollback");
    assert_eq!(err.code(), tonic::Code::Internal);
    assert!(
        replay_meta_backup.exists(),
        "preserved metadata.json must stay on disk until SQLite repair succeeds"
    );
    assert!(
        replay_armed_path.exists(),
        "armed marker must stay on disk until SQLite repair succeeds"
    );

    // Clear the injected failure and replay rollback: must succeed cleanly.
    service
        .db_conn()
        .unwrap()
        .execute_batch("DROP TRIGGER fail_meta_clear;")
        .unwrap();
    rollback_interrupted_cold_boot_restore(&service, &replay_row, None)
        .await
        .expect("replayed rollback must succeed after transient SQLite failure");
    assert_eq!(
        std::fs::read(replay_dir.join("metadata.json")).unwrap(),
        br#"{"e0":true}"#
    );
    assert_eq!(
        service
            .lookup_sandbox(&replay_id.to_string())
            .unwrap()
            .execution_metadata,
        None
    );
    assert!(!replay_meta_backup.exists());
    assert!(!replay_armed_path.exists());

    service.shutdown_token.cancel();
    service.task_tracker.close();
    service.task_tracker.wait().await;
}
