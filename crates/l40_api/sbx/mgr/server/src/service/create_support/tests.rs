use pplx_space_sandbox_model::SandboxId;

use super::*;
use crate::service::activation_support::internal_request;

#[test]
fn base_snapshot_staging_preserves_cpu_evidence_without_inventing_it() {
    use pplx_space_cpu_arch::Arch;
    use pplx_space_execution_spec::{ExecutionMetadata, SnapshotExecutionMetadata, VcpuCount};

    let cpu = |count| VcpuCount::try_from_u32(count).unwrap();
    for (sidecar, selected_cpu, expected_cpu) in [
        (None, Some(8), Some(8)),
        (Some(None), Some(8), Some(8)),
        (Some(Some(8)), None, Some(8)),
        (None, None, None),
    ] {
        let source = tempfile::tempdir().unwrap();
        let target = tempfile::tempdir().unwrap();
        if let Some(budget) = sidecar {
            let execution = SnapshotExecutionMetadata::new(ExecutionMetadata::initial_firecracker(
                Arch::Aarch64,
                vec![],
            ))
            .unwrap()
            .with_cpu_budget(budget.map(cpu));
            std::fs::write(
                source.path().join("metadata.json"),
                serde_json::to_vec(&execution).unwrap(),
            )
            .unwrap();
        }
        stage_base_snapshot_runtime_metadata(source.path(), target.path(), selected_cpu.map(cpu))
            .unwrap();
        let staged: SnapshotExecutionMetadata =
            serde_json::from_slice(&std::fs::read(target.path().join("runtime.json")).unwrap())
                .unwrap();
        assert_eq!(staged.cpu_budget(), expected_cpu.map(cpu));
    }

    let source = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();
    std::fs::write(source.path().join("metadata.json"), b"{broken").unwrap();
    assert_eq!(
        stage_base_snapshot_runtime_metadata(source.path(), target.path(), Some(cpu(8)))
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition,
    );
    assert!(!target.path().join("runtime.json").exists());
}

/// A base snapshot's record of empty disk slots is staged with it, so the
/// restore that follows boots the drives the snapshot names.
#[test]
fn base_snapshot_staging_keeps_the_empty_disk_slots_of_the_record() {
    use pplx_space_cpu_arch::Arch;
    use pplx_space_execution_spec::{
        EmptyDiskSlots, ExecutionMetadata, SnapshotExecutionMetadata, VcpuCount,
    };

    for count in [0_u8, 3] {
        let slots = EmptyDiskSlots::new(count).unwrap();
        let source = tempfile::tempdir().unwrap();
        let target = tempfile::tempdir().unwrap();
        let record = SnapshotExecutionMetadata::new(ExecutionMetadata::initial_firecracker(
            Arch::Aarch64,
            vec![],
        ))
        .unwrap()
        .with_empty_disk_slots(slots);
        std::fs::write(
            source.path().join("metadata.json"),
            serde_json::to_vec(&record).unwrap(),
        )
        .unwrap();

        stage_base_snapshot_runtime_metadata(
            source.path(),
            target.path(),
            VcpuCount::try_from_u32(8).ok(),
        )
        .unwrap();

        let bytes = std::fs::read(target.path().join("runtime.json")).unwrap();
        let staged: SnapshotExecutionMetadata = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(staged.empty_disk_slots(), slots);
        assert_eq!(
            String::from_utf8_lossy(&bytes).contains("empty_disk_slots"),
            count != 0
        );
    }
}

const MISSING_TEMPLATE_BUILD: &str =
    "build not found: app-runtime-restricted-automations (tag=latest (default))";
const INTERNAL_TEMPLATE_ERROR: &str = "template DB mutex poisoned";
const RETRYABLE_TEMPLATE_ERROR: &str = "local template database is unavailable";

fn wrapped_get_template_error(code: tonic::Code, message: &str) -> Status {
    Status::new(code, format!("GetTemplate failed: {message}"))
}

#[test]
fn start_template_not_found_is_a_terminal_sandbox_precondition() {
    let error = start_template_resolution_failed_status(wrapped_get_template_error(
        tonic::Code::NotFound,
        MISSING_TEMPLATE_BUILD,
    ));

    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert!(error.message().starts_with("GetTemplate failed:"));
    assert!(error.message().contains(MISSING_TEMPLATE_BUILD));
    assert_eq!(error.message().matches("GetTemplate failed:").count(), 1);
}

#[test]
fn start_template_internal_failure_remains_internal() {
    let error = start_template_resolution_failed_status(wrapped_get_template_error(
        tonic::Code::Internal,
        INTERNAL_TEMPLATE_ERROR,
    ));

    assert_eq!(error.code(), tonic::Code::Internal);
    assert!(error.message().starts_with("GetTemplate failed:"));
    assert!(error.message().contains(INTERNAL_TEMPLATE_ERROR));
}

#[test]
fn start_template_retryable_failure_remains_unavailable() {
    let error = start_template_resolution_failed_status(wrapped_get_template_error(
        tonic::Code::Unavailable,
        RETRYABLE_TEMPLATE_ERROR,
    ));

    assert_eq!(error.code(), tonic::Code::Unavailable);
    assert!(error.message().starts_with("GetTemplate failed:"));
    assert!(error.message().contains(RETRYABLE_TEMPLATE_ERROR));
}

#[test]
fn pool_member_create_options_reject_incompatible_flags() {
    // Non-pool creates accept any combination.
    validate_pool_member_create_options(None, false, false).expect("plain create");
    validate_pool_member_create_options(None, true, false).expect("snapshotting create");
    validate_pool_member_create_options(None, false, true).expect("encrypted create");
    // Plain pool member is fine.
    validate_pool_member_create_options(Some("seed"), false, false).expect("pool member");
    // Pool members can neither snapshot nor run encrypted.
    let snapshots = validate_pool_member_create_options(Some("seed"), true, false)
        .expect_err("pool member with snapshots_enabled must be rejected");
    assert_eq!(snapshots.code(), tonic::Code::InvalidArgument);
    let encrypted = validate_pool_member_create_options(Some("seed"), false, true)
        .expect_err("pool member with volume_encryption must be rejected");
    assert_eq!(encrypted.code(), tonic::Code::InvalidArgument);
    assert!(
        encrypted.message().contains("volume_encryption"),
        "rejection must name the offending option: {}",
        encrypted.message()
    );
}

#[tokio::test]
async fn create_rejects_invalid_intent_before_resolving_a_template() {
    use crate::service::tests::service_tests::service_for_teardown_test;

    let service = service_for_teardown_test(crate::db::test_conn());
    let base = CreateRequest {
        template: "seed".to_string(),
        owner: "user:00000000-0000-0000-0000-000000000001".to_string(),
        runtime: "fc".to_string(),
        boot_mode: BootMode::Pool as i32,
        ..Default::default()
    };
    for (field, request, code) in [
        (
            "boot_mode",
            CreateRequest {
                boot_mode: 99,
                ..base.clone()
            },
            tonic::Code::InvalidArgument,
        ),
        (
            "runtime",
            CreateRequest {
                runtime: String::new(),
                ..base.clone()
            },
            tonic::Code::InvalidArgument,
        ),
        (
            "runtime",
            CreateRequest {
                runtime: "gvisor".to_string(),
                ..base.clone()
            },
            tonic::Code::Unimplemented,
        ),
        (
            "sandbox_id",
            CreateRequest {
                sandbox_id: Some("invalid".to_string()),
                ..base.clone()
            },
            tonic::Code::InvalidArgument,
        ),
        (
            "rootfs_size_mb",
            CreateRequest {
                rootfs_size_mb: Some(0),
                ..base.clone()
            },
            tonic::Code::InvalidArgument,
        ),
        (
            "disk I/O",
            CreateRequest {
                disk_io_max_operations_per_sec: Some(1),
                ..base.clone()
            },
            tonic::Code::InvalidArgument,
        ),
        (
            "rootfs_size_mb",
            CreateRequest {
                rootfs_size_mb: Some(128 * 1024 + 1),
                ..base.clone()
            },
            tonic::Code::InvalidArgument,
        ),
    ] {
        let error = service.create(internal_request(request)).await.unwrap_err();
        assert_eq!(error.code(), code, "{field}: {error}");
        assert!(error.message().contains(field), "{field}: {error}");
    }
    assert!(
        crate::db::list_sandboxes(&service.db.lock().unwrap())
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn unknown_mutation_enums_are_rejected_before_lookup_or_io() {
    use crate::service::tests::service_tests::service_for_teardown_test;
    let service = service_for_teardown_test(crate::db::test_conn());
    let sandbox_id = SandboxId::new().to_string();
    for value in [-1, 99, i32::MAX] {
        let results = [
            service
                .start(internal_request(StartRequest {
                    sandbox_id: sandbox_id.clone(),
                    target_state: value,
                    ..Default::default()
                }))
                .await
                .map(|_| ()),
            service
                .wake(internal_request(WakeRequest {
                    implicit_wake_source: 0,
                    sandbox_id: sandbox_id.clone(),
                    target_state: value,
                    ..Default::default()
                }))
                .await
                .map(|_| ()),
            service
                .create_snapshot(internal_request(crate::proto::CreateSnapshotRequest {
                    sandbox_id: sandbox_id.clone(),
                    r#type: value,
                    ..Default::default()
                }))
                .await
                .map(|_| ()),
            service
                .suspend(internal_request(SuspendRequest {
                    sandbox_id: sandbox_id.clone(),
                    format: value,
                    ..Default::default()
                }))
                .await
                .map(|_| ()),
        ];
        for (operation, result) in ["start", "wake", "snapshot", "suspend"]
            .into_iter()
            .zip(results)
        {
            assert_eq!(
                result.unwrap_err().code(),
                tonic::Code::InvalidArgument,
                "{operation}: {value}"
            );
        }
    }
    assert!(
        crate::db::list_sandboxes(&service.db.lock().unwrap())
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn create_intent_preserves_immutables_independently_of_pool_occupancy() {
    let id = Uuid::now_v7();
    let base = CreateRequest {
        runtime: "fc".to_string(),
        template: "seed".to_string(),
        ..Default::default()
    };
    let cases = [
        ("ordinary", base.clone(), false),
        (
            "sandbox_id",
            CreateRequest {
                sandbox_id: Some(id.to_string()),
                ..base.clone()
            },
            true,
        ),
        (
            "volume_encryption",
            CreateRequest {
                volume_encryption: true,
                ..base.clone()
            },
            true,
        ),
        (
            "snapshots_enabled",
            CreateRequest {
                snapshots_enabled: true,
                ..base.clone()
            },
            true,
        ),
        (
            "disk I/O",
            CreateRequest {
                disk_io_max_operations_per_sec: Some(1000),
                disk_io_max_bandwidth_mib_per_sec: Some(100),
                ..base.clone()
            },
            true,
        ),
        (
            "rootfs_size_mb",
            CreateRequest {
                rootfs_size_mb: Some(4096),
                ..base.clone()
            },
            true,
        ),
        (
            "pool_template",
            CreateRequest {
                pool_template: Some("seed".to_string()),
                ..base
            },
            true,
        ),
    ];
    let snapshot = tempfile::tempdir().unwrap();
    std::fs::write(snapshot.path().join("vmstate.base"), b"vmstate").unwrap();
    std::fs::write(snapshot.path().join("snapshot.base"), b"memory").unwrap();
    for populated_pool in [true, false] {
        let conn = crate::db::test_conn();
        if populated_pool {
            let donor = SandboxId::new();
            crate::db::insert_sandbox(
                &conn,
                crate::db::InsertSandboxParams {
                    guest_image: Default::default(),
                    id: &donor.to_string(),
                    uuid8: &SandboxRuntimeLabel::from_sandbox_id(donor),
                    state: SandboxState::Paused.into(),
                    template: "seed",
                    template_hash: None,
                    user: &SandboxOwner::parse("user").unwrap(),
                    runtime: "fc",
                    snapshots_enabled: false,
                    rootfs_size_mb: None,
                    disk_io_limits: Default::default(),
                    pool_template: Some("seed"),
                    volume_encryption: false,
                    process_env: &BTreeMap::new(),
                    auto_lifecycle: &AutoLifecyclePolicy::disabled(),
                    network_policy_override: None,
                    network_policy_generation: 0,
                    network_policy_authority: crate::db::PolicyAuthority::Cluster,
                    auto_lifecycle_authority: crate::db::PolicyAuthority::Cluster,
                },
            )
            .unwrap();
        }
        let service = SandboxManagerService::for_test(conn);
        let legacy_execution = pplx_space_execution_spec::ExecutionMetadata::initial_firecracker(
            pplx_space_cpu_arch::Arch::X86_64,
            vec![],
        );
        for has_snapshot in [false, true] {
            let snapshot_dir = has_snapshot.then(|| snapshot.path().to_str().unwrap());
            for (field, request, incompatible_with_pool) in &cases {
                for requested_mode in [
                    BootMode::Unspecified,
                    BootMode::Cold,
                    BootMode::BaseSnapshot,
                    BootMode::Pool,
                ] {
                    let request = CreateRequest {
                        boot_mode: requested_mode as i32,
                        ..request.clone()
                    };
                    let (requested_mode, requested_id) = validate_create_request(&request).unwrap();
                    let intent = service.resolve_create_intent(
                        &request,
                        requested_mode,
                        requested_id,
                        CreateTarget {
                            snapshot_dir,
                            execution: &legacy_execution,
                            selected: false,
                        },
                    );
                    let context = format!(
                        "{field}: {requested_mode:?}, pool={populated_pool}, snapshot={has_snapshot}"
                    );
                    if request.rootfs_size_mb.is_some() && requested_mode == BootMode::BaseSnapshot
                    {
                        assert_eq!(
                            intent.unwrap_err().code(),
                            tonic::Code::InvalidArgument,
                            "{context}"
                        );
                        continue;
                    }
                    let expected = if request.rootfs_size_mb.is_some() {
                        BootMode::Cold
                    } else if requested_mode == BootMode::Pool
                        && populated_pool
                        && !incompatible_with_pool
                    {
                        BootMode::Pool
                    } else if matches!(requested_mode, BootMode::Pool | BootMode::BaseSnapshot)
                        && has_snapshot
                    {
                        BootMode::BaseSnapshot
                    } else {
                        BootMode::Cold
                    };
                    let (actual, intent) =
                        intent.unwrap_or_else(|error| panic!("{context}: {error}"));
                    assert_eq!(actual, expected, "{context}");
                    match intent {
                        SandboxCreateIntent::Create {
                            requested_id: actual,
                        } => {
                            assert_ne!(expected, BootMode::Pool, "{context}");
                            assert_eq!(actual, requested_id, "{context}");
                        }
                        SandboxCreateIntent::AdoptPool => {
                            assert_eq!(expected, BootMode::Pool, "{context}")
                        }
                    }
                }
            }
        }
    }
}

#[test]
fn restore_provenance_classifies_fresh_boots() {
    let provenance = classify_restore_provenance("fresh", None, None, None);

    assert_eq!(provenance, SandboxRestoreProvenance::Fresh);
}

#[test]
fn restore_provenance_classifies_local_restore() {
    let provenance = classify_restore_provenance(
        "snapshot",
        None,
        None,
        Some("019ee1df-0c89-76f0-93c2-2b9c360a9aee"),
    );

    assert_eq!(provenance, SandboxRestoreProvenance::LocalOnly);
}

#[test]
fn restore_provenance_classifies_matching_remote_restore() {
    let artifact_id = "019ee1df-0c89-76f0-93c2-2b9c360a9aee";
    let provenance = classify_restore_provenance(
        "snapshot",
        Some("s3://bucket/suspend_snapshots/00/sandbox/snapshot"),
        Some(artifact_id),
        Some(artifact_id),
    );

    assert_eq!(provenance, SandboxRestoreProvenance::RemoteMatchesLocal);
}

#[test]
fn restore_provenance_classifies_remote_local_mismatch() {
    let provenance = classify_restore_provenance(
        "snapshot",
        Some("s3://bucket/suspend_snapshots/00/sandbox/snapshot"),
        Some("019ee1df-0c89-76f0-93c2-2b9c360a9aee"),
        Some("019ee11a-79bf-7d70-a05f-7786f6f62d10"),
    );

    assert_eq!(provenance, SandboxRestoreProvenance::RemoteLocalMismatch);
}

#[test]
fn restore_provenance_classifies_legacy_remote_metadata() {
    let provenance = classify_restore_provenance(
        "snapshot",
        Some("s3://bucket/suspend_snapshots/00/sandbox/snapshot"),
        None,
        Some("019ee1df-0c89-76f0-93c2-2b9c360a9aee"),
    );

    assert_eq!(provenance, SandboxRestoreProvenance::RemoteMetadataUnknown);
}

/// A start's template lookups state the sandbox's own environment as their
/// preference.
#[tokio::test]
async fn sandbox_starts_prefer_the_build_of_their_saved_environment() {
    use pplx_space_content_digest::Digest;
    use pplx_space_cpu_arch::Arch;
    use pplx_space_execution_spec::{EnvironmentReference, ExecutionMetadata};
    let cache = tempfile::tempdir().unwrap();
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    let template_hash = format!("sha256:{}", "a".repeat(64));
    crate::service::reconcile::tests::insert_created_test_sandbox(
        &conn,
        &id,
        crate::state::SandboxState::Stopped,
        &crate::service::reconcile::tests::TestCreate {
            template_hash: Some(&template_hash),
            ..Default::default()
        },
    );
    let twin = EnvironmentReference::new(Digest::sha256([2; 32]));
    let execution =
        ExecutionMetadata::initial_firecracker(Arch::X86_64, vec![]).with_environment(twin);
    crate::db::upsert_sandbox_execution_metadata(&conn, &id, &execution).unwrap();
    let sandbox = crate::db::get_sandbox(&conn, &id).unwrap().unwrap();
    assert_eq!(
        sandbox_template_preference(&sandbox),
        Some(twin.to_string())
    );
    let templates = crate::template_resolver::fake::FakeTemplateResolver::refusing(
        tonic::Status::not_found("no build cached"),
    );

    let _ = template_runtime_defaults_for_sandbox_start(&templates, &sandbox, None).await;
    let node =
        crate::node_manager_transport::fake::unbound(cache.path().join("unused.sock").as_path());
    let _ = template_source_for_sandbox_prepare_in(&node, &templates, &sandbox, cache.path()).await;

    let requests = templates.requests();
    assert_eq!(requests.len(), 2, "{requests:?}");
    for request in requests {
        assert_eq!(
            request.template.unwrap().environment,
            Some(twin.to_string())
        );
    }
}

#[tokio::test]
async fn existing_sandbox_cannot_resolve_a_missing_artifact_by_latest_alias() {
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    crate::service::tests::service_tests::insert_test_sandbox(
        &conn,
        &id,
        crate::state::SandboxState::Stopped,
    );
    let sandbox = crate::db::get_sandbox(&conn, &id).unwrap().unwrap();
    // This must reject locally rather than asking template-manager to pick
    // the newest build after the sandbox lost its identity.
    let templates = crate::template_resolver::fake::FakeTemplateResolver::refusing(
        tonic::Status::not_found("a latest-alias lookup must not be sent"),
    );
    let error = resolve_template_paths_for_start(
        &templates,
        pplx_space_template_mgr_client::proto::TemplateRef {
            name: "app-runtime".into(),
            content_hash: None,
            tag: None,
            environment: None,
        },
        &sandbox,
    )
    .await
    .err()
    .expect("missing identity cannot select a replacement artifact");
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert!(error.message().contains("saved template hash"));
    assert!(templates.requests().is_empty());
}

/// A refused capture says whether a stop can leave the sandbox unable to start.
/// That rests on this part of a start.
#[tokio::test]
async fn a_start_over_a_root_disk_is_refused_without_a_record_it_can_bind() {
    use crate::node_manager_transport::fake;
    use crate::state::SandboxState;
    use crate::template_resolver::fake::FakeTemplateResolver;
    let cache = tempfile::tempdir().unwrap();
    let id = SandboxId::new().to_string();
    let conn = crate::db::test_conn();
    super::super::tests::service_tests::insert_test_sandbox(&conn, &id, SandboxState::Stopped);
    let row = crate::db::get_sandbox(&conn, &id).unwrap().unwrap();
    let instance = cache.path().join(&id).join("instance");
    std::fs::create_dir_all(&instance).unwrap();
    std::fs::write(instance.join("rootfs.ext4"), b"disk").unwrap();
    let record = cache.path().join(&id).join("metadata.json");
    std::fs::write(&record, b"{").unwrap();
    let templates = FakeTemplateResolver::refusing(Status::not_found("must not consult template"));
    let node = fake::unbound(cache.path().join("unused.sock").as_path());
    let prepare = || template_source_for_sandbox_prepare_in(&node, &templates, &row, cache.path());

    let error = prepare().await.unwrap_err();

    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert!(error.message().contains("metadata.json"), "{error:?}");

    // A missing record does not refuse the same start,
    std::fs::remove_file(&record).unwrap();
    assert!(prepare().await.unwrap().existing_artifact);

    // unless the saved execution names an environment: the start then takes a
    // missing record for an execution without the environment's parts.
    let saved = pplx_space_node_runtime_core::catalog::CompiledEnvironment::for_architecture(
        pplx_space_cpu_arch::Arch::X86_64,
    )
    .unwrap()
    .into_iter()
    .find(|environment| environment.supports_memory_state())
    .unwrap()
    .definition()
    .execution_requirements()
    .unwrap();
    crate::db::upsert_sandbox_execution_metadata(&conn, &id, &saved).unwrap();
    let bound = crate::db::get_sandbox(&conn, &id).unwrap().unwrap();
    let error = template_source_for_sandbox_prepare_in(&node, &templates, &bound, cache.path())
        .await
        .unwrap_err();
    assert!(
        error.message().contains("disk boot inputs differ"),
        "{error:?}"
    );
    assert!(templates.requests().is_empty());
}

#[tokio::test]
async fn retained_rootfs_inspection_errors_defer_recovery_without_selecting_template() {
    use crate::node_manager_transport::fake;
    use crate::state::SandboxState;
    use crate::template_resolver::fake::FakeTemplateResolver;
    #[derive(Clone, Copy, Debug)]
    enum Failure {
        NotDirectory,
        SymlinkLoop,
    }
    for failure in [Failure::NotDirectory, Failure::SymlinkLoop] {
        let cache = tempfile::tempdir().unwrap();
        let id = SandboxId::new().to_string();
        let sibling = SandboxId::new().to_string();
        let conn = crate::db::test_conn();
        for sandbox in [&id, &sibling] {
            super::super::tests::service_tests::insert_test_sandbox(
                &conn,
                sandbox,
                SandboxState::Starting,
            );
        }
        let row = crate::db::get_sandbox(&conn, &id).unwrap().unwrap();
        assert!(
            row.execution_metadata.is_none(),
            "legacy record must remain unbound"
        );
        let root = cache.path().join(&id);
        std::fs::create_dir(&root).unwrap();
        let instance = root.join("instance");
        match failure {
            Failure::NotDirectory => std::fs::write(&instance, b"invalid instance").unwrap(),
            Failure::SymlinkLoop => std::os::unix::fs::symlink("instance", &instance).unwrap(),
        }
        sandbox_rootfs_exists_in(cache.path(), &id)
            .expect_err("an invalid instance must remain an inspection error");
        let sibling_instance = cache.path().join(&sibling).join("instance");
        std::fs::create_dir_all(&sibling_instance).unwrap();
        std::fs::write(sibling_instance.join("rootfs.ext4"), b"sibling disk").unwrap();
        let templates =
            FakeTemplateResolver::refusing(Status::not_found("must not consult template"));
        let node = fake::unbound(cache.path().join("unused.sock").as_path());
        let error = template_source_for_sandbox_prepare_in(&node, &templates, &row, cache.path())
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert!(templates.requests().is_empty());
        let service = super::super::SandboxManagerService::for_test(conn);
        let records = service
            .recover_prelaunch_startup_states_in(cache.path(), &Default::default())
            .unwrap_or_else(|error| panic!("{failure:?}: {error}"));
        assert_eq!(records.len(), 2);
        for record in records {
            let expected = if record.id == id {
                crate::db::StartupRecoveryOutcome::Deferred
            } else {
                assert_eq!(record.id, sibling);
                crate::db::StartupRecoveryOutcome::State(SandboxState::Stopped)
            };
            assert_eq!(record.outcome, expected, "{failure:?}");
        }
        let deferred = service.lookup_sandbox(&id).unwrap();
        assert_eq!(deferred.state, SandboxStatus::from(SandboxState::Starting));
        assert_eq!(deferred.execution_metadata, row.execution_metadata);
        // Repair only the invalid fixture, then retry the same startup pass.
        std::fs::remove_file(&instance).unwrap();
        std::fs::create_dir(&instance).unwrap();
        std::fs::write(instance.join("rootfs.ext4"), b"retained disk").unwrap();
        let records = service
            .recover_prelaunch_startup_states_in(cache.path(), &Default::default())
            .unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(
            records[0].outcome,
            crate::db::StartupRecoveryOutcome::State(SandboxState::Stopped)
        );
        assert_eq!(
            std::fs::read(instance.join("rootfs.ext4")).unwrap(),
            b"retained disk"
        );
    }
}

#[tokio::test]
async fn retained_instance_permission_recovery_and_repair_preserve_disk() {
    use crate::node_manager_transport::fake::FakeNodeManager;
    use crate::template_resolver::fake::FakeTemplateResolver;
    use pplx_space_artifact_model::SandboxArtifactMetadata;
    use pplx_space_cpu_arch::Arch;
    use pplx_space_node_mgr_client::proto::{
        PrepareSandboxArtifactDirRequest, PrepareSandboxArtifactDirResponse,
    };
    use std::os::unix::fs::PermissionsExt;
    use std::os::unix::process::CommandExt;

    // EACCES must be exercised without root's DAC override. The child creates
    // all fixtures itself and dials only its own fake node-manager socket.
    if nix::unistd::geteuid().is_root() {
        let test = std::thread::current().name().unwrap().to_owned();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg(test)
            .arg("--nocapture")
            .uid(65534)
            .gid(65534)
            .status()
            .unwrap();
        assert!(status.success());
        return;
    }
    struct RestoreTraversal(std::path::PathBuf);
    impl Drop for RestoreTraversal {
        fn drop(&mut self) {
            if let Err(error) =
                std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(0o700))
            {
                eprintln!("restore test fixture traversal: {error}");
            }
        }
    }
    let execution =
        pplx_space_node_runtime_core::catalog::CompiledEnvironment::for_architecture(Arch::X86_64)
            .unwrap()[1]
            .definition()
            .execution_requirements()
            .unwrap();
    for bound_record in [false, true] {
        for repairs in [false, true] {
            let cache = tempfile::tempdir().unwrap();
            let id = SandboxId::new().to_string();
            let conn = crate::db::test_conn();
            super::super::tests::service_tests::insert_test_sandbox(
                &conn,
                &id,
                crate::state::SandboxState::Starting,
            );
            if bound_record {
                crate::db::upsert_sandbox_execution_metadata(&conn, &id, &execution).unwrap();
            }
            let row = crate::db::get_sandbox(&conn, &id).unwrap().unwrap();
            let sibling = SandboxId::new().to_string();
            super::super::tests::service_tests::insert_test_sandbox(
                &conn,
                &sibling,
                crate::state::SandboxState::Starting,
            );
            let sibling_instance = cache.path().join(&sibling).join("instance");
            std::fs::create_dir_all(&sibling_instance).unwrap();
            std::fs::write(sibling_instance.join("rootfs.ext4"), b"sibling disk").unwrap();
            let service = super::super::SandboxManagerService::for_test(conn);
            let root = cache.path().join(&id);
            let instance = root.join("instance");
            std::fs::create_dir_all(&instance).unwrap();
            std::fs::write(instance.join("rootfs.ext4"), b"retained disk").unwrap();
            let metadata = SandboxArtifactMetadata::new(
                id.parse().unwrap(),
                execution.clone(),
                "seed".parse().unwrap(),
                None,
            );
            std::fs::write(
                root.join("metadata.json"),
                serde_json::to_vec(&metadata).unwrap(),
            )
            .unwrap();
            std::fs::set_permissions(&instance, std::fs::Permissions::from_mode(0o000)).unwrap();
            let _restore_traversal = RestoreTraversal(instance.clone());
            assert_eq!(
                sandbox_rootfs_exists_in(cache.path(), &id)
                    .unwrap_err()
                    .kind(),
                std::io::ErrorKind::PermissionDenied
            );
            let recover = || {
                service
                    .recover_prelaunch_startup_states_in(cache.path(), &Default::default())
                    .unwrap()
            };
            let records = recover();
            assert_eq!(records.len(), 2);
            for record in records {
                let expected = if record.id == id {
                    crate::db::StartupRecoveryOutcome::Deferred
                } else {
                    assert_eq!(record.id, sibling);
                    crate::db::StartupRecoveryOutcome::State(crate::state::SandboxState::Stopped)
                };
                assert_eq!(record.outcome, expected);
            }
            let deferred = service.lookup_sandbox(&id).unwrap();
            assert_eq!(
                deferred.state,
                SandboxStatus::from(crate::state::SandboxState::Starting)
            );
            assert_eq!(deferred.execution_metadata, row.execution_metadata);
            let repair_dir = instance.clone();
            let expected_id = id.clone();
            let node = FakeNodeManager::default()
                .unary(
                    "PrepareSandboxArtifactDir",
                    move |request: PrepareSandboxArtifactDirRequest| {
                        assert_eq!(request.sandbox_id, expected_id);
                        if repairs {
                            std::fs::set_permissions(
                                &repair_dir,
                                std::fs::Permissions::from_mode(0o2710),
                            )
                            .unwrap();
                        }
                        Ok(PrepareSandboxArtifactDirResponse {})
                    },
                )
                .serve();
            let templates = FakeTemplateResolver::refusing(Status::not_found(
                "changed template must not be consulted",
            ));
            let result = template_source_for_sandbox_prepare_in(
                &node.connector(),
                &templates,
                &row,
                cache.path(),
            )
            .await;
            let records = recover();
            assert_eq!(records.len(), 1);
            let expected = if repairs {
                crate::db::StartupRecoveryOutcome::State(crate::state::SandboxState::Stopped)
            } else {
                crate::db::StartupRecoveryOutcome::Deferred
            };
            assert_eq!(records[0].outcome, expected);
            // Restore fixture ownership access even when an old node did not repair it.
            std::fs::set_permissions(&instance, std::fs::Permissions::from_mode(0o700)).unwrap();
            assert_eq!(node.calls(), ["PrepareSandboxArtifactDir"]);
            assert!(templates.requests().is_empty());
            if repairs {
                let source = result.unwrap();
                assert!(source.existing_artifact);
                assert_eq!(source.execution, execution);
                assert_eq!(
                    std::fs::read(instance.join("rootfs.ext4")).unwrap(),
                    b"retained disk"
                );
            } else {
                assert_eq!(result.unwrap_err().code(), tonic::Code::FailedPrecondition);
            }
        }
    }
}

#[test]
fn template_provenance_does_not_overwrite_a_selected_cold_boot_consumer() {
    use pplx_space_cpu_arch::Arch;
    use pplx_space_node_runtime_core::catalog::CompiledEnvironment;
    let catalog = CompiledEnvironment::for_architecture(Arch::X86_64).unwrap();
    let source = catalog[0].definition().execution_requirements().unwrap();
    let selected = catalog
        .iter()
        .find(|entry| {
            entry.release().release.version.as_str() == "1.17.0"
                && entry
                    .kernel()
                    .is_some_and(|kernel| kernel.version.as_str() == "6.1.155")
        })
        .unwrap()
        .definition()
        .execution_requirements()
        .unwrap();
    assert_ne!(source.runtime(), selected.runtime());
    assert_eq!(
        bind_disk_execution(Some(&selected), source.clone()).unwrap(),
        selected
    );
    let other_kernel = catalog
        .iter()
        .find(|entry| {
            entry
                .kernel()
                .is_some_and(|kernel| kernel.version.as_str() == "6.18.44")
        })
        .unwrap()
        .definition()
        .execution_requirements()
        .unwrap();
    bind_disk_execution(Some(&selected), other_kernel).unwrap_err();
    assert_eq!(bind_disk_execution(None, source.clone()).unwrap(), source);
}

#[rstest::rstest]
#[case::missing(None)]
#[case::wrong(Some(TemplateLookupScope::Cluster))]
#[case::matching(Some(TemplateLookupScope::LocalExecution))]
#[tokio::test]
async fn template_resolver_accepts_legacy_or_matching_scope_receipt(
    #[case] acknowledgement: Option<TemplateLookupScope>,
) {
    use crate::template_resolver::fake::FakeTemplateResolver;
    use pplx_space_template_mgr_client::proto::{GetTemplateResponse, TemplateRef};

    let directory = tempfile::tempdir().unwrap();
    let template_dir = directory.path().to_str().unwrap().to_owned();
    let scope = TemplateLookupScope::LocalExecution;
    let response_dir = template_dir.clone();
    let templates = FakeTemplateResolver::new(move || {
        let mut response = tonic::Response::new(GetTemplateResponse {
            template_dir: response_dir.clone(),
            arch: "x86_64".into(),
            network_policy_authority: pplx_space_net_common::proto::PolicyAuthority::Local as i32,
            auto_lifecycle_authority: pplx_space_net_common::proto::PolicyAuthority::Local as i32,
            ..Default::default()
        });
        if let Some(acknowledgement) = acknowledgement {
            acknowledgement.receipt(&mut response);
        }
        Ok(response)
    });

    let result = resolve_template_paths(
        &templates,
        TemplateRef {
            name: "app-runtime".into(),
            ..Default::default()
        },
        scope,
    )
    .await;

    if acknowledgement.is_none() || acknowledgement == Some(scope) {
        assert_eq!(result.unwrap().template_dir, template_dir);
    } else {
        let error = result.err().expect("unacknowledged scope must be rejected");
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert!(error.message().contains("scope receipt mismatch"));
    }
    let lookups = templates.lookups();
    assert_eq!(lookups.len(), 1);
    let mut request = tonic::Request::new(lookups[0].request.clone());
    *request.metadata_mut() = lookups[0].metadata.clone();
    assert_eq!(
        TemplateLookupScope::from_request(&request).unwrap(),
        Some(scope)
    );
}

/// A template-manager that answers every lookup with `template_dir` and
/// `x86_64`.
fn template_manager_answering(
    template_dir: &std::path::Path,
) -> crate::template_resolver::fake::FakeTemplateResolver {
    use pplx_space_template_mgr_client::proto::GetTemplateResponse;

    let template_dir = template_dir.to_str().unwrap().to_owned();
    crate::template_resolver::fake::FakeTemplateResolver::new(move || {
        Ok(tonic::Response::new(GetTemplateResponse {
            template_dir: template_dir.clone(),
            arch: "x86_64".into(),
            network_policy_authority: pplx_space_net_common::proto::PolicyAuthority::Local as i32,
            auto_lifecycle_authority: pplx_space_net_common::proto::PolicyAuthority::Local as i32,
            ..Default::default()
        }))
    })
}

async fn resolve_app_runtime(
    templates: &crate::template_resolver::fake::FakeTemplateResolver,
) -> Result<ResolvedTemplatePaths, Status> {
    resolve_template_paths(
        templates,
        pplx_space_template_mgr_client::proto::TemplateRef {
            name: "app-runtime".into(),
            ..Default::default()
        },
        TemplateLookupScope::LocalExecution,
    )
    .await
}

/// Resolve a template whose directory `prepare` fills. Returns the
/// document's path and the lookup's result.
async fn resolve_template_metadata(
    prepare: impl FnOnce(&std::path::Path),
) -> (String, Result<ResolvedTemplatePaths, Status>) {
    let directory = tempfile::tempdir().unwrap();
    let metadata_path = directory.path().join("metadata.json");
    prepare(&metadata_path);
    let result = resolve_app_runtime(&template_manager_answering(directory.path())).await;
    (metadata_path.display().to_string(), result)
}

const FIRECRACKER_X86_64: &str = r#"{"runtime":{"kind":"firecracker","version":"1.15.1"},"guest":{"os":"linux","architecture":"x86_64"},"state_format":{"format":"firecracker-snapshot","version":"9.0.0"},"components":[]}"#;
const FIRECRACKER_AARCH64: &str = r#"{"runtime":{"kind":"firecracker","version":"1.15.1"},"guest":{"os":"linux","architecture":"aarch64"},"state_format":{"format":"firecracker-snapshot","version":"9.0.0"},"components":[]}"#;
const BOUND_FIRECRACKER_X86_64: &str = r#"{"environment":"sha256:0202020202020202020202020202020202020202020202020202020202020202","runtime":{"kind":"firecracker","version":"1.15.1"},"guest":{"os":"linux","architecture":"x86_64"},"state_format":{"format":"firecracker-snapshot","version":"9.0.0"},"components":[]}"#;
const SEED_KERNEL_AARCH64: &str = r#"{"runtime":{"kind":"firecracker","version":"1.15.1"},"guest":{"os":"linux","architecture":"aarch64"},"state_format":{"format":"firecracker-snapshot","version":"9.0.0"},"components":[{"kind":"kernel","role":"boot","version":"6.1.155","digest":"sha256:0303030303030303030303030303030303030303030303030303030303030303","format":"vmlinux"}]}"#;
const BOUND_SEED_KERNEL_AARCH64: &str = r#"{"environment":"sha256:0202020202020202020202020202020202020202020202020202020202020202","runtime":{"kind":"firecracker","version":"1.15.1"},"guest":{"os":"linux","architecture":"aarch64"},"state_format":{"format":"firecracker-snapshot","version":"9.0.0"},"components":[{"kind":"kernel","role":"boot","version":"6.1.155","digest":"sha256:0303030303030303030303030303030303030303030303030303030303030303","format":"vmlinux"}]}"#;

/// What a lookup takes from `metadata.json`: `arch`, the spaced identity, the
/// sizing defaults and the execution.
struct TemplateMetadataValues {
    arch: &'static str,
    spaced_version: Option<&'static str>,
    spaced_compatibility_family: Option<&'static str>,
    vcpu: Option<u32>,
    memory_mib: Option<u32>,
    balloon: super::super::validation::TemplateBalloon,
    execution: &'static str,
}

impl TemplateMetadataValues {
    const fn sized(arch: &'static str, execution: &'static str) -> Self {
        Self {
            arch,
            spaced_version: None,
            spaced_compatibility_family: None,
            vcpu: None,
            memory_mib: None,
            balloon: super::super::validation::TemplateBalloon::Absent,
            execution,
        }
    }

    fn assert_resolved(&self, resolved: &ResolvedTemplatePaths) {
        assert_eq!(resolved.arch, self.arch);
        assert_eq!(resolved.spaced_version.as_deref(), self.spaced_version);
        assert_eq!(
            resolved.spaced_compatibility_family.as_deref(),
            self.spaced_compatibility_family
        );
        assert_eq!(resolved.runtime_defaults.vcpu, self.vcpu);
        assert_eq!(resolved.runtime_defaults.memory_mib, self.memory_mib);
        assert_eq!(resolved.runtime_defaults.balloon, self.balloon);
        assert_eq!(
            serde_json::to_value(&resolved.execution).unwrap(),
            serde_json::from_str::<serde_json::Value>(self.execution).unwrap()
        );
    }
}

#[rstest::rstest]
#[case::no_file(None, TemplateMetadataValues::sized("x86_64", FIRECRACKER_X86_64))]
#[case::empty_object(
    Some("{}"),
    TemplateMetadataValues::sized("x86_64", FIRECRACKER_X86_64)
)]
#[case::legacy_with_arch_sizing_and_spaced(
    Some(r#"{"arch":"aarch64","vcpu":4,"memory_mib":2048,"spaced_version":"0.1.0","spaced_compatibility_family":"0.1"}"#),
    TemplateMetadataValues {
        spaced_version: Some("0.1.0"),
        spaced_compatibility_family: Some("0.1"),
        vcpu: Some(4),
        memory_mib: Some(2048),
        ..TemplateMetadataValues::sized("aarch64", FIRECRACKER_AARCH64)
    }
)]
#[case::version_2_execution(
    Some(r#"{"schema_version":2,"execution":{"runtime":{"kind":"firecracker","version":"1.15.1"},"guest":{"os":"linux","architecture":"x86_64"},"state_format":{"format":"firecracker-snapshot","version":"9.0.0"},"components":[]}}"#),
    TemplateMetadataValues::sized("x86_64", FIRECRACKER_X86_64)
)]
#[case::bound_version_3(
    Some(r#"{"schema_version":3,"execution":{"environment":"sha256:0202020202020202020202020202020202020202020202020202020202020202","runtime":{"kind":"firecracker","version":"1.15.1"},"guest":{"os":"linux","architecture":"x86_64"},"state_format":{"format":"firecracker-snapshot","version":"9.0.0"},"components":[]}}"#),
    TemplateMetadataValues::sized("x86_64", BOUND_FIRECRACKER_X86_64)
)]
#[case::amd64_alias(
    Some(r#"{"arch":"amd64"}"#),
    TemplateMetadataValues::sized("x86_64", FIRECRACKER_X86_64)
)]
#[case::arm64_alias(
    Some(r#"{"arch":"arm64"}"#),
    TemplateMetadataValues::sized("aarch64", FIRECRACKER_AARCH64)
)]
#[case::sizing_zeros(
    Some(r#"{"vcpu":0,"memory_mib":0}"#),
    TemplateMetadataValues::sized("x86_64", FIRECRACKER_X86_64)
)]
#[case::sizing_nulls(
    Some(r#"{"vcpu":null,"memory_mib":null,"balloon":null}"#),
    TemplateMetadataValues::sized("x86_64", FIRECRACKER_X86_64)
)]
#[case::balloon(
    Some(r#"{"memory_mib":2048,"balloon":{"mode":"inflate","amount_mib":256,"deflate_on_oom":true}}"#),
    TemplateMetadataValues {
        memory_mib: Some(2048),
        balloon: super::super::validation::TemplateBalloon::Configured(
            pplx_space_execution_spec::BalloonConfig::new(
                pplx_space_execution_spec::BalloonDevice::Inflate {
                    amount_mib: std::num::NonZeroU32::new(256).unwrap(),
                    deflate_on_oom: true,
                },
                0,
            ),
        ),
        ..TemplateMetadataValues::sized("x86_64", FIRECRACKER_X86_64)
    }
)]
#[tokio::test]
async fn template_lookup_takes_its_values_from_the_document(
    #[case] document: Option<&str>,
    #[case] expected: TemplateMetadataValues,
) {
    let (_, resolved) = resolve_template_metadata(|path| {
        if let Some(document) = document {
            std::fs::write(path, document).unwrap();
        }
    })
    .await;
    expected.assert_resolved(&resolved.unwrap());
}

/// Each producer's document, written as that producer writes it.
#[rstest::rstest]
#[case::recipe_build(
    r#"{
  "schema_version": 2,
  "execution": {
    "runtime": {
      "kind": "firecracker",
      "version": "1.15.1"
    },
    "guest": {
      "os": "linux",
      "architecture": "x86_64"
    },
    "state_format": {
      "format": "firecracker-snapshot",
      "version": "9.0.0"
    },
    "components": []
  },
  "id": "app-runtime",
  "name": "app-runtime",
  "description": null,
  "base": "seed:latest",
  "base_resolved": "seed@sha256:0101010101010101010101010101010101010101010101010101010101010101",
  "built_at": "2026-01-02T03:04:05Z",
  "spaced_version": "0.1.0",
  "spaced_compatibility_family": "0.1",
  "recipe": "app-runtime",
  "steps_count": 3,
  "vcpu": 2,
  "memory_mib": 1024,
  "disk_size_mb": 4096
}"#,
    TemplateMetadataValues {
        spaced_version: Some("0.1.0"),
        spaced_compatibility_family: Some("0.1"),
        vcpu: Some(2),
        memory_mib: Some(1024),
        ..TemplateMetadataValues::sized("x86_64", FIRECRACKER_X86_64)
    }
)]
#[case::legacy_recipe_build(
    r#"{
  "id": "app-runtime",
  "name": "app-runtime",
  "description": null,
  "base": "seed:latest",
  "built_at": "2026-01-02T03:04:05Z",
  "recipe": "app-runtime",
  "steps_count": 3,
  "vcpu": 2,
  "memory_mib": 1024
}"#,
    TemplateMetadataValues {
        vcpu: Some(2),
        memory_mib: Some(1024),
        ..TemplateMetadataValues::sized("x86_64", FIRECRACKER_X86_64)
    }
)]
#[case::scratch_seed_build(
    r#"{
  "schema_version": 2,
  "execution": {
    "runtime": {
      "kind": "firecracker",
      "version": "1.15.1"
    },
    "guest": {
      "os": "linux",
      "architecture": "aarch64"
    },
    "state_format": {"format":"firecracker-snapshot","version":"9.0.0"},
    "components": [{
    "kind": "kernel",
    "role": "boot",
    "version": "6.1.155",
    "digest": "sha256:0303030303030303030303030303030303030303030303030303030303030303",
    "format": "vmlinux"
  }]
  },
  "id": "seed",
  "name": "seed",
  "description": "Minimal bootable Ubuntu with SSH and networking",
  "base": "",
  "built_at": "2026-01-02T03:04:05+00:00",
  "base_image": "https://images.example.test/seed.squashfs",
  "arch": "aarch64",
  "spaced_version": "0.1.0",
  "spaced_compatibility_family": "0.1",
  "recipe": "",
  "steps_count": 0,
  "vcpu": 0,
  "memory_mib": 0
}"#,
    TemplateMetadataValues {
        spaced_version: Some("0.1.0"),
        spaced_compatibility_family: Some("0.1"),
        ..TemplateMetadataValues::sized("aarch64", SEED_KERNEL_AARCH64)
    }
)]
#[case::bound_scratch_seed_build(
    r#"{
  "arch": "aarch64",
  "base": "",
  "base_image": "https://images.example.test/seed.squashfs",
  "built_at": "2026-01-02T03:04:05+00:00",
  "description": "Minimal bootable Ubuntu with SSH and networking",
  "execution": {
    "environment": "sha256:0202020202020202020202020202020202020202020202020202020202020202",
    "runtime": {
      "kind": "firecracker",
      "version": "1.15.1"
    },
    "guest": {
      "os": "linux",
      "architecture": "aarch64"
    },
    "state_format": {
      "format": "firecracker-snapshot",
      "version": "9.0.0"
    },
    "components": [
      {
        "kind": "kernel",
        "role": "boot",
        "version": "6.1.155",
        "digest": "sha256:0303030303030303030303030303030303030303030303030303030303030303",
        "format": "vmlinux"
      }
    ]
  },
  "id": "seed",
  "memory_mib": 0,
  "name": "seed",
  "recipe": "",
  "schema_version": 3,
  "spaced_compatibility_family": "0.1",
  "spaced_version": "0.1.0",
  "steps_count": 0,
  "vcpu": 0
}"#,
    TemplateMetadataValues {
        spaced_version: Some("0.1.0"),
        spaced_compatibility_family: Some("0.1"),
        ..TemplateMetadataValues::sized("aarch64", BOUND_SEED_KERNEL_AARCH64)
    }
)]
#[case::runtime_upgrade_twin(
    r#"{"arch":"aarch64","base":"","base_image":"https://images.example.test/seed.squashfs","built_at":"2026-01-02T03:04:05+00:00","description":"Minimal bootable Ubuntu with SSH and networking","execution":{"environment":"sha256:0202020202020202020202020202020202020202020202020202020202020202","runtime":{"kind":"firecracker","version":"1.15.1"},"guest":{"os":"linux","architecture":"aarch64"},"state_format":{"format":"firecracker-snapshot","version":"9.0.0"},"components":[{"kind":"kernel","role":"boot","version":"6.1.155","digest":"sha256:0303030303030303030303030303030303030303030303030303030303030303","format":"vmlinux"}]},"id":"seed","memory_mib":0,"name":"seed","recipe":"","schema_version":3,"spaced_compatibility_family":"0.1","spaced_version":"0.1.0","steps_count":0,"vcpu":0}"#,
    TemplateMetadataValues {
        spaced_version: Some("0.1.0"),
        spaced_compatibility_family: Some("0.1"),
        ..TemplateMetadataValues::sized("aarch64", BOUND_SEED_KERNEL_AARCH64)
    }
)]
#[case::legacy_seed_build(
    r#"{"id":"seed","arch":"x86_64","built_at":"2026-01-02T03:04:05+00:00","base_image":"https://images.example.test/seed.squashfs"}"#,
    TemplateMetadataValues::sized("x86_64", FIRECRACKER_X86_64)
)]
#[case::documented_shape(
    r#"{
  "id": "seed",
  "name": "seed",
  "description": "...",
  "base": "scratch",
  "base_resolved": "sha256:0101010101010101010101010101010101010101010101010101010101010101",
  "built_at": "2026-05-19T12:34:56Z",
  "spaced_version": "0.1.0",
  "spaced_compatibility_family": "0.1",
  "schema_version": 2,
  "execution": {
    "runtime": { "kind": "firecracker", "version": "1.15.1" },
    "guest": { "os": "linux", "architecture": "aarch64" },
    "state_format": { "format": "firecracker-snapshot", "version": "9.0.0" },
    "components": []
  },
  "recipe": "seed",
  "steps_count": 0,
  "arch": "aarch64",
  "vcpu": 2,
  "memory_mib": 1024,
  "disk_size_mb": 4096,
  "balloon": { "mode": "report" }
}"#,
    TemplateMetadataValues {
        spaced_version: Some("0.1.0"),
        spaced_compatibility_family: Some("0.1"),
        vcpu: Some(2),
        memory_mib: Some(1024),
        balloon: super::super::validation::TemplateBalloon::Configured(
            pplx_space_execution_spec::BalloonConfig::new(
                pplx_space_execution_spec::BalloonDevice::FreePageReporting,
                0,
            ),
        ),
        ..TemplateMetadataValues::sized("aarch64", FIRECRACKER_AARCH64)
    }
)]
#[tokio::test]
async fn template_lookup_accepts_each_writers_document(
    #[case] document: &str,
    #[case] expected: TemplateMetadataValues,
) {
    let (_, resolved) =
        resolve_template_metadata(|path| std::fs::write(path, document).unwrap()).await;
    expected.assert_resolved(&resolved.unwrap());
}

/// What a refusal's message must be. The parser's and the OS's wording is
/// theirs, so a message that ends in it is checked only up to this crate's
/// prefix.
enum Refusal {
    Whole(&'static str),
    Prefix(&'static str),
}

impl Refusal {
    fn assert_matches(&self, message: &str, path: &str) {
        match self {
            Self::Whole(expected) => assert_eq!(message, expected.replace("{path}", path)),
            Self::Prefix(prefix) => {
                let prefix = prefix.replace("{path}", path);
                assert!(
                    message.starts_with(&prefix),
                    "{message:?} must start with {prefix:?}"
                );
            }
        }
    }
}

const TYPED_PARSE: Refusal = Refusal::Prefix("parse template execution metadata {path}: ");
const FULL_PARSE: Refusal = Refusal::Prefix("parse template metadata {path}: ");

#[rstest::rstest]
#[case::not_json(b"hello", TYPED_PARSE)]
#[case::empty_array(
    b"[]",
    Refusal::Whole("invalid template metadata {path}: the document is not a JSON object")
)]
#[case::array_filling_fields(
    br#"[null,null,null,"","",null,"",null,"",null,null,"",0,"aarch64",4]"#,
    Refusal::Whole("invalid template metadata {path}: the document is not a JSON object")
)]
#[case::scalar(b"3", TYPED_PARSE)]
#[case::vcpu_string(br#"{"vcpu":"2"}"#, TYPED_PARSE)]
#[case::arch_number(br#"{"arch":1}"#, TYPED_PARSE)]
#[case::invalid_balloon(br#"{"balloon":{"mode":"squeeze"}}"#, TYPED_PARSE)]
#[case::unsupported_schema_version(
    br#"{"schema_version":99}"#,
    Refusal::Whole(
        "invalid template execution metadata {path}: unsupported template metadata schema version 99"
    )
)]
#[case::repeated_field(br#"{"arch":"x86_64","arch":"aarch64"}"#, TYPED_PARSE)]
#[case::number_out_of_range(br#"{"vcpu":4,"x":1e400}"#, FULL_PARSE)]
#[case::nesting_beyond_the_limit(
    &[b"{\"vcpu\":4,\"x\":".as_slice(), &[b'['; 200], &[b']'; 200], b"}"].concat(),
    FULL_PARSE
)]
#[case::lone_surrogate(br#"{"vcpu":4,"x":"\ud800"}"#, FULL_PARSE)]
#[case::not_utf8(b"{\"vcpu\":4,\"x\":\"\xff\"}", FULL_PARSE)]
#[case::arch_other_than_execution(
    br#"{"arch":"aarch64","schema_version":2,"execution":{"runtime":{"kind":"firecracker","version":"1.15.1"},"guest":{"os":"linux","architecture":"x86_64"},"components":[]}}"#,
    Refusal::Whole(
        r#"invalid template metadata {path}: arch "aarch64" does not match the execution's guest architecture "x86_64""#
    )
)]
#[tokio::test]
async fn template_lookup_refuses_a_malformed_document(
    #[case] document: &[u8],
    #[case] refusal: Refusal,
) {
    let (path, result) =
        resolve_template_metadata(|path| std::fs::write(path, document).unwrap()).await;
    let error = result.err().expect("the document must be refused");
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    refusal.assert_matches(error.message(), &path);
}

#[tokio::test]
async fn template_lookup_refuses_an_unreadable_document() {
    let (path, result) = resolve_template_metadata(|path| std::fs::create_dir(path).unwrap()).await;
    let error = result.err().expect("the document must be refused");
    assert_eq!(error.code(), tonic::Code::Internal);
    Refusal::Prefix("read template execution metadata {path}: ")
        .assert_matches(error.message(), &path);
}

/// A start without a prepared directory takes its sizing from the lookup; a
/// document the lookup refuses leaves the service's fallbacks.
#[rstest::rstest]
#[case::refused(
    r#"{"memory_mib":2048,"vcpu":4,"balloon":{"mode":"inflate","amount_mib":256,"deflate_on_oom":true},"x":1e400}"#,
    None,
    None,
    super::super::validation::TemplateBalloon::Absent
)]
#[case::accepted(
    r#"{"memory_mib":2048,"vcpu":4,"balloon":{"mode":"inflate","amount_mib":256,"deflate_on_oom":true}}"#,
    Some(4),
    Some(2048),
    super::super::validation::TemplateBalloon::Configured(
        pplx_space_execution_spec::BalloonConfig::new(
            pplx_space_execution_spec::BalloonDevice::Inflate {
                amount_mib: std::num::NonZeroU32::new(256).unwrap(),
                deflate_on_oom: true,
            },
            0,
        ),
    )
)]
#[tokio::test]
async fn sandbox_start_without_a_prepared_directory_takes_the_lookups_sizing(
    #[case] document: &str,
    #[case] vcpu: Option<u32>,
    #[case] memory_mib: Option<u32>,
    #[case] balloon: super::super::validation::TemplateBalloon,
) {
    let directory = tempfile::tempdir().unwrap();
    std::fs::write(directory.path().join("metadata.json"), document).unwrap();
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    crate::service::reconcile::tests::insert_created_test_sandbox(
        &conn,
        &id,
        crate::state::SandboxState::Stopped,
        &crate::service::reconcile::tests::TestCreate::default(),
    );
    let sandbox = crate::db::get_sandbox(&conn, &id).unwrap().unwrap();
    let templates = template_manager_answering(directory.path());

    let defaults = template_runtime_defaults_for_sandbox_start(&templates, &sandbox, None).await;

    assert_eq!(templates.requests().len(), 1);
    assert_eq!(defaults.vcpu, vcpu);
    assert_eq!(defaults.memory_mib, memory_mib);
    assert_eq!(defaults.balloon, balloon);
}

/// A document that changes while a lookup runs gives the values of one
/// version: the lookup opens it once.
#[test]
fn template_lookup_reads_its_document_once() {
    use std::io::Write as _;
    use std::os::unix::fs::OpenOptionsExt as _;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, Instant};

    const DEADLINE: Duration = Duration::from_secs(5);
    const FIRST: &str = r#"{"arch":"aarch64","vcpu":4,"memory_mib":2048,"spaced_version":"0.1.0","spaced_compatibility_family":"0.1","balloon":{"mode":"report"}}"#;
    const SECOND: &str = r#"{"arch":"x86_64","vcpu":8,"memory_mib":4096,"spaced_version":"0.2.0","spaced_compatibility_family":"0.2"}"#;

    /// Opens the pipe without waiting: this fails with `ENXIO` unless a
    /// reader holds the pipe or waits in its own open, which it then ends.
    fn open_writer(path: &std::path::Path) -> std::io::Result<std::fs::File> {
        std::fs::OpenOptions::new()
            .write(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(path)
    }

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("metadata.json");
    nix::unistd::mkfifo(&path, nix::sys::stat::Mode::S_IRWXU).unwrap();
    let returned = Arc::new(AtomicBool::new(false));
    // The first open of the pipe reads the first version. Until the lookup
    // has returned, a later open reads the second, or nothing (end of file)
    // when it comes while the writer waits for the previous reader to close.
    let writer = std::thread::spawn({
        let (path, returned) = (path.clone(), returned.clone());
        move || -> Result<(), String> {
            for (index, document) in std::iter::once(FIRST)
                .chain(std::iter::repeat(SECOND))
                .enumerate()
            {
                let waiting = Instant::now();
                let mut pipe = loop {
                    match open_writer(&path) {
                        Ok(pipe) => break pipe,
                        Err(error) if error.raw_os_error() == Some(libc::ENXIO) => {
                            if returned.load(Ordering::SeqCst) {
                                return Ok(());
                            }
                            if index == 0 && waiting.elapsed() > DEADLINE {
                                return Err("the lookup did not open the document in time".into());
                            }
                            std::thread::sleep(Duration::from_millis(1));
                        }
                        Err(error) => return Err(format!("open the pipe to write: {error}")),
                    }
                };
                pipe.write_all(document.as_bytes())
                    .map_err(|error| format!("write the pipe: {error}"))?;
                drop(pipe);
                let reading = Instant::now();
                while open_writer(&path).is_ok() {
                    if reading.elapsed() > DEADLINE {
                        return Err("a reader did not close the document in time".into());
                    }
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
            Ok(())
        }
    });
    let templates = template_manager_answering(directory.path());
    let (sender, receiver) = std::sync::mpsc::channel();
    let lookup = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let _ = sender.send(runtime.block_on(resolve_app_runtime(&templates)));
    });
    let resolved = receiver.recv_timeout(DEADLINE);
    returned.store(true, Ordering::SeqCst);
    // A lookup still waiting to open the pipe reads it empty once a writer
    // opens it.
    let unblocking = Instant::now();
    while !lookup.is_finished() && unblocking.elapsed() < DEADLINE {
        drop(open_writer(&path));
        std::thread::sleep(Duration::from_millis(1));
    }
    let written = writer.join().expect("the writer thread panicked");
    assert!(lookup.is_finished(), "the lookup did not return in time");
    lookup.join().expect("the lookup thread panicked");
    if let Err(error) = written {
        panic!("{error}");
    }
    let resolved = resolved.expect("the lookup did not return in time");
    TemplateMetadataValues {
        spaced_version: Some("0.1.0"),
        spaced_compatibility_family: Some("0.1"),
        vcpu: Some(4),
        memory_mib: Some(2048),
        balloon: super::super::validation::TemplateBalloon::Configured(
            pplx_space_execution_spec::BalloonConfig::new(
                pplx_space_execution_spec::BalloonDevice::FreePageReporting,
                0,
            ),
        ),
        ..TemplateMetadataValues::sized("aarch64", FIRECRACKER_AARCH64)
    }
    .assert_resolved(&resolved.unwrap());
}
