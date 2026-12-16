use pplx_space_accounts::NodeId;
use pplx_space_sandbox_model::SandboxId;

use super::*;

struct RefusedCreate {
    name: &'static str,
    req: CreateRequest,
    content_hash_resolved: Option<&'static str>,
    code: tonic::Code,
    message: &'static str,
}

fn create_request() -> CreateRequest {
    CreateRequest {
        template: "seed".to_owned(),
        runtime: "fc".to_owned(),
        ..Default::default()
    }
}

// A refusal ahead of the durable insert must leave neither a sandbox row nor a
// cleanup episode: a stranded `Creating` row would need cleanup that no caller
// requested. The Create RPC validates the request before it gets here, so only
// refusals that depend on the resolved template or the resolved sandbox id are
// listed. Successful logical creates use the test service’s cache root.
#[tokio::test]
async fn create_refusals_before_insert_persist_nothing() {
    let cases = [
        RefusedCreate {
            name: "template hash cannot be computed",
            req: create_request(),
            content_hash_resolved: None,
            code: tonic::Code::Internal,
            message: "compute template hash",
        },
        RefusedCreate {
            name: "route identity bound to another sandbox",
            req: CreateRequest {
                route_identity: Some(crate::proto::SpaceApiRouteIdentity {
                    sandbox_id: Some(SandboxId::new().to_string()),
                    ..Default::default()
                }),
                ..create_request()
            },
            content_hash_resolved: Some("hash"),
            code: tonic::Code::InvalidArgument,
            message: "does not match the resolved sandbox",
        },
    ];

    let template_dir = tempfile::tempdir().unwrap();
    let template_dir = template_dir.path().to_str().unwrap();
    let owner = SandboxOwner::parse("user").unwrap();
    let auto_lifecycle = AutoLifecyclePolicy::disabled();
    for case in cases {
        let service = SandboxManagerService::new_with_options(
            crate::db::test_conn(),
            SandboxManagerServiceOptions {
                local_node_id: Some(NodeId::new()),
                ..SandboxManagerServiceOptions::for_test()
            },
        );
        let id = SandboxId::new().to_string();
        let error = service
            .create_with_id(CreateWithIdArgs {
                guest_image: Default::default(),
                req: &case.req,
                sandbox_owner: &owner,
                effective_mode: BootMode::Cold,
                id: id.clone(),
                template_dir,
                execution: None,
                snapshot_dir_resolved: None,
                snapshot_vcpu: None,
                content_hash_resolved: case.content_hash_resolved,
                auto_lifecycle: &auto_lifecycle,
                auto_lifecycle_authority: crate::db::PolicyAuthority::Cluster,
                default_network_policy_authority: crate::db::PolicyAuthority::Cluster,
            })
            .await
            .expect_err(case.name);

        assert_eq!(error.code(), case.code, "{}: {error:?}", case.name);
        assert!(
            error.message().contains(case.message),
            "{}: {error:?}",
            case.name
        );
        let db = service.db_conn().unwrap();
        assert!(
            crate::db::get_sandbox(&db, &id).unwrap().is_none(),
            "{}: refused create persisted a sandbox row",
            case.name
        );
        assert!(
            crate::db::cleanup_episode(&db, &id).unwrap().is_none(),
            "{}: refused create persisted a cleanup episode",
            case.name
        );
    }
}

/// Stop at allocation's validated rollback boundary, before any VM or host
/// filesystem mutation. Both attempts must select from the same checkpoint.
/// E0 restores through a qualified compatible loader; a checkpoint of the
/// 1.17 runtime upgrade restores under its own producer, which that binding
/// qualifies for memory state.
#[tokio::test]
async fn restore_persists_consumer_before_allocation_and_reselects_from_checkpoint() {
    use pplx_space_cpu_arch::Arch;
    use pplx_space_execution_common::environment::EnvironmentDefinition;
    use pplx_space_execution_spec::{EnvironmentDescriptor, RuntimeBinding};
    if !crate::service::tests::enter_route_test_process(&[
        ("EPPO_SDK_KEY", None),
        ("SPACE_FLAGD_ENABLED", None),
    ]) {
        return;
    }
    let mut catalog =
        pplx_space_node_runtime_core::catalog::CompiledEnvironment::for_architecture(Arch::X86_64)
            .unwrap();
    let upgrade = catalog
        .iter()
        .find(|entry| entry.name() == "fc-1.17.0-linux-6.1.155")
        .unwrap();
    assert!(upgrade.supports_memory_state());
    let upgrade = upgrade.definition().clone();
    let initial = catalog.remove(0);
    assert!(initial.is_initial());
    let mut spec = initial.definition().descriptor().spec().clone();
    let RuntimeBinding::ManagedRelease(release) = &mut spec.runtime;
    release.runtime.version = "1.15.2".parse().unwrap();
    let patched_e0 = EnvironmentDefinition::new(EnvironmentDescriptor::try_from(spec).unwrap());
    restore_selects_its_consumer_from_the_checkpoint(
        initial.definition().execution_requirements().unwrap(),
        patched_e0,
    )
    .await;
    restore_selects_its_consumer_from_the_checkpoint(
        upgrade.execution_requirements().unwrap(),
        upgrade,
    )
    .await;
}

async fn restore_selects_its_consumer_from_the_checkpoint(
    producer: pplx_space_execution_spec::ExecutionMetadata,
    consumer_definition: pplx_space_execution_common::environment::EnvironmentDefinition,
) {
    use crate::node_manager_transport::fake::FakeNodeManager;
    use pplx_space_artifact_model::SandboxArtifactMetadata;
    use pplx_space_content_digest::ContentHash;
    use pplx_space_execution_spec::{RuntimeKind, SnapshotExecutionMetadata};
    use pplx_space_node_mgr_client::proto::{
        AllocateResponse, ExecutionEnvironmentSelection, NetworkPoolStatusResponse,
        ReleaseResponse, ResolveExecutionEnvironmentRequest, ResolveExecutionEnvironmentResponse,
        resolve_execution_environment_request::Compatible,
    };
    use pplx_space_sandbox_model::SandboxRuntimeLabel;
    let consumer = consumer_definition.execution_requirements().unwrap();
    let directory = tempfile::tempdir().unwrap();
    let cache = directory.path().join("cache");
    let db_path = directory.path().join("sandbox.sqlite");
    crate::db::create_test_schema_on_disk(&db_path);
    let conn = crate::db::Connection::open_at(&db_path).unwrap();
    let id = SandboxId::new();
    let template_hash: ContentHash = format!("sha256:{}", "ab".repeat(32)).parse().unwrap();
    crate::db::insert_sandbox(
        &conn,
        crate::db::InsertSandboxParams {
            guest_image: Default::default(),
            id: &id.to_string(),
            uuid8: &SandboxRuntimeLabel::from_sandbox_id(id),
            state: SandboxState::Suspended.into(),
            template: "active-template",
            template_hash: Some(&template_hash.to_string()),
            user: &SandboxOwner::parse("user").unwrap(),
            runtime: RuntimeKind::Firecracker.alias(),
            snapshots_enabled: false,
            rootfs_size_mb: Some(2048),
            disk_io_limits: Default::default(),
            pool_template: Some("pool-template"),
            volume_encryption: false,
            process_env: &Default::default(),
            auto_lifecycle: &AutoLifecyclePolicy::disabled(),
            network_policy_override: None,
            network_policy_generation: 0,
            network_policy_authority: crate::db::PolicyAuthority::Cluster,
            auto_lifecycle_authority: crate::db::PolicyAuthority::Cluster,
        },
    )
    .unwrap();
    crate::db::upsert_sandbox_execution_metadata(&conn, &id.to_string(), &producer).unwrap();
    let instance = cache.join(id.to_string()).join("instance");
    let snapshot = cache.join(id.to_string()).join("snapshot");
    std::fs::create_dir_all(&instance).unwrap();
    std::fs::create_dir_all(&snapshot).unwrap();
    std::fs::write(instance.join("rootfs.ext4"), []).unwrap();
    let metadata = SandboxArtifactMetadata::new(
        id,
        producer.clone(),
        "active-template".parse().unwrap(),
        Some(template_hash),
    );
    std::fs::write(
        instance.parent().unwrap().join("metadata.json"),
        serde_json::to_vec(&metadata).unwrap(),
    )
    .unwrap();
    let checkpoint =
        serde_json::to_vec(&SnapshotExecutionMetadata::new(producer.clone()).unwrap()).unwrap();
    std::fs::write(snapshot.join("runtime.json"), &checkpoint).unwrap();
    let expected_producer = producer.clone();
    let expected_consumer = consumer.clone();
    let selected_consumer = consumer.clone();
    let observed_db = db_path.clone();
    let allocations = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let observed_allocations = allocations.clone();
    let node = FakeNodeManager::default()
        .unary("GetNetworkPoolStatus", |_: NetworkPoolStatusRequest| {
            Ok(NetworkPoolStatusResponse {
                sandbox_cgroup_memory_mib: 4096,
                sandbox_guest_memory_max_mib: 3968,
                sandbox_memory_headroom_mib: 128,
                ..Default::default()
            })
        })
        .unary(
            "ResolveExecutionEnvironment",
            move |request: ResolveExecutionEnvironmentRequest| {
                let Some(Compatible::RestoreSource(source)) = request.compatible else {
                    panic!("restore must use its operation-specific resolver");
                };
                assert_eq!(
                    pplx_space_execution_spec::ExecutionMetadata::try_from(&source).unwrap(),
                    expected_producer
                );
                Ok(ResolveExecutionEnvironmentResponse {
                    accepted_selection: ExecutionEnvironmentSelection::Restore as i32,
                    definition: Some((&consumer_definition).into()),
                    execution: Some((&selected_consumer).into()),
                })
            },
        )
        .unary("Allocate", move |request: AllocateRequest| {
            let db = crate::db::Connection::open_at(&observed_db).unwrap();
            let row = crate::db::get_sandbox(&db, &request.sandbox_id)
                .unwrap()
                .unwrap();
            assert_eq!(row.state, SandboxStatus::from(SandboxState::Restoring));
            assert_eq!(row.execution_metadata, Some(expected_consumer.clone()));
            observed_allocations.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(AllocateResponse {
                sandbox_uid: 1,
                ..Default::default()
            })
        })
        .unary(
            "Release",
            |_: ReleaseRequest| Ok(ReleaseResponse::default()),
        )
        .serve();
    let service = SandboxManagerService::new_with_options(
        conn,
        SandboxManagerServiceOptions {
            node_manager: node.connector(),
            create_cache_dir: Some(cache),
            ..SandboxManagerServiceOptions::for_test()
        },
    );
    for attempt in 1..=2 {
        let row = service.lookup_sandbox(&id.to_string()).unwrap();
        assert_eq!(row.state, SandboxStatus::from(SandboxState::Suspended));
        let error = tokio::time::timeout(
            Duration::from_secs(20),
            service.start_from_checkpoint(StartFromCheckpointLaunch {
                vcpu: None,
                memory_mib: None,
                cold_boot_target_environment: None,
                activation_auto_lifecycle: None,
                operation_activation_attempt_id: None,
                sandbox: &row,
                blocking: false,
                netns_path: None,
                target_state: SandboxState::Started,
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
        .unwrap()
        .unwrap_err();
        assert!(error.message().contains("invalid sandbox uid"), "{error}");
        assert_eq!(
            allocations.load(std::sync::atomic::Ordering::SeqCst),
            attempt
        );
        assert_eq!(
            service
                .lookup_sandbox(&id.to_string())
                .unwrap()
                .execution_metadata,
            Some(consumer.clone())
        );
        assert_eq!(
            std::fs::read(snapshot.join("runtime.json")).unwrap(),
            checkpoint
        );
    }
    service.shutdown_token.cancel();
    service.task_tracker.close();
    tokio::time::timeout(Duration::from_secs(20), service.task_tracker.wait())
        .await
        .unwrap();
}

/// A runtime upgrade's fence refuses a concurrent resume at the activation
/// claim: the restore answers with a retryable error before it saves a
/// consumer, allocates a slot or prepares any file.
#[tokio::test]
async fn a_runtime_upgrade_fence_refuses_a_concurrent_restore_before_allocation() {
    use crate::node_manager_transport::fake::FakeNodeManager;
    use pplx_space_artifact_model::SandboxArtifactMetadata;
    use pplx_space_content_digest::ContentHash;
    use pplx_space_cpu_arch::Arch;
    use pplx_space_execution_spec::{RuntimeKind, SnapshotExecutionMetadata};
    use pplx_space_node_mgr_client::proto::{
        AllocateResponse, ExecutionEnvironmentSelection, NetworkPoolStatusResponse,
        ResolveExecutionEnvironmentRequest, ResolveExecutionEnvironmentResponse,
    };
    use pplx_space_sandbox_model::SandboxRuntimeLabel;
    if !crate::service::tests::enter_route_test_process(&[
        ("EPPO_SDK_KEY", None),
        ("SPACE_FLAGD_ENABLED", None),
    ]) {
        return;
    }
    let compiled =
        pplx_space_node_runtime_core::catalog::CompiledEnvironment::for_architecture(Arch::X86_64)
            .unwrap();
    let producer_definition = compiled[0].definition().clone();
    let producer = producer_definition.execution_requirements().unwrap();
    let target = compiled[1].definition().reference();
    let directory = tempfile::tempdir().unwrap();
    let cache = directory.path().join("cache");
    let db_path = directory.path().join("sandbox.sqlite");
    crate::db::create_test_schema_on_disk(&db_path);
    let conn = crate::db::Connection::open_at(&db_path).unwrap();
    let id = SandboxId::new();
    let template_hash: ContentHash = format!("sha256:{}", "ab".repeat(32)).parse().unwrap();
    crate::db::insert_sandbox(
        &conn,
        crate::db::InsertSandboxParams {
            guest_image: Default::default(),
            id: &id.to_string(),
            uuid8: &SandboxRuntimeLabel::from_sandbox_id(id),
            state: SandboxState::Suspended.into(),
            template: "active-template",
            template_hash: Some(&template_hash.to_string()),
            user: &SandboxOwner::parse("user").unwrap(),
            runtime: RuntimeKind::Firecracker.alias(),
            snapshots_enabled: false,
            rootfs_size_mb: Some(2048),
            disk_io_limits: Default::default(),
            // A pool member skips the effective network policy lookup.
            pool_template: Some("pool-template"),
            volume_encryption: false,
            process_env: &Default::default(),
            auto_lifecycle: &AutoLifecyclePolicy::disabled(),
            network_policy_override: None,
            network_policy_generation: 0,
            network_policy_authority: crate::db::PolicyAuthority::Cluster,
            auto_lifecycle_authority: crate::db::PolicyAuthority::Cluster,
        },
    )
    .unwrap();
    crate::db::upsert_sandbox_execution_metadata(&conn, &id.to_string(), &producer).unwrap();
    let operation_id = crate::db::test_fixtures::fence_runtime_upgrade(
        &conn,
        &id.to_string(),
        target,
        crate::db::RuntimeUpgradeTargetState::Started,
        None,
    )
    .operation_id;
    let instance = cache.join(id.to_string()).join("instance");
    let snapshot = cache.join(id.to_string()).join("snapshot");
    std::fs::create_dir_all(&instance).unwrap();
    std::fs::create_dir_all(&snapshot).unwrap();
    std::fs::write(instance.join("rootfs.ext4"), []).unwrap();
    let metadata = SandboxArtifactMetadata::new(
        id,
        producer.clone(),
        "active-template".parse().unwrap(),
        Some(template_hash),
    );
    std::fs::write(
        instance.parent().unwrap().join("metadata.json"),
        serde_json::to_vec(&metadata).unwrap(),
    )
    .unwrap();
    std::fs::write(
        snapshot.join("runtime.json"),
        serde_json::to_vec(&SnapshotExecutionMetadata::new(producer.clone()).unwrap()).unwrap(),
    )
    .unwrap();
    let allocations = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let observed_allocations = allocations.clone();
    let selected = producer.clone();
    let node = FakeNodeManager::default()
        .unary("GetNetworkPoolStatus", |_: NetworkPoolStatusRequest| {
            Ok(NetworkPoolStatusResponse {
                sandbox_cgroup_memory_mib: 4096,
                sandbox_guest_memory_max_mib: 3968,
                sandbox_memory_headroom_mib: 128,
                ..Default::default()
            })
        })
        .unary(
            "ResolveExecutionEnvironment",
            move |_: ResolveExecutionEnvironmentRequest| {
                Ok(ResolveExecutionEnvironmentResponse {
                    accepted_selection: ExecutionEnvironmentSelection::Restore as i32,
                    definition: Some((&producer_definition).into()),
                    execution: Some((&selected).into()),
                })
            },
        )
        .unary("Allocate", move |_: AllocateRequest| {
            observed_allocations.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(AllocateResponse::default())
        })
        .serve();
    let service = SandboxManagerService::new_with_options(
        conn,
        SandboxManagerServiceOptions {
            node_manager: node.connector(),
            create_cache_dir: Some(cache),
            ..SandboxManagerServiceOptions::for_test()
        },
    );
    let row = service.lookup_sandbox(&id.to_string()).unwrap();

    let error = tokio::time::timeout(
        Duration::from_secs(20),
        service.start_from_checkpoint(StartFromCheckpointLaunch {
            vcpu: None,
            memory_mib: None,
            cold_boot_target_environment: None,
            activation_auto_lifecycle: None,
            operation_activation_attempt_id: None,
            sandbox: &row,
            blocking: false,
            netns_path: None,
            target_state: SandboxState::Started,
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
    .unwrap()
    .unwrap_err();

    assert_eq!(error.code(), tonic::Code::Unavailable, "{error}");
    assert!(
        error.message().contains(&operation_id.to_string()),
        "{error}"
    );
    assert_eq!(allocations.load(std::sync::atomic::Ordering::SeqCst), 0);
    let after = service.lookup_sandbox(&id.to_string()).unwrap();
    assert_eq!(after.state, SandboxStatus::from(SandboxState::Suspended));
    assert_eq!(after.execution_metadata, Some(producer));
    assert_eq!(after.cleanup_completion, None);
    service.shutdown_token.cancel();
    service.task_tracker.close();
    tokio::time::timeout(Duration::from_secs(20), service.task_tracker.wait())
        .await
        .unwrap();
}

#[test]
fn restore_guest_memory_uses_capture_shape_or_legacy_payload_and_rejects_conflict() {
    use pplx_space_byte_size::MemorySize;
    for (captured, file, expected) in [
        (None, None, Ok(None)),
        (None, Some(2048), Ok(Some(2048))),
        (Some(4096), None, Ok(Some(4096))),
        (Some(4096), Some(4096), Ok(Some(4096))),
        (Some(4096), Some(2048), Err(tonic::Code::FailedPrecondition)),
    ] {
        let captured = captured.map(|mib| MemorySize::mib(mib).unwrap());
        assert_eq!(
            super::restored_guest_memory_mib(captured, file).map_err(|e| e.code()),
            expected
        );
    }
}

/// What the node's activation seal says when a restore asks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Seal {
    Unsealed,
    Sealed,
    /// The service's startup read of the seal row failed.
    Unreadable,
}

/// A suspended pool member whose restore source is its registered local
/// suspend snapshot. The snapshot's artifact was last touched at the epoch,
/// so a touch shows whichever second it lands in.
struct SuspendedLocalSnapshot {
    id: String,
    local_artifact_id: String,
    definition: pplx_space_execution_common::environment::EnvironmentDefinition,
    producer: pplx_space_execution_spec::ExecutionMetadata,
}

/// Inserts a [`SuspendedLocalSnapshot`] and writes the files its restore
/// reads under `cache`.
fn suspended_local_snapshot(
    conn: &crate::db::Connection,
    cache: &std::path::Path,
) -> SuspendedLocalSnapshot {
    use pplx_space_artifact_model::SandboxArtifactMetadata;
    use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
    use pplx_space_content_digest::ContentHash;
    use pplx_space_cpu_arch::Arch;
    use pplx_space_execution_spec::{RuntimeKind, SnapshotExecutionMetadata};
    use pplx_space_sandbox_model::SandboxRuntimeLabel;

    let compiled =
        pplx_space_node_runtime_core::catalog::CompiledEnvironment::for_architecture(Arch::X86_64)
            .unwrap();
    let definition = compiled[0].definition().clone();
    let producer = definition.execution_requirements().unwrap();
    let sandbox_id = SandboxId::new();
    let id = sandbox_id.to_string();
    let template_hash: ContentHash = format!("sha256:{}", "ab".repeat(32)).parse().unwrap();
    crate::db::insert_sandbox(
        conn,
        crate::db::InsertSandboxParams {
            id: &id,
            uuid8: &SandboxRuntimeLabel::from_sandbox_id(sandbox_id),
            state: SandboxState::Suspended.into(),
            template: "active-template",
            template_hash: Some(&template_hash.to_string()),
            user: &SandboxOwner::parse("user").unwrap(),
            runtime: RuntimeKind::Firecracker.alias(),
            guest_image: Default::default(),
            snapshots_enabled: false,
            rootfs_size_mb: Some(2048),
            disk_io_limits: Default::default(),
            // A pool member skips the effective network policy lookup.
            pool_template: Some("pool-template"),
            volume_encryption: false,
            process_env: &Default::default(),
            auto_lifecycle: &AutoLifecyclePolicy::disabled(),
            network_policy_override: None,
            network_policy_generation: 0,
            network_policy_authority: crate::db::PolicyAuthority::Cluster,
            auto_lifecycle_authority: crate::db::PolicyAuthority::Cluster,
        },
    )
    .unwrap();
    crate::db::upsert_sandbox_execution_metadata(conn, &id, &producer).unwrap();
    let local_artifact_id =
        crate::service::tests::service_tests::register_full_suspend_artifact(conn, &id).to_string();
    crate::db::test_fixtures::aged::local_artifact_idle_since_epoch(conn, &local_artifact_id);
    let instance = cache.join(&id).join("instance");
    let snapshot = cache.join(&id).join("snapshot");
    std::fs::create_dir_all(&instance).unwrap();
    std::fs::create_dir_all(&snapshot).unwrap();
    std::fs::write(instance.join("rootfs.ext4"), []).unwrap();
    std::fs::write(
        instance.parent().unwrap().join("metadata.json"),
        serde_json::to_vec(&SandboxArtifactMetadata::new(
            sandbox_id,
            producer.clone(),
            "active-template".parse().unwrap(),
            Some(template_hash),
        ))
        .unwrap(),
    )
    .unwrap();
    std::fs::write(
        snapshot.join("runtime.json"),
        serde_json::to_vec(&SnapshotExecutionMetadata::new(producer.clone()).unwrap()).unwrap(),
    )
    .unwrap();
    std::fs::write(snapshot.join("vmstate"), b"vmstate").unwrap();
    std::fs::write(snapshot.join("memory"), b"memory").unwrap();
    SuspendedLocalSnapshot {
        id,
        local_artifact_id,
        definition,
        producer,
    }
}

/// A node-manager that answers a restore of `snapshot` up to its VM launch,
/// counting the network allocations it makes in `allocations`.
fn restore_node_manager(
    snapshot: &SuspendedLocalSnapshot,
    allocations: &Arc<std::sync::atomic::AtomicUsize>,
) -> crate::node_manager_transport::fake::FakeNodeManager {
    use pplx_space_node_mgr_client::proto::{
        AllocateRequest, AllocateResponse, ExecutionEnvironmentSelection, NetworkPoolStatusRequest,
        NetworkPoolStatusResponse, PrepareSandboxResponse, ResolveExecutionEnvironmentRequest,
        ResolveExecutionEnvironmentResponse,
    };

    let definition = snapshot.definition.clone();
    let selected = snapshot.producer.clone();
    let allocations = Arc::clone(allocations);
    crate::node_manager_transport::fake::FakeNodeManager::default()
        .unary("GetNetworkPoolStatus", |_: NetworkPoolStatusRequest| {
            Ok(NetworkPoolStatusResponse {
                sandbox_cgroup_memory_mib: 4096,
                sandbox_guest_memory_max_mib: 3968,
                sandbox_memory_headroom_mib: 128,
                ..Default::default()
            })
        })
        .unary(
            "ResolveExecutionEnvironment",
            move |_: ResolveExecutionEnvironmentRequest| {
                Ok(ResolveExecutionEnvironmentResponse {
                    accepted_selection: ExecutionEnvironmentSelection::Restore as i32,
                    definition: Some((&definition).into()),
                    execution: Some((&selected).into()),
                })
            },
        )
        .unary("Allocate", move |_: AllocateRequest| {
            allocations.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(AllocateResponse {
                sandbox_uid: 10_000,
                ..Default::default()
            })
        })
        .unary("PrepareSandbox", |request: PrepareSandboxRequest| {
            Ok(PrepareSandboxResponse {
                resolved_execution: request.requested_execution,
                ..Default::default()
            })
        })
}

/// The snapshot artifact's state and the second it was last touched.
fn local_artifact_state_and_touch(
    service: &SandboxManagerService,
    snapshot: &SuspendedLocalSnapshot,
) -> (String, i64) {
    let db = service.db.lock().unwrap();
    let (_, state) =
        crate::db::local_artifact_leases::artifact_path_and_state(&db, &snapshot.local_artifact_id)
            .unwrap()
            .unwrap();
    let (_, last_touched_at, _, _) = crate::db::local_artifact_leases::gc_checkout_evidence(
        &db,
        &snapshot.local_artifact_id,
        &snapshot.id,
    )
    .unwrap()
    .unwrap();
    (state, last_touched_at.get())
}

/// A restore of a suspended sandbox from its local snapshot passes the VM
/// launch-time admission as a restore activation before it asks node-manager
/// to launch Firecracker. Node-manager refuses the launch, so the restore
/// stops there. While the node refuses activations, sealed or with a seal
/// row its startup couldn't read, the restore is refused before its claim:
/// it requests no admission, allocates no network, begins no cleanup
/// episode and leaves every row as it was, and node-manager is never asked
/// to launch. Refused before the VM launch, the restore read no snapshot
/// state, so its artifact is `ready` again and still idle from the epoch.
#[rstest::rstest]
#[tokio::test]
async fn suspend_restore_is_admitted_before_the_vm_launches(
    #[values(Seal::Unsealed, Seal::Sealed, Seal::Unreadable)] seal: Seal,
) {
    use crate::service::start_support::{ActivationAdmissionKind, REQUESTED_VM_ACTIVATIONS};
    use pplx_space_node_mgr_client::proto::LaunchSandboxResponse;

    let directory = tempfile::tempdir().unwrap();
    let cache = directory.path().join("cache");
    let conn = crate::db::test_conn();
    let snapshot = suspended_local_snapshot(&conn, &cache);
    let id = snapshot.id.clone();
    if seal == Seal::Unreadable {
        conn.execute_batch("ALTER TABLE activation_seal RENAME TO activation_seal_hidden")
            .unwrap();
    }
    let allocations = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let admitted = Arc::new(std::sync::Mutex::new(Vec::new()));
    let admitted_at_launch = Arc::new(std::sync::Mutex::new(None));
    let in_flight_at_launch = Arc::new(std::sync::Mutex::new(None));
    let seal_slot = Arc::new(std::sync::Mutex::new(
        None::<Arc<crate::activation_seal::ActivationSeal>>,
    ));
    let node = restore_node_manager(&snapshot, &allocations)
        .unary("LaunchSandbox", {
            let admitted = Arc::clone(&admitted);
            let admitted_at_launch = Arc::clone(&admitted_at_launch);
            let in_flight_at_launch = Arc::clone(&in_flight_at_launch);
            let seal_slot = Arc::clone(&seal_slot);
            move |_: LaunchSandboxRequest| -> Result<LaunchSandboxResponse, Status> {
                *admitted_at_launch.lock().unwrap() = Some(admitted.lock().unwrap().clone());
                let seal = seal_slot.lock().unwrap().clone().unwrap();
                *in_flight_at_launch.lock().unwrap() = Some(seal.status().in_flight);
                Err(Status::unavailable(
                    "firecracker launch refused by the test",
                ))
            }
        })
        .serve();
    let service = SandboxManagerService::new_with_options(
        conn,
        SandboxManagerServiceOptions {
            node_manager: node.connector(),
            create_cache_dir: Some(cache),
            ..SandboxManagerServiceOptions::for_test()
        },
    );

    *seal_slot.lock().unwrap() = Some(Arc::clone(&service.activation_seal));
    if seal == Seal::Sealed {
        service.activation_seal.seal(&service.db, 2).unwrap();
    }
    // The rows as the restore finds them, the seal's own row included.
    let before =
        crate::db::test_fixtures::state_write_fixtures::snapshot(&service.db.lock().unwrap());
    let result = tokio::time::timeout(
        Duration::from_secs(30),
        REQUESTED_VM_ACTIVATIONS.scope(
            Arc::clone(&admitted),
            service.start_sandbox_with_upgrade_authority(
                StartRequest {
                    sandbox_id: id.clone(),
                    checkpoint: Some("suspend".into()),
                    ..Default::default()
                },
                false,
                crate::service::activation_support::IdentityFreeDirectActivationAuthority::LocalProducer,
                crate::service::start::StartAdmission::default(),
            ),
        ),
    )
    .await
    .expect("the restore finishes within 30 seconds");

    let error = result.expect_err("node-manager refuses the launch");
    if seal != Seal::Unsealed {
        let (code, marker) = match seal {
            Seal::Sealed => (
                tonic::Code::FailedPrecondition,
                crate::activation_seal::ACTIVATIONS_SEALED_MARKER,
            ),
            _ => (
                tonic::Code::Unavailable,
                crate::activation_seal::ACTIVATION_SEAL_UNREADABLE_MARKER,
            ),
        };
        assert_eq!(error.code(), code, "{seal:?}: {error:?}");
        assert!(error.message().contains(marker), "{seal:?}: {error:?}");
        assert_eq!(
            *admitted_at_launch.lock().unwrap(),
            None,
            "{seal:?}: node-manager is never asked to launch the VM"
        );
        assert_eq!(
            *admitted.lock().unwrap(),
            Vec::new(),
            "{seal:?}: refused before it requests admission"
        );
        assert_eq!(
            allocations.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "{seal:?}: refused before the network allocation"
        );
        crate::db::test_fixtures::state_write_fixtures::assert_unchanged(
            &format!("{seal:?}"),
            &before,
            &service.db.lock().unwrap(),
        );
    } else {
        assert_eq!(
            *admitted_at_launch.lock().unwrap(),
            Some(vec![ActivationAdmissionKind::Restore]),
            "node-manager was asked to launch the VM only after it requested admission: {error}"
        );
        assert_eq!(
            *in_flight_at_launch.lock().unwrap(),
            Some(vec![id.clone()]),
            "the restore is in flight while it launches the VM"
        );
        assert_eq!(
            *admitted.lock().unwrap(),
            vec![ActivationAdmissionKind::Restore]
        );
    }
    assert_eq!(
        local_artifact_state_and_touch(&service, &snapshot),
        ("ready".to_owned(), 0),
        "{seal:?}: the restore returns its artifact untouched"
    );
    service.activation_seal.assert_quiesced();
    service.shutdown_token.cancel();
    service.task_tracker.close();
    tokio::time::timeout(Duration::from_secs(30), service.task_tracker.wait())
        .await
        .expect("service tasks stop within 30 seconds of shutdown");
}

/// A restore that succeeds used its local snapshot: it returns the snapshot's
/// artifact to `ready` and touches it, so the reaper's idle clock restarts.
/// A blocking restore to `Paused` waits for no guest, so node-manager
/// accepting each call is enough for it to succeed.
#[tokio::test]
async fn a_successful_restore_touches_its_local_snapshot_artifact() {
    use pplx_space_node_mgr_client::proto::{
        LaunchRequest, LaunchResponse, LaunchSandboxResponse, RestoreVmStateRequest,
        RestoreVmStateResponse,
    };
    use pplx_space_sbx_mgr_client::proto::WakeTargetState;

    let directory = tempfile::tempdir().unwrap();
    let cache = directory.path().join("cache");
    let conn = crate::db::test_conn();
    let snapshot = suspended_local_snapshot(&conn, &cache);
    let allocations = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let node = restore_node_manager(&snapshot, &allocations)
        .unary("LaunchSandbox", |_: LaunchSandboxRequest| {
            Ok(LaunchSandboxResponse {
                pid: 4242,
                ..Default::default()
            })
        })
        .unary("Launch", |_: LaunchRequest| {
            Ok(LaunchResponse {
                pid: 4243,
                ..Default::default()
            })
        })
        .unary("RestoreVmState", |_: RestoreVmStateRequest| {
            Ok(RestoreVmStateResponse {})
        })
        .serve();
    let service = SandboxManagerService::new_with_options(
        conn,
        SandboxManagerServiceOptions {
            node_manager: node.connector(),
            create_cache_dir: Some(cache),
            ..SandboxManagerServiceOptions::for_test()
        },
    );

    tokio::time::timeout(
        Duration::from_secs(30),
        service.start_sandbox_with_upgrade_authority(
            StartRequest {
                sandbox_id: snapshot.id.clone(),
                checkpoint: Some("suspend".into()),
                blocking: true,
                target_state: WakeTargetState::Paused as i32,
                ..Default::default()
            },
            false,
            crate::service::activation_support::IdentityFreeDirectActivationAuthority::LocalProducer,
            crate::service::start::StartAdmission::default(),
        ),
    )
    .await
    .expect("the restore finishes within 30 seconds")
    .expect("node-manager accepts every call of the restore");

    assert_eq!(
        service.lookup_sandbox(&snapshot.id).unwrap().state,
        SandboxStatus::from(SandboxState::Paused)
    );
    let (state, last_touched_at) = local_artifact_state_and_touch(&service, &snapshot);
    assert_eq!(state, "ready");
    assert_ne!(last_touched_at, 0, "the restore did not touch its artifact");
    service.shutdown_token.cancel();
    service.task_tracker.close();
    tokio::time::timeout(Duration::from_secs(30), service.task_tracker.wait())
        .await
        .expect("service tasks stop within 30 seconds of shutdown");
}

/// ColdBootRestore must call `Allocate` (which binds the attempt's execution
/// fence in node-manager) before `preserve_before_cold_boot` calls
/// `CreateBtrfsSnapshot` and before cold-boot `execution_metadata` is persisted
/// in SQLite, while still completing both before `PrepareSandbox` can touch
/// `instance/` or `metadata.json`.
#[tokio::test]
async fn cold_boot_restore_preserves_after_allocate_and_before_prepare() {
    use crate::node_manager_transport::fake::FakeNodeManager;
    use pplx_space_artifact_model::SandboxArtifactMetadata;
    use pplx_space_content_digest::ContentHash;
    use pplx_space_cpu_arch::Arch;
    use pplx_space_execution_spec::{RuntimeKind, SnapshotExecutionMetadata};
    use pplx_space_node_mgr_client::proto::{
        AllocateResponse, CreateBtrfsSnapshotRequest, CreateBtrfsSnapshotResponse,
        DeleteBtrfsSnapshotRequest, DeleteBtrfsSnapshotResponse, ExecutionEnvironmentSelection,
        ExecutionFence, NetworkPoolStatusResponse, PrepareSandboxRequest, PrepareSandboxResponse,
        ReleaseRequest, ReleaseResponse, ResolveExecutionEnvironmentRequest,
        ResolveExecutionEnvironmentResponse,
    };
    use pplx_space_sandbox_model::SandboxRuntimeLabel;
    use std::sync::Mutex;

    if !crate::service::tests::enter_route_test_process(&[
        ("EPPO_SDK_KEY", None),
        ("SPACE_FLAGD_ENABLED", None),
    ]) {
        return;
    }

    let compiled =
        pplx_space_node_runtime_core::catalog::CompiledEnvironment::for_architecture(Arch::X86_64)
            .unwrap();
    let producer_env = compiled
        .iter()
        .find(|e| !e.upgrade_targets().is_empty())
        .expect("compiled env with certified upgrade edge");
    let producer_definition = producer_env.definition().clone();
    let producer = producer_definition.execution_requirements().unwrap();
    let target_ref = producer_env.upgrade_targets()[0];
    let target_definition = compiled
        .iter()
        .find(|e| e.definition().reference() == target_ref)
        .expect("certified target env")
        .definition()
        .clone();
    let target = target_definition.execution_requirements().unwrap();

    let directory = tempfile::tempdir().unwrap();
    let cache = directory.path().join("cache");
    let db_path = directory.path().join("sandbox.sqlite");
    crate::db::create_test_schema_on_disk(&db_path);
    let conn = crate::db::Connection::open_at(&db_path).unwrap();
    let id = SandboxId::new();
    let template_hash: ContentHash = format!("sha256:{}", "cd".repeat(32)).parse().unwrap();
    crate::db::insert_sandbox(
        &conn,
        crate::db::InsertSandboxParams {
            guest_image: Default::default(),
            id: &id.to_string(),
            uuid8: &SandboxRuntimeLabel::from_sandbox_id(id),
            state: SandboxState::Suspended.into(),
            template: "cold-boot-template",
            template_hash: Some(&template_hash.to_string()),
            user: &SandboxOwner::parse("user").unwrap(),
            runtime: RuntimeKind::Firecracker.alias(),
            snapshots_enabled: false,
            rootfs_size_mb: Some(2048),
            disk_io_limits: Default::default(),
            pool_template: Some("pool-template"),
            volume_encryption: false,
            process_env: &Default::default(),
            auto_lifecycle: &AutoLifecyclePolicy::disabled(),
            network_policy_override: None,
            network_policy_generation: 0,
            network_policy_authority: crate::db::PolicyAuthority::Cluster,
            auto_lifecycle_authority: crate::db::PolicyAuthority::Cluster,
        },
    )
    .unwrap();
    crate::db::upsert_sandbox_execution_metadata(&conn, &id.to_string(), &producer).unwrap();

    let sandbox_dir = cache.join(id.to_string());
    let instance = sandbox_dir.join("instance");
    let snapshot = sandbox_dir.join("snapshot");
    std::fs::create_dir_all(&instance).unwrap();
    std::fs::create_dir_all(&snapshot).unwrap();
    std::fs::write(instance.join("rootfs.ext4"), []).unwrap();
    let metadata = SandboxArtifactMetadata::new(
        id,
        producer.clone(),
        "cold-boot-template".parse().unwrap(),
        Some(template_hash),
    );
    std::fs::write(
        sandbox_dir.join("metadata.json"),
        serde_json::to_vec(&metadata).unwrap(),
    )
    .unwrap();
    std::fs::write(
        snapshot.join("runtime.json"),
        serde_json::to_vec(&SnapshotExecutionMetadata::new(producer.clone()).unwrap()).unwrap(),
    )
    .unwrap();

    let order: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
    let bound_fence: Arc<Mutex<Option<ExecutionFence>>> = Arc::new(Mutex::new(None));
    let db_exec_at_snapshot: Arc<Mutex<Option<pplx_space_execution_spec::ExecutionMetadata>>> =
        Arc::new(Mutex::new(None));
    let db_exec_at_prepare: Arc<Mutex<Option<pplx_space_execution_spec::ExecutionMetadata>>> =
        Arc::new(Mutex::new(None));

    let order_alloc = order.clone();
    let fence_alloc = bound_fence.clone();
    let order_snap = order.clone();
    let fence_snap = bound_fence.clone();
    let db_path_snap = db_path.clone();
    let id_snap = id.to_string();
    let exec_snap = db_exec_at_snapshot.clone();
    let order_prep = order.clone();
    let db_path_prep = db_path.clone();
    let id_prep = id.to_string();
    let exec_prep = db_exec_at_prepare.clone();
    let target_for_resolve = target.clone();
    let target_def_for_resolve = target_definition.clone();

    let node = FakeNodeManager::default()
        .unary("GetNetworkPoolStatus", |_: NetworkPoolStatusRequest| {
            Ok(NetworkPoolStatusResponse {
                sandbox_cgroup_memory_mib: 4096,
                sandbox_guest_memory_max_mib: 3968,
                sandbox_memory_headroom_mib: 128,
                ..Default::default()
            })
        })
        .unary(
            "ResolveExecutionEnvironment",
            move |_: ResolveExecutionEnvironmentRequest| {
                Ok(ResolveExecutionEnvironmentResponse {
                    accepted_selection: ExecutionEnvironmentSelection::ColdBoot as i32,
                    definition: Some((&target_def_for_resolve).into()),
                    execution: Some((&target_for_resolve).into()),
                })
            },
        )
        .unary("Allocate", move |req: AllocateRequest| {
            order_alloc.lock().unwrap().push("Allocate");
            *fence_alloc.lock().unwrap() = req.execution_fence;
            Ok(AllocateResponse {
                sandbox_uid: 10001,
                slot: 1,
                slot_label: "00000001".to_string(),
                guest_mac: "02:00:00:00:00:01".to_string(),
                tap_device: "tap0".to_string(),
                ..Default::default()
            })
        })
        .unary(
            "DeleteBtrfsSnapshot",
            |_: DeleteBtrfsSnapshotRequest| -> Result<DeleteBtrfsSnapshotResponse, tonic::Status> {
                Err(tonic::Status::not_found("no prior preserved snapshot"))
            },
        )
        .unary(
            "CreateBtrfsSnapshot",
            move |req: CreateBtrfsSnapshotRequest| {
                // Mirror node-manager snapshots.rs:1053: reject if Allocate has
                // not bound this attempt's execution fence yet.
                let bound = fence_snap.lock().unwrap().clone();
                if bound.is_none() || bound != req.execution_fence {
                    return Err(tonic::Status::failed_precondition(
                        "sandbox execution identity is missing or superseded",
                    ));
                }
                order_snap.lock().unwrap().push("CreateBtrfsSnapshot");
                let c = crate::db::Connection::open_at(&db_path_snap).unwrap();
                *exec_snap.lock().unwrap() = crate::db::get_sandbox(&c, &id_snap)
                    .unwrap()
                    .and_then(|r| r.execution_metadata);
                Ok(CreateBtrfsSnapshotResponse::default())
            },
        )
        .unary(
            "PrepareSandbox",
            move |_: PrepareSandboxRequest| -> Result<PrepareSandboxResponse, tonic::Status> {
                order_prep.lock().unwrap().push("PrepareSandbox");
                let c = crate::db::Connection::open_at(&db_path_prep).unwrap();
                *exec_prep.lock().unwrap() = crate::db::get_sandbox(&c, &id_prep)
                    .unwrap()
                    .and_then(|r| r.execution_metadata);
                Err(tonic::Status::aborted("stop-after-prepare"))
            },
        )
        .unary(
            "Release",
            |_: ReleaseRequest| Ok(ReleaseResponse::default()),
        )
        .serve();

    let service = SandboxManagerService::new_with_options(
        conn,
        SandboxManagerServiceOptions {
            node_manager: node.connector(),
            create_cache_dir: Some(cache.clone()),
            ..SandboxManagerServiceOptions::for_test()
        },
    );
    service
        .local_artifacts
        .adopt_suspended(
            &id.to_string(),
            pplx_space_snapshot_model::LocalArtifactId::new(),
            "/tmp/snapshot",
        )
        .unwrap();
    let row = service.lookup_sandbox(&id.to_string()).unwrap();

    let error = tokio::time::timeout(
        Duration::from_secs(20),
        service.start_from_checkpoint(StartFromCheckpointLaunch {
            vcpu: Some(2),
            memory_mib: Some(512),
            cold_boot_target_environment: Some(target_ref),
            activation_auto_lifecycle: None,
            operation_activation_attempt_id: None,
            sandbox: &row,
            blocking: false,
            netns_path: None,
            target_state: SandboxState::Started,
            execution_generation: None,
            space_api_route_identity: Default::default(),
            route_identity_provenance:
                crate::auto_lifecycle_delete_receipts::RouteIdentityProvenance::Unfenced,
            open_activation_claim_eligible: false,
            restored_snapshot: RestoredSnapshotProvenance {
                local_artifact_id: Some(
                    pplx_space_snapshot_model::LocalArtifactId::new().to_string(),
                ),
                ..RestoredSnapshotProvenance::default()
            },
            expected_node_execution: None,
        }),
    )
    .await
    .unwrap()
    .unwrap_err();

    assert!(
        error.message().contains("stop-after-prepare"),
        "expected prepare sentinel error, got {error}"
    );
    assert_eq!(
        *order.lock().unwrap(),
        vec!["Allocate", "CreateBtrfsSnapshot", "PrepareSandbox"]
    );
    assert_eq!(
        *db_exec_at_snapshot.lock().unwrap(),
        Some(producer),
        "SQLite execution_metadata must still hold producer during CreateBtrfsSnapshot"
    );
    assert_eq!(
        *db_exec_at_prepare.lock().unwrap(),
        Some(target),
        "SQLite execution_metadata must hold target before PrepareSandbox"
    );
    assert!(sandbox_dir.join(".cold-boot-restore-armed.json").exists());
    assert!(
        sandbox_dir
            .join(".cold-boot-restore-metadata.json")
            .exists()
    );

    service.shutdown_token.cancel();
    service.task_tracker.close();
    tokio::time::timeout(Duration::from_secs(20), service.task_tracker.wait())
        .await
        .unwrap();
}
