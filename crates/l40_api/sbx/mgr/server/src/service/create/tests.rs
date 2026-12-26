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
    if !crate::service::tests::enter_route_test_process(&[("SPACE_FLAGD_ENABLED", None)]) {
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
    if !crate::service::tests::enter_route_test_process(&[("SPACE_FLAGD_ENABLED", None)]) {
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
pub(in crate::service) struct SuspendedLocalSnapshot {
    pub(in crate::service) id: String,
    local_artifact_id: String,
    definition: pplx_space_execution_common::environment::EnvironmentDefinition,
    pub(in crate::service) producer: pplx_space_execution_spec::ExecutionMetadata,
}

/// Inserts a [`SuspendedLocalSnapshot`] and writes the files its restore
/// reads under `cache`.
pub(in crate::service) fn suspended_local_snapshot(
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
pub(in crate::service) fn restore_node_manager(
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

/// What a restore asked the node manager to change.
#[derive(Default)]
struct RestoreAsks {
    allocations: Arc<std::sync::atomic::AtomicUsize>,
    /// The `metadata.json` of each `PrepareSandbox`.
    prepared: Arc<std::sync::Mutex<Vec<String>>>,
    /// The slot count of each `LaunchSandbox`.
    launched: Arc<std::sync::Mutex<Vec<u32>>>,
}

/// A node manager that records what a restore of `snapshot` asks of it and
/// refuses the VM launch, so the restore stops there.
fn node_manager_recording_a_restore(
    snapshot: &SuspendedLocalSnapshot,
    asks: &RestoreAsks,
) -> crate::node_manager_transport::fake::ServedNodeManager {
    use pplx_space_node_mgr_client::proto::{LaunchSandboxResponse, PrepareSandboxResponse};

    restore_node_manager(snapshot, &asks.allocations)
        .unary("PrepareSandbox", {
            let prepared = Arc::clone(&asks.prepared);
            move |request: PrepareSandboxRequest| {
                prepared.lock().unwrap().push(request.metadata_json);
                Ok(PrepareSandboxResponse {
                    resolved_execution: request.requested_execution,
                    ..Default::default()
                })
            }
        })
        .unary("LaunchSandbox", {
            let launched = Arc::clone(&asks.launched);
            move |request: LaunchSandboxRequest| -> Result<LaunchSandboxResponse, Status> {
                launched.lock().unwrap().push(request.empty_disk_slots);
                Err(Status::unavailable(
                    "firecracker launch refused by the test",
                ))
            }
        })
        .serve()
}

/// Writes `execution` as the snapshot's `runtime.json`. The slot count goes in
/// as plain JSON, so a test can record a count the type refuses.
fn write_snapshot_sidecar(
    cache: &std::path::Path,
    snapshot: &SuspendedLocalSnapshot,
    execution: &pplx_space_execution_spec::ExecutionMetadata,
    empty_disk_slots: Option<u64>,
) {
    let mut sidecar = serde_json::to_value(
        pplx_space_execution_spec::SnapshotExecutionMetadata::new(execution.clone()).unwrap(),
    )
    .unwrap();
    if let Some(count) = empty_disk_slots {
        sidecar["empty_disk_slots"] = count.into();
    }
    std::fs::write(
        cache
            .join(&snapshot.id)
            .join("snapshot")
            .join("runtime.json"),
        serde_json::to_vec(&sidecar).unwrap(),
    )
    .unwrap();
}

/// Restores `id` from its suspend snapshot and returns why the restore failed.
async fn failed_suspend_restore(service: &SandboxManagerService, id: &str) -> Status {
    tokio::time::timeout(
        Duration::from_secs(30),
        service.start_sandbox_with_upgrade_authority(
            StartRequest {
                sandbox_id: id.to_owned(),
                checkpoint: Some("suspend".into()),
                ..Default::default()
            },
            false,
            crate::service::activation_support::IdentityFreeDirectActivationAuthority::LocalProducer,
            crate::service::start::StartAdmission::default(),
        ),
    )
    .await
    .expect("the restore finishes within 30 seconds")
    .expect_err("the restore fails")
}

async fn stop_service_tasks(service: &SandboxManagerService) {
    service.shutdown_token.cancel();
    service.task_tracker.close();
    tokio::time::timeout(Duration::from_secs(30), service.task_tracker.wait())
        .await
        .expect("service tasks stop within 30 seconds of shutdown");
}

/// A restore boots the empty disk slots its snapshot recorded: the saved VM
/// state names those drives, so the node must create their files whatever a
/// cold boot would take now. The same count goes into the sandbox's metadata,
/// so the next snapshot records it again. A snapshot without a count boots
/// no slot and writes the metadata it wrote before the count existed.
///
/// The node prepares the sandbox and then refuses the launch, which is a
/// failure between the two calls that carry the count: the snapshot is
/// whole and free for the next restore.
#[rstest::rstest]
#[case::a_snapshot_without_a_count(None, 0)]
#[case::a_snapshot_of_a_vm_with_three_slots(Some(3), 3)]
#[tokio::test]
async fn a_restore_boots_the_empty_disk_slots_its_snapshot_recorded(
    #[case] recorded: Option<u64>,
    #[case] booted: u8,
) {
    let directory = tempfile::tempdir().unwrap();
    let cache = directory.path().join("cache");
    let conn = crate::db::test_conn();
    let snapshot = suspended_local_snapshot(&conn, &cache);
    write_snapshot_sidecar(&cache, &snapshot, &snapshot.producer, recorded);
    let asks = RestoreAsks::default();
    // The count of an earlier VM of the sandbox, which the restore replaces.
    crate::db::set_launched_empty_disk_slots(&conn, &snapshot.id, 5u8.try_into().unwrap()).unwrap();
    let node = node_manager_recording_a_restore(&snapshot, &asks);
    let service = SandboxManagerService::new_with_options(
        conn,
        SandboxManagerServiceOptions {
            node_manager: node.connector(),
            create_cache_dir: Some(cache),
            ..SandboxManagerServiceOptions::for_test()
        },
    );

    let error = failed_suspend_restore(&service, &snapshot.id).await;

    // Written before the launch the node refuses.
    assert_eq!(
        crate::db::launched_empty_disk_slots(&service.db_conn().unwrap(), &snapshot.id).unwrap(),
        Some(booted.try_into().unwrap()),
    );

    assert_eq!(
        *asks.launched.lock().unwrap(),
        vec![u32::from(booted)],
        "{error:?}"
    );
    let prepared = asks.prepared.lock().unwrap().clone();
    assert_eq!(prepared.len(), 1, "{prepared:?}");
    let metadata: pplx_space_artifact_model::SandboxArtifactMetadata =
        serde_json::from_str(&prepared[0]).unwrap();
    assert_eq!(metadata.empty_disk_slots.count(), booted);
    assert_eq!(
        prepared[0].contains("empty_disk_slots"),
        booted != 0,
        "{prepared:?}"
    );
    assert_eq!(
        local_artifact_state_and_touch(&service, &snapshot),
        ("ready".to_owned(), 0),
        "the failed restore returns its artifact untouched"
    );
    stop_service_tasks(&service).await;
}

/// A restore refuses a slot count it cannot boot before it changes anything:
/// more slots than the maximum, or any slot for a runtime that boots none.
/// It allocates no network, prepares and launches nothing on the node, leaves
/// every row as it was and returns the snapshot's artifact untouched. The
/// last case holds the runtime and drops the count: that snapshot is refused
/// for its runtime alone, so the refusal of the case before it is the count's.
#[rstest::rstest]
#[case::more_slots_than_the_maximum(false, Some(9), "empty disk slots exceed the maximum")]
#[case::a_slot_for_a_runtime_that_boots_none(true, Some(1), "for a runtime that boots none")]
#[case::that_runtime_without_a_count(true, None, "differs from the sandbox binding")]
#[tokio::test]
async fn a_restore_refuses_empty_disk_slots_it_cannot_boot_before_it_changes_anything(
    #[case] cloud_hypervisor: bool,
    #[case] recorded: Option<u64>,
    #[case] names: &str,
) {
    use pplx_space_execution_spec::RuntimeKind;

    let directory = tempfile::tempdir().unwrap();
    let cache = directory.path().join("cache");
    let conn = crate::db::test_conn();
    let snapshot = suspended_local_snapshot(&conn, &cache);
    let execution = if cloud_hypervisor {
        pplx_space_node_runtime_core::catalog::CompiledEnvironment::for_architecture(
            pplx_space_cpu_arch::Arch::X86_64,
        )
        .unwrap()
        .iter()
        .filter_map(|entry| entry.definition().execution_requirements().ok())
        .find(|execution| execution.runtime().kind == RuntimeKind::CloudHypervisor)
        .expect("the catalog has a Cloud Hypervisor environment")
    } else {
        snapshot.producer.clone()
    };
    write_snapshot_sidecar(&cache, &snapshot, &execution, recorded);
    let asks = RestoreAsks::default();
    let node = node_manager_recording_a_restore(&snapshot, &asks);
    let service = SandboxManagerService::new_with_options(
        conn,
        SandboxManagerServiceOptions {
            node_manager: node.connector(),
            create_cache_dir: Some(cache),
            ..SandboxManagerServiceOptions::for_test()
        },
    );
    let before =
        crate::db::test_fixtures::state_write_fixtures::snapshot(&service.db.lock().unwrap());

    let error = failed_suspend_restore(&service, &snapshot.id).await;

    assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error:?}");
    assert!(error.message().contains(names), "{error:?}");
    assert_eq!(
        asks.allocations.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "refused before the network allocation"
    );
    assert_eq!(*asks.prepared.lock().unwrap(), Vec::<String>::new());
    assert_eq!(*asks.launched.lock().unwrap(), Vec::<u32>::new());
    crate::db::test_fixtures::state_write_fixtures::assert_unchanged(
        names,
        &before,
        &service.db.lock().unwrap(),
    );
    assert_eq!(
        local_artifact_state_and_touch(&service, &snapshot),
        ("ready".to_owned(), 0),
        "the restore returns its artifact untouched"
    );
    stop_service_tasks(&service).await;
}

/// The load of a restore says how many empty disk slots the VM has. It says 0
/// only where this node gives none either, and else leaves the count out.
#[rstest::rstest]
#[case::none_anywhere(None, 0, Some(0))]
#[case::none_in_the_snapshot_on_a_node_with_slots(None, 2, None)]
#[case::a_snapshot_with_slots(Some(3), 0, Some(3))]
#[tokio::test]
async fn a_restore_tells_the_load_its_empty_disk_slots(
    #[case] recorded: Option<u64>,
    #[case] setting: u8,
    #[case] told: Option<u32>,
) {
    use pplx_space_node_mgr_client::proto::{
        LaunchRequest, LaunchResponse, LaunchSandboxResponse, RestoreVmStateRequest,
        RestoreVmStateResponse,
    };
    use pplx_space_sbx_mgr_client::proto::WakeTargetState;

    let directory = tempfile::tempdir().unwrap();
    let cache = directory.path().join("cache");
    let conn = crate::db::test_conn();
    let snapshot = suspended_local_snapshot(&conn, &cache);
    write_snapshot_sidecar(&cache, &snapshot, &snapshot.producer, recorded);
    let allocations = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let loads = Arc::new(std::sync::Mutex::new(Vec::new()));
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
        .unary("RestoreVmState", {
            let loads = Arc::clone(&loads);
            move |request: RestoreVmStateRequest| {
                loads.lock().unwrap().push(request.empty_disk_slots);
                Ok(RestoreVmStateResponse {})
            }
        })
        .serve();
    let options = SandboxManagerServiceOptions {
        node_manager: node.connector(),
        create_cache_dir: Some(cache),
        ..SandboxManagerServiceOptions::for_test()
    };
    // Where there is no slot anywhere, the restore writes no count.
    if told == Some(0) {
        conn.execute_batch(
            "CREATE TEMP TRIGGER refuse_count BEFORE UPDATE OF launched_empty_disk_slots, \
             launched_empty_disk_slots_execution ON sandboxes \
             BEGIN SELECT RAISE(ABORT, 'test: a count was written'); END;",
        )
        .unwrap();
    }
    let mut service = SandboxManagerService::new_with_options(conn, options);
    service.config.empty_disk_slots = setting.try_into().unwrap();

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

    assert_eq!(*loads.lock().unwrap(), [told]);
    service.shutdown_token.cancel();
    service.task_tracker.close();
    tokio::time::timeout(Duration::from_secs(30), service.task_tracker.wait())
        .await
        .expect("service tasks stop within 30 seconds of shutdown");
}
