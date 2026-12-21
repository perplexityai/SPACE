//! Reader-only tests for superseded-checkpoint fencing, sidecar decoding,
//! and mixed-version node-authorized restore compatibility.

use std::fs;
use std::path::Path;
use std::sync::Arc;

use pplx_space_execution_common::environment::EnvironmentDefinition;
use pplx_space_execution_spec::{
    EnvironmentDescriptor, EnvironmentReference, ExecutionMetadata, SnapshotExecutionMetadata,
};
use pplx_space_node_mgr_client::proto::{
    ResolveExecutionEnvironmentRequest, ResolveExecutionEnvironmentResponse,
};
use pplx_space_node_runtime_core::catalog::CompiledEnvironment;
use pplx_space_sandbox_model::SandboxId;
use tonic::Code;

use super::tests::environments;
use super::{
    checkpoint_producer_execution, checkpoint_producer_snapshot_execution,
    refuse_superseded_checkpoint_with_node, refuse_superseded_execution_with_client,
    refuse_superseded_execution_with_node,
};
use crate::db::{self, SandboxRow};
use crate::node_manager_transport::fake::FakeNodeManager;
use crate::service::{SandboxManagerService, SandboxManagerServiceOptions};
use crate::snapshot_upload::{SNAPSHOT_METADATA_VERSION, SnapshotMeta, SnapshotSource};
use crate::state::SandboxState;

fn write_runtime_json(dir: &Path, exec: &ExecutionMetadata) {
    let payload = SnapshotExecutionMetadata::new(exec.clone()).unwrap();
    fs::write(
        dir.join("runtime.json"),
        serde_json::to_vec(&payload).unwrap(),
    )
    .unwrap();
}

fn snapshot_meta(
    version: u32,
    runtime: &str,
    execution: Option<&ExecutionMetadata>,
    encrypted: bool,
) -> SnapshotMeta {
    SnapshotMeta {
        version,
        execution: execution.map(|e| SnapshotExecutionMetadata::new(e.clone()).unwrap()),
        sandbox_id: SandboxId::new().to_string(),
        size_bytes: 16,
        rootfs_size_bytes: None,
        created_at: "2026-01-01T00:00:00Z".into(),
        source: SnapshotSource {
            runtime: runtime.into(),
            runtime_version: None,
            state_format_version: None,
            template_id: "default".into(),
            content_hash: None,
            rootfs_size_mib: None,
            disk_io_max_operations_per_sec: None,
            disk_io_max_bandwidth_mib_per_sec: None,
            rootfs_version: None,
            kernel_version: None,
            kernel_digest: None,
        },
        sandbox: None,
        rootfs_diff_format: None,
        rootfs_send_source_id: None,
        encrypted,
        rootfs_encryption_source: None,
        local_artifact_id: None,
        artifact_kind: None,
        artifact_origin: None,
        artifact_snapshot_name: None,
    }
}

fn test_service(
    state: SandboxState,
    binding: Option<&ExecutionMetadata>,
) -> (tempfile::TempDir, SandboxManagerService, String) {
    let tmp = tempfile::tempdir().unwrap();
    let conn = db::test_conn();
    let id = SandboxId::new().to_string();
    db::fixture::insert_test_sandbox(&conn, &id, state);
    if let Some(exec) = binding {
        db::upsert_sandbox_execution_metadata(&conn, &id, exec).unwrap();
    }
    let mut opts = SandboxManagerServiceOptions::for_test_in(tmp.path());
    opts.create_cache_dir = Some(tmp.path().join("cache"));
    opts.sandbox_runtime_live = Arc::new(|_| false);
    (tmp, SandboxManagerService::new_with_options(conn, opts), id)
}

fn sandbox_row_with(binding: Option<&ExecutionMetadata>) -> SandboxRow {
    let conn = db::test_conn();
    let id = SandboxId::new().to_string();
    db::fixture::insert_test_sandbox(&conn, &id, SandboxState::Suspended);
    if let Some(exec) = binding {
        db::upsert_sandbox_execution_metadata(&conn, &id, exec).unwrap();
    }
    db::read::sandbox(&conn, &id).unwrap().unwrap()
}

fn clone_def_with_digest(
    base: &EnvironmentDefinition,
    digest_hex: &str,
) -> (EnvironmentDefinition, ExecutionMetadata) {
    let mut spec = base.descriptor().spec().clone();
    let pplx_space_execution_spec::RuntimeBinding::ManagedRelease(release) = &mut spec.runtime;
    release.digest = digest_hex.parse().unwrap();
    let def = EnvironmentDefinition::new(EnvironmentDescriptor::try_from(spec).unwrap());
    let exec = def.execution_requirements().unwrap();
    (def, exec)
}

#[test]
fn checkpoint_producer_execution_sidecar_matrix() {
    let (e0, e1) = environments();
    let v2_e1 = serde_json::to_vec(&snapshot_meta(
        SNAPSHOT_METADATA_VERSION,
        "fc",
        Some(&e1),
        false,
    ))
    .unwrap();
    let v2_e0 = serde_json::to_vec(&snapshot_meta(
        SNAPSHOT_METADATA_VERSION,
        "fc",
        Some(&e0),
        false,
    ))
    .unwrap();
    let unbound_e0 =
        ExecutionMetadata::initial_firecracker(pplx_space_cpu_arch::Arch::X86_64, vec![]);
    let v2_unbound_e0 = serde_json::to_vec(&snapshot_meta(
        SNAPSHOT_METADATA_VERSION,
        "fc",
        Some(&unbound_e0),
        false,
    ))
    .unwrap();
    let v1_fc = serde_json::to_vec(&snapshot_meta(1, "fc", None, false)).unwrap();
    let v1_ch = serde_json::to_vec(&snapshot_meta(1, "ch", None, false)).unwrap();
    let v2_no_exec =
        serde_json::to_vec(&snapshot_meta(SNAPSHOT_METADATA_VERSION, "fc", None, false)).unwrap();
    let sched_ok =
        br#"{"name":"scheduled","type":"full","timestamp":"2026-01-01T00:00:00Z"}"#.to_vec();
    let sched_no_ts = br#"{"name":"scheduled","type":"full"}"#.to_vec();
    let sched_with_exec =
        br#"{"name":"s","type":"full","timestamp":"2026-01-01T00:00:00Z","execution":{}}"#.to_vec();
    type SidecarCase<'a> = (
        &'a str,
        Option<&'a ExecutionMetadata>,
        Option<&'a [u8]>,
        Option<Option<EnvironmentReference>>,
    );
    let cases: &[SidecarCase<'_>] = &[
        (
            "matching_v2",
            Some(&e1),
            Some(&v2_e1),
            Some(e1.environment()),
        ),
        ("runtime_only", Some(&e1), None, Some(e1.environment())),
        ("v2_only", None, Some(&v2_e1), Some(e1.environment())),
        (
            "bound_e0_with_unbound_v2_e0",
            Some(&e0),
            Some(&v2_unbound_e0),
            Some(e0.environment()),
        ),
        (
            "bound_e1_rejects_unbound_v2_e0",
            Some(&e1),
            Some(&v2_unbound_e0),
            None,
        ),
        (
            "v1_fc_with_e1_runtime",
            Some(&e1),
            Some(&v1_fc),
            Some(e1.environment()),
        ),
        ("v1_mismatched_runtime_kind", Some(&e1), Some(&v1_ch), None),
        ("explicit_v2_disagreement", Some(&e1), Some(&v2_e0), None),
        ("v2_missing_execution", Some(&e1), Some(&v2_no_exec), None),
        (
            "scheduled_valid_sidecar",
            Some(&e1),
            Some(&sched_ok),
            Some(e1.environment()),
        ),
        (
            "scheduled_missing_timestamp_rejected",
            Some(&e1),
            Some(&sched_no_ts),
            None,
        ),
        (
            "scheduled_with_execution_key_rejected",
            Some(&e1),
            Some(&sched_with_exec),
            None,
        ),
        ("json_null_rejected", Some(&e1), Some(b"null"), None),
        ("empty_object_rejected", Some(&e1), Some(b"{}"), None),
        ("corrupt_snapshot_json", Some(&e1), Some(b"{not-json"), None),
    ];

    for (name, runtime, snapshot_bytes, expected_env) in cases {
        let dir = tempfile::tempdir().unwrap();
        if let Some(exec) = runtime {
            write_runtime_json(dir.path(), exec);
        }
        if let Some(bytes) = snapshot_bytes {
            fs::write(dir.path().join("snapshot.json"), bytes).unwrap();
        }
        let result = checkpoint_producer_execution(dir.path());
        match expected_env {
            Some(env) => assert_eq!(
                result
                    .unwrap_or_else(|e| panic!("{name}: {e}"))
                    .environment(),
                *env,
                "{name}"
            ),
            None => assert!(result.is_err(), "{name}: expected error, got {result:?}"),
        }
    }

    // Corrupt runtime.json fails closed; allocation fields are preserved.
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("runtime.json"), b"{bad").unwrap();
    checkpoint_producer_execution(dir.path()).unwrap_err();
    let rich = SnapshotExecutionMetadata::new(e1.clone())
        .unwrap()
        .with_cpu_budget(Some(pplx_space_execution_spec::VcpuCount::new(
            std::num::NonZeroU32::new(4).unwrap(),
        )));
    fs::write(
        dir.path().join("runtime.json"),
        serde_json::to_vec(&rich).unwrap(),
    )
    .unwrap();
    assert_eq!(
        checkpoint_producer_snapshot_execution(dir.path())
            .unwrap()
            .cpu_budget(),
        rich.cpu_budget()
    );
}

#[tokio::test]
async fn refuse_superseded_local_catalog_and_mixed_version_node_resolution() {
    let (e0, e1) = environments();
    let compiled =
        CompiledEnvironment::for_architecture(pplx_space_cpu_arch::Arch::X86_64).unwrap();
    let (patched_def, patched_exec) = clone_def_with_digest(
        compiled[0].definition(),
        &format!("sha256:{}", "a".repeat(64)),
    );
    let (incompat_def, incompat_exec) = clone_def_with_digest(
        compiled[1].definition(),
        &format!("sha256:{}", "b".repeat(64)),
    );
    let (transient_def, transient_exec) = clone_def_with_digest(
        compiled[0].definition(),
        &format!("sha256:{}", "c".repeat(64)),
    );

    let (patched_key, incompat_key, transient_key) = (
        patched_def.reference().to_string(),
        incompat_def.reference().to_string(),
        transient_def.reference().to_string(),
    );
    let (patched_resp, incompat_resp) = (patched_exec.clone(), incompat_exec.clone());
    let node = FakeNodeManager::default()
        .unary(
            "ResolveExecutionEnvironment",
            move |req: ResolveExecutionEnvironmentRequest| match req.reference.as_deref() {
                Some(r) if r == patched_key => Ok(ResolveExecutionEnvironmentResponse {
                    definition: Some((&patched_def).into()),
                    execution: Some((&patched_resp).into()),
                    accepted_selection: 0,
                }),
                Some(r) if r == incompat_key => Ok(ResolveExecutionEnvironmentResponse {
                    definition: Some((&incompat_def).into()),
                    execution: Some((&incompat_resp).into()),
                    accepted_selection: 0,
                }),
                Some(r) if r == transient_key => Err(tonic::Status::unavailable("node restarting")),
                _ => Err(tonic::Status::not_found("unknown reference")),
            },
        )
        .serve();

    // Local catalog checkpoint matrix via async node-aware helper.
    for (name, saved, producer, allowed) in [
        ("same_e0", Some(&e0), &e0, true),
        ("same_e1", Some(&e1), &e1, true),
        ("e1_refuses_e0", Some(&e1), &e0, false),
        ("e0_refuses_e1", Some(&e0), &e1, false),
        ("unbound_allows_e0", None, &e0, true),
    ] {
        let dir = tempfile::tempdir().unwrap();
        write_runtime_json(dir.path(), producer);
        let res = refuse_superseded_checkpoint_with_node(
            &node.connector(),
            &sandbox_row_with(saved),
            dir.path(),
        )
        .await;
        assert_eq!(res.is_ok(), allowed, "{name}: {res:?}");
        if !allowed {
            assert_eq!(res.unwrap_err().code(), Code::FailedPrecondition, "{name}");
        }
    }

    let mut client = crate::service::tail_support::connect_node(&node.connector())
        .await
        .unwrap();
    // Mixed-version patched consumer compatible with E0 is allowed.
    refuse_superseded_execution_with_client(
        &mut client,
        &sandbox_row_with(Some(&patched_exec)),
        &e0,
    )
    .await
    .expect("node-authorized restore-compatible consumer must be allowed");
    // Incompatible unknown consumer refuses E0 permanently.
    assert_eq!(
        refuse_superseded_execution_with_client(
            &mut client,
            &sandbox_row_with(Some(&incompat_exec)),
            &e0,
        )
        .await
        .unwrap_err()
        .code(),
        Code::FailedPrecondition
    );
    // Transient node-manager failure returns Unavailable (retryable), NOT FailedPrecondition.
    assert_eq!(
        refuse_superseded_execution_with_node(
            &node.connector(),
            &sandbox_row_with(Some(&transient_exec)),
            &e0,
        )
        .await
        .unwrap_err()
        .code(),
        Code::Unavailable
    );
}

#[tokio::test]
async fn state_format_and_v1_contradictory_execution_and_allocation_merge_rules() {
    let (e0, e1) = environments();
    let (_, service, id) = test_service(SandboxState::Suspended, Some(&e0));
    let sandbox = service.lookup_sandbox(&id).unwrap();

    // Legacy checkpoint with FC 1.17.0 vmstate 12.0.0 vs consumer default E0 (9.0.0)
    // must be refused even without an explicit environment name; within the same
    // major version, producer minor <= consumer minor is compatible and newer
    // producer minor is refused.
    let patch_exec = |base: &ExecutionMetadata, version: &str| -> ExecutionMetadata {
        let mut value = serde_json::to_value(base).unwrap();
        let obj = value.as_object_mut().unwrap();
        obj.remove("environment");
        obj.insert(
            "state_format".into(),
            serde_json::json!({
                "format": pplx_space_execution_spec::FIRECRACKER_STATE_FORMAT,
                "version": version,
            }),
        );
        serde_json::from_value(value).unwrap()
    };
    let fc_1_17 = patch_exec(&e0, "12.0.0");
    let fc_1_15 = patch_exec(&e0, "9.0.0");
    let fc_1_15_minor = patch_exec(&e0, "9.1.0");

    assert!(matches!(
        super::local_restore_compatibility(&fc_1_17, &fc_1_15),
        super::LocalRestoreCompatibility::Incompatible
    ));
    assert!(matches!(
        super::local_restore_compatibility(&fc_1_15, &fc_1_17),
        super::LocalRestoreCompatibility::Incompatible
    ));
    assert!(matches!(
        super::local_restore_compatibility(&fc_1_15, &fc_1_15_minor),
        super::LocalRestoreCompatibility::Compatible
    ));
    assert!(matches!(
        super::local_restore_compatibility(&fc_1_15_minor, &fc_1_15),
        super::LocalRestoreCompatibility::Incompatible
    ));

    // Contradictory v1 + Some(E1) must be rejected while historical v1 + Some(E0)
    // is accepted and preserves allocation fields.
    let host_arch = e0.guest().architecture;
    let bad_v1 = snapshot_meta(1, "fc", Some(&e1), false);
    super::resolve_snapshot_meta_execution(&bad_v1, host_arch).unwrap_err();
    let mut good_v1 = snapshot_meta(1, "fc", Some(&e0), false);
    good_v1.execution = Some(
        SnapshotExecutionMetadata::new(e0.clone())
            .unwrap()
            .with_cpu_budget(Some(pplx_space_execution_spec::VcpuCount::new(
                std::num::NonZeroU32::new(2).unwrap(),
            )))
            .with_guest_memory(Some(pplx_space_byte_size::MemorySize::mib(2048).unwrap())),
    );
    let resolved_v1 = super::resolve_snapshot_meta_execution(&good_v1, host_arch).unwrap();
    assert_eq!(
        resolved_v1.cpu_budget().map(|v| v.get().get()),
        Some(2),
        "v1 metadata must preserve cpu_budget"
    );
    assert_eq!(
        resolved_v1.guest_memory().map(|m| m.as_mib_ceil()),
        Some(2048),
        "v1 metadata must preserve guest_memory"
    );
    refuse_superseded_execution_with_node(
        &service.node_manager,
        &sandbox,
        &resolved_v1.into_execution(),
    )
    .await
    .unwrap();

    // checkpoint_producer_snapshot_execution merges missing allocation fields
    // across runtime.json and snapshot.json and rejects conflicts.
    let dir = tempfile::tempdir().unwrap();
    let rt_payload = SnapshotExecutionMetadata::new(e0.clone())
        .unwrap()
        .with_cpu_budget(Some(pplx_space_execution_spec::VcpuCount::new(
            std::num::NonZeroU32::new(4).unwrap(),
        )));
    fs::write(
        dir.path().join("runtime.json"),
        serde_json::to_vec(&rt_payload).unwrap(),
    )
    .unwrap();
    let mut snap_meta = snapshot_meta(SNAPSHOT_METADATA_VERSION, "fc", Some(&e0), false);
    snap_meta.execution = Some(
        SnapshotExecutionMetadata::new(e0.clone())
            .unwrap()
            .with_guest_memory(Some(pplx_space_byte_size::MemorySize::mib(4096).unwrap())),
    );
    fs::write(
        dir.path().join("snapshot.json"),
        serde_json::to_vec(&snap_meta).unwrap(),
    )
    .unwrap();

    let merged = checkpoint_producer_snapshot_execution(dir.path()).unwrap();
    assert_eq!(merged.cpu_budget().map(|b| b.get().get()), Some(4));
    assert_eq!(merged.guest_memory().map(|m| m.as_mib_ceil()), Some(4096));

    // Conflicting cpu_budget across runtime.json and snapshot.json fails closed.
    snap_meta.execution = Some(
        SnapshotExecutionMetadata::new(e0.clone())
            .unwrap()
            .with_cpu_budget(Some(pplx_space_execution_spec::VcpuCount::new(
                std::num::NonZeroU32::new(2).unwrap(),
            ))),
    );
    fs::write(
        dir.path().join("snapshot.json"),
        serde_json::to_vec(&snap_meta).unwrap(),
    )
    .unwrap();
    let _ = checkpoint_producer_snapshot_execution(dir.path()).unwrap_err();
}

#[tokio::test]
async fn unbound_legacy_checkpoint_with_incompatible_state_format_is_refused() {
    use pplx_space_execution_spec::{StateFormatIdentity, StateFormatName, StateFormatVersion};
    let (e0, _e1) = environments();
    let legacy_v1 = ExecutionMetadata::new(
        e0.runtime().clone(),
        e0.guest(),
        Some(StateFormatIdentity {
            format: StateFormatName::parse("firecracker-snapshot").unwrap(),
            version: StateFormatVersion::parse("1").unwrap(),
        }),
        vec![],
    )
    .unwrap();
    let legacy_v2 = ExecutionMetadata::new(
        e0.runtime().clone(),
        e0.guest(),
        Some(StateFormatIdentity {
            format: StateFormatName::parse("firecracker-snapshot").unwrap(),
            version: StateFormatVersion::parse("2").unwrap(),
        }),
        vec![],
    )
    .unwrap();
    assert!(legacy_v1.environment().is_none());
    assert!(legacy_v2.environment().is_none());

    let (tmp, service, id) = test_service(SandboxState::Suspended, Some(&legacy_v2));
    let snap_dir = tmp.path().join("cache").join(&id).join("snapshot");
    fs::create_dir_all(&snap_dir).unwrap();
    write_runtime_json(&snap_dir, &legacy_v1);
    let sandbox = service.lookup_sandbox(&id).unwrap();

    let node = FakeNodeManager::default().unary(
        "ResolveExecutionEnvironment",
        |_: ResolveExecutionEnvironmentRequest| Ok(ResolveExecutionEnvironmentResponse::default()),
    );
    let served = node.serve();
    let mut client = crate::service::tail_support::connect_node(&served.connector())
        .await
        .unwrap();

    // Saved execution is unbound (environment() == None) and producer is also
    // unbound, but Firecracker state_format differs -> must refuse even when
    // saved.environment() == requested.environment() == None.
    let err = refuse_superseded_execution_with_client(&mut client, &sandbox, &legacy_v1)
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    assert!(err.message().contains("superseded"));
}

#[test]
fn sidecar_rejects_conflicting_host_cpu_between_runtime_and_snapshot_json() {
    use pplx_space_execution_spec::HostCpu;
    let (e0, _e1) = environments();
    let tmp = tempfile::tempdir().unwrap();
    let rt = SnapshotExecutionMetadata::new(e0.clone())
        .unwrap()
        .with_host_cpu(Some(HostCpu::parse("genuineintel-6-85-7").unwrap()));
    fs::write(
        tmp.path().join("runtime.json"),
        serde_json::to_vec(&rt).unwrap(),
    )
    .unwrap();
    let mut meta = snapshot_meta(SNAPSHOT_METADATA_VERSION, "firecracker", Some(&e0), false);
    meta.execution = Some(
        SnapshotExecutionMetadata::new(e0.clone())
            .unwrap()
            .with_host_cpu(Some(HostCpu::parse("authenticamd-25-1-1").unwrap())),
    );
    fs::write(
        tmp.path().join("snapshot.json"),
        serde_json::to_vec(&meta).unwrap(),
    )
    .unwrap();

    let err = checkpoint_producer_snapshot_execution(tmp.path()).unwrap_err();
    assert!(
        err.to_string().contains("host_cpu"),
        "conflicting host_cpu must fail closed, got {err}"
    );
}

#[tokio::test]
async fn start_from_checkpoint_refuses_superseded_execution_before_allocate() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use pplx_space_accounts::SandboxOwner;
    use pplx_space_artifact_model::SandboxArtifactMetadata;
    use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
    use pplx_space_content_digest::ContentHash;
    use pplx_space_execution_spec::RuntimeKind;
    use pplx_space_node_mgr_client::proto::{
        AllocateRequest, AllocateResponse, ExecutionEnvironmentSelection, NetworkPoolStatusRequest,
        NetworkPoolStatusResponse, resolve_execution_environment_request::Compatible,
    };
    use pplx_space_sandbox_model::SandboxRuntimeLabel;

    let (e0, e1) = environments();
    let compiled = CompiledEnvironment::for_architecture(e0.guest().architecture).unwrap();
    let e0_def = CompiledEnvironment::of_execution(&compiled, &e0)
        .unwrap()
        .definition()
        .clone();
    let e1_def = CompiledEnvironment::of_execution(&compiled, &e1)
        .unwrap()
        .definition()
        .clone();
    let tmp = tempfile::tempdir().unwrap();
    let conn = db::test_conn();
    let sandbox_id = SandboxId::new();
    let id = sandbox_id.to_string();
    let template_hash: ContentHash = format!("sha256:{}", "ab".repeat(32)).parse().unwrap();
    db::insert_sandbox(
        &conn,
        db::InsertSandboxParams {
            guest_image: Default::default(),
            id: &id,
            uuid8: &SandboxRuntimeLabel::from_sandbox_id(sandbox_id),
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
            network_policy_authority: db::PolicyAuthority::Cluster,
            auto_lifecycle_authority: db::PolicyAuthority::Cluster,
        },
    )
    .unwrap();
    db::upsert_sandbox_execution_metadata(&conn, &id, &e1).unwrap();

    let cache_dir = tmp.path().join("cache");
    let sandbox_dir = cache_dir.join(&id);
    let instance_dir = sandbox_dir.join("instance");
    let snapshot_dir = sandbox_dir.join("snapshot");
    fs::create_dir_all(&instance_dir).unwrap();
    fs::create_dir_all(&snapshot_dir).unwrap();
    fs::write(instance_dir.join("rootfs.ext4"), []).unwrap();
    let metadata = SandboxArtifactMetadata::new(
        sandbox_id,
        e1.clone(),
        "active-template".parse().unwrap(),
        Some(template_hash),
    );
    fs::write(
        sandbox_dir.join("metadata.json"),
        serde_json::to_vec(&metadata).unwrap(),
    )
    .unwrap();
    write_runtime_json(&snapshot_dir, &e0);

    let allocations = Arc::new(AtomicUsize::new(0));
    let observed_allocations = allocations.clone();
    let e0_for_rpc = e0.clone();
    let e1_for_rpc = e1.clone();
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
                if request.compatible.is_some() {
                    assert!(matches!(
                        request.compatible,
                        Some(Compatible::RestoreSource(_))
                    ));
                    return Ok(ResolveExecutionEnvironmentResponse {
                        accepted_selection: ExecutionEnvironmentSelection::Restore as i32,
                        definition: Some((&e0_def).into()),
                        execution: Some((&e0_for_rpc).into()),
                    });
                }
                let requested_ref = request
                    .reference
                    .as_deref()
                    .map(|s| s.parse::<EnvironmentReference>())
                    .transpose()
                    .unwrap();
                let (def, exec) = if requested_ref.as_ref() == Some(&e0_def.reference()) {
                    (&e0_def, &e0_for_rpc)
                } else {
                    (&e1_def, &e1_for_rpc)
                };
                Ok(ResolveExecutionEnvironmentResponse {
                    accepted_selection: 0,
                    definition: Some(def.into()),
                    execution: Some(exec.into()),
                })
            },
        )
        .unary("Allocate", move |_: AllocateRequest| {
            observed_allocations.fetch_add(1, Ordering::SeqCst);
            Ok(AllocateResponse::default())
        })
        .serve();

    let mut opts = SandboxManagerServiceOptions::for_test_in(tmp.path());
    opts.node_manager = node.connector();
    opts.create_cache_dir = Some(cache_dir);
    opts.sandbox_runtime_live = Arc::new(|_| false);
    let service = SandboxManagerService::new_with_options(conn, opts);
    let row = service.lookup_sandbox(&id).unwrap();

    let err = service
        .start_from_checkpoint(crate::service::create::StartFromCheckpointLaunch {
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
            restored_snapshot: crate::service::create_support::RestoredSnapshotProvenance::default(
            ),
            expected_node_execution: None,
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition, "{err}");
    assert!(err.message().contains("superseded"), "{err}");
    assert_eq!(
        allocations.load(Ordering::SeqCst),
        0,
        "superseded checkpoint must be refused before Allocate"
    );
    let after = service.lookup_sandbox(&id).unwrap();
    assert_eq!(
        after.state,
        crate::state::SandboxStatus::from(SandboxState::Suspended)
    );
    assert_eq!(after.execution_metadata.as_ref(), Some(&e1));
}

#[tokio::test]
async fn start_legacy_uncatalogued_superseded_checkpoint_refused_without_adoption() {
    use crate::proto::StartRequest;

    let (e0, e1) = environments();
    let (tmp, service, id) = test_service(SandboxState::Suspended, Some(&e1));
    let snapshot_dir = tmp.path().join("cache").join(&id).join("snapshot");
    fs::create_dir_all(&snapshot_dir).unwrap();
    fs::write(snapshot_dir.join("vmstate"), b"fake-vmstate").unwrap();
    fs::write(snapshot_dir.join("memory"), b"fake-memory").unwrap();
    write_runtime_json(&snapshot_dir, &e0);

    let err = service
        .start_sandbox(
            StartRequest {
                sandbox_id: id.clone(),
                checkpoint: Some("suspend".into()),
                route_identity: Some(crate::proto::SpaceApiRouteIdentity {
                    sandbox_id: Some(id.clone()),
                    route_generation: Some(1),
                    execution_generation: Some(1),
                    ..Default::default()
                }),
                ..Default::default()
            },
            false,
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition, "{err}");
    assert!(err.message().contains("superseded"), "{err}");

    let row = service.lookup_sandbox(&id).unwrap();
    assert!(
        row.current_local_artifact_id.is_none(),
        "refused legacy checkpoint must not be adopted into local_artifacts"
    );
    assert_eq!(row.execution_metadata.as_ref(), Some(&e1));
}
