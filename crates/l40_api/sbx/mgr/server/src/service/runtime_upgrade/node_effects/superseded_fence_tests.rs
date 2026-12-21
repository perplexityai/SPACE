//! Reader-only tests for superseded-checkpoint fencing, sidecar decoding,
//! remote-restage provenance, and mixed-version node-authorized compatibility.

use std::fs;
use std::num::NonZeroU32;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use pplx_space_byte_size::MemorySize;
use pplx_space_execution_common::environment::EnvironmentDefinition;
use pplx_space_execution_spec::{
    ArtifactComponentKind, ArtifactComponentMetadata, ArtifactComponentRole, ArtifactFormat,
    ArtifactVersion, BootArtifact, BootProfile, EnvironmentDescriptor, EnvironmentReference,
    ExecutionMetadata, FIRECRACKER_STATE_FORMAT, HostCpu, RuntimeBinding, RuntimeVersion,
    SnapshotExecutionMetadata, StateFormatIdentity, StateFormatName, StateFormatVersion, VcpuCount,
};
use pplx_space_node_mgr_client::proto::{
    AllocateRequest, AllocateResponse, ExecutionEnvironmentSelection, NetworkPoolStatusRequest,
    NetworkPoolStatusResponse, ResolveExecutionEnvironmentRequest,
    ResolveExecutionEnvironmentResponse, resolve_execution_environment_request::Compatible,
};
use pplx_space_node_runtime_core::catalog::CompiledEnvironment;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::LocalArtifactId;
use tonic::Code;

use super::tests::environments;
use super::{
    CheckpointSidecarSource, checkpoint_producer_execution, checkpoint_producer_snapshot_execution,
    refuse_superseded_checkpoint_with_client, refuse_superseded_checkpoint_with_node,
    refuse_superseded_execution_with_client, refuse_superseded_execution_with_node,
};
use crate::db::{self, SandboxRow};
use crate::node_manager_transport::fake::FakeNodeManager;
use crate::service::create::StartFromCheckpointLaunch;
use crate::service::create_support::RestoredSnapshotProvenance;
use crate::service::{SandboxManagerService, SandboxManagerServiceOptions};
use crate::snapshot_upload::{SNAPSHOT_METADATA_VERSION, SnapshotMeta};
use crate::state::{SandboxState, SandboxStatus};

const LOCAL: CheckpointSidecarSource = CheckpointSidecarSource::Local;
const REMOTE: CheckpointSidecarSource = CheckpointSidecarSource::RemoteStaged;

fn write_runtime_json(dir: &Path, exec: &ExecutionMetadata) {
    let payload = SnapshotExecutionMetadata::new(exec.clone()).unwrap();
    let bytes = serde_json::to_vec(&payload).unwrap();
    fs::write(dir.join("runtime.json"), bytes).unwrap();
}

fn snapshot_meta(v: u32, rt: &str, exec: Option<&ExecutionMetadata>) -> SnapshotMeta {
    let mut m: SnapshotMeta = serde_json::from_value(serde_json::json!({
        "version": v,
        "sandbox_id": SandboxId::new().to_string(),
        "size_bytes": 16,
        "created_at": "2026-01-01T00:00:00Z",
        "source": { "runtime": rt, "template_id": "default" }
    }))
    .unwrap();
    m.execution = exec.map(|e| SnapshotExecutionMetadata::new(e.clone()).unwrap());
    m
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
    let (_, svc, id) = test_service(SandboxState::Suspended, binding);
    svc.lookup_sandbox(&id).unwrap()
}

fn kernel_component(ch: &str, with_format: bool) -> ArtifactComponentMetadata {
    let digest = format!("sha256:{}", ch.repeat(64)).parse().unwrap();
    ArtifactComponentMetadata {
        kind: ArtifactComponentKind::Kernel,
        role: Some(ArtifactComponentRole::parse("boot").unwrap()),
        version: Some(ArtifactVersion::parse("6.1.155").unwrap()),
        digest: Some(digest),
        format: with_format.then(|| ArtifactFormat::parse("vmlinux").unwrap()),
    }
}

fn with_components(
    base: &ExecutionMetadata,
    components: Vec<ArtifactComponentMetadata>,
) -> ExecutionMetadata {
    let mut val = serde_json::to_value(base).unwrap();
    let comps = serde_json::to_value(components).unwrap();
    val.as_object_mut()
        .unwrap()
        .insert("components".into(), comps);
    serde_json::from_value(val).unwrap()
}

fn clone_def_with_digest(
    base: &EnvironmentDefinition,
    rt_hex: &str,
    kernel_hex: Option<&str>,
) -> (EnvironmentDefinition, ExecutionMetadata) {
    let mut spec = base.descriptor().spec().clone();
    let RuntimeBinding::ManagedRelease(release) = &mut spec.runtime;
    release.digest = rt_hex.parse().unwrap();
    if let Some(hex) = kernel_hex {
        let digest = hex.parse().unwrap();
        match &mut spec.boot {
            BootProfile::LinuxDirectV1 { kernel } => kernel.digest = digest,
            BootProfile::ArtifactsV1 { artifacts, .. } => {
                let first = &mut artifacts[0];
                let mut comp = first.component().clone();
                comp.digest = digest;
                *first = BootArtifact::new(first.role().clone(), comp, first.format().clone());
            }
        }
    }
    let def = EnvironmentDefinition::new(EnvironmentDescriptor::try_from(spec).unwrap());
    let exec = def.execution_requirements().unwrap();
    (def, exec)
}

#[test]
fn checkpoint_producer_execution_sidecar_matrix() {
    let (e0, e1) = environments();
    let v2 = |e: Option<&ExecutionMetadata>| {
        serde_json::to_vec(&snapshot_meta(SNAPSHOT_METADATA_VERSION, "fc", e)).unwrap()
    };
    let unbound_e0 = ExecutionMetadata::initial_firecracker(e0.guest().architecture, vec![]);
    let (v2_e1, v2_e0, v2_u0, v2_none) = (
        v2(Some(&e1)),
        v2(Some(&e0)),
        v2(Some(&unbound_e0)),
        v2(None),
    );
    let v1_fc = serde_json::to_vec(&snapshot_meta(1, "fc", None)).unwrap();
    let v1_ch = serde_json::to_vec(&snapshot_meta(1, "ch", None)).unwrap();
    let mut m_rt = snapshot_meta(1, "fc", None);
    m_rt.source.runtime_version = Some(RuntimeVersion::parse("1.15.1").unwrap());
    let v1_prt = serde_json::to_vec(&m_rt).unwrap();
    let mut m_k = snapshot_meta(1, "fc", None);
    m_k.source.kernel_digest = Some(format!("sha256:{}", "a".repeat(64)));
    let v1_pk = serde_json::to_vec(&m_k).unwrap();
    let sched_ok: &[u8] = br#"{"name":"s","type":"full","timestamp":"2026-01-01T00:00:00Z"}"#;
    let sched_no_ts: &[u8] = br#"{"name":"s","type":"full"}"#;
    let sched_exec: &[u8] =
        br#"{"name":"s","type":"full","timestamp":"2026-01-01T00:00:00Z","execution":{}}"#;

    let check = |name: &str,
                 src: CheckpointSidecarSource,
                 rt: Option<&ExecutionMetadata>,
                 snap: Option<&[u8]>,
                 exp: Option<Option<EnvironmentReference>>| {
        let dir = tempfile::tempdir().unwrap();
        if let Some(exec) = rt {
            write_runtime_json(dir.path(), exec);
        }
        if let Some(bytes) = snap {
            fs::write(dir.path().join("snapshot.json"), bytes).unwrap();
        }
        let res = checkpoint_producer_execution(dir.path(), src);
        match exp {
            Some(env) => assert_eq!(
                res.unwrap_or_else(|e| panic!("{name}: {e}")).environment(),
                env,
                "{name}"
            ),
            None => assert!(res.is_err(), "{name}: expected error, got {res:?}"),
        }
    };
    let (r0, r1) = (Some(&e0), Some(&e1));
    let (s0, s1) = (Some(e0.environment()), Some(e1.environment()));
    check("local_matching_v2", LOCAL, r1, Some(&v2_e1), s1);
    check("local_runtime_only", LOCAL, r1, None, s1);
    check("local_v2_only", LOCAL, None, Some(&v2_e1), s1);
    check("local_e0_with_unbound_v2", LOCAL, r0, Some(&v2_u0), s0);
    check("local_e1_rejects_unbound_v2", LOCAL, r1, Some(&v2_u0), None);
    check("local_v1_fc_with_e0_rt", LOCAL, r0, Some(&v1_fc), s0);
    check("local_v1_fc_rejects_e1_rt", LOCAL, r1, Some(&v1_fc), None);
    check("local_v1_partial_rt", LOCAL, r0, Some(&v1_prt), None);
    check("local_v1_partial_kernel", LOCAL, r0, Some(&v1_pk), None);
    check(
        "remote_v1_ignores_stale_rt",
        REMOTE,
        r1,
        Some(&v1_fc),
        Some(None),
    );
    check("remote_v2_ignores_stale_rt", REMOTE, r0, Some(&v2_e1), s1);
    check("local_v1_mismatched_kind", LOCAL, r0, Some(&v1_ch), None);
    check("local_v2_disagreement", LOCAL, r1, Some(&v2_e0), None);
    check("local_v2_missing_exec", LOCAL, r1, Some(&v2_none), None);
    check("local_sched_valid", LOCAL, r1, Some(sched_ok), s1);
    check("local_sched_no_ts", LOCAL, r1, Some(sched_no_ts), None);
    check("local_sched_with_exec", LOCAL, r1, Some(sched_exec), None);
    check("local_json_null", LOCAL, r1, Some(b"null"), None);
    check("local_empty_object", LOCAL, r1, Some(b"{}"), None);
    check("local_corrupt_snapshot", LOCAL, r1, Some(b"{bad"), None);
    check("local_both_absent_e0", LOCAL, None, None, Some(None));

    // Corrupt, symlinked, and oversized sidecars fail closed.
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("runtime.json"), b"{bad").unwrap();
    checkpoint_producer_execution(dir.path(), LOCAL).unwrap_err();
    let target = dir.path().join("real.json");
    write_runtime_json(dir.path(), &e1);
    fs::rename(dir.path().join("runtime.json"), &target).unwrap();
    std::os::unix::fs::symlink(&target, dir.path().join("runtime.json")).unwrap();
    checkpoint_producer_execution(dir.path(), LOCAL).unwrap_err();
    fs::remove_file(dir.path().join("runtime.json")).unwrap();
    let big = vec![b' '; (super::MAX_SIDECAR_JSON_BYTES + 1) as usize];
    fs::write(dir.path().join("snapshot.json"), big).unwrap();
    checkpoint_producer_execution(dir.path(), LOCAL).unwrap_err();
}

#[tokio::test]
async fn refuse_superseded_local_catalog_components_and_node_resolution() {
    let (e0, e1) = environments();
    let compiled = CompiledEnvironment::for_architecture(e0.guest().architecture).unwrap();
    let base = compiled[0].definition();
    let hex = |c: &str| format!("sha256:{}", c.repeat(64));
    let (patched_def, patched_exec) = clone_def_with_digest(base, &hex("a"), None);
    let (incompat_def, incompat_exec) = clone_def_with_digest(base, &hex("b"), Some(&hex("e")));
    let (unavail_def, unavail_exec) = clone_def_with_digest(base, &hex("c"), None);
    let (internal_def, internal_exec) = clone_def_with_digest(base, &hex("d"), None);
    let (p_key, i_key, u_key, n_key) = (
        patched_def.reference().to_string(),
        incompat_def.reference().to_string(),
        unavail_def.reference().to_string(),
        internal_def.reference().to_string(),
    );
    let (p_exec, i_exec) = (patched_exec.clone(), incompat_exec.clone());
    let resolve_calls = Arc::new(AtomicUsize::new(0));
    let calls = resolve_calls.clone();
    let node = FakeNodeManager::default()
        .unary(
            "ResolveExecutionEnvironment",
            move |req: ResolveExecutionEnvironmentRequest| {
                calls.fetch_add(1, Ordering::SeqCst);
                let ok = |d: &EnvironmentDefinition, e: &ExecutionMetadata| {
                    Ok(ResolveExecutionEnvironmentResponse {
                        definition: Some(d.into()),
                        execution: Some(e.into()),
                        accepted_selection: 0,
                    })
                };
                match req.reference.as_deref() {
                    Some(r) if r == p_key => ok(&patched_def, &p_exec),
                    Some(r) if r == i_key => ok(&incompat_def, &i_exec),
                    Some(r) if r == u_key => Err(tonic::Status::unavailable("restarting")),
                    Some(r) if r == n_key => Err(tonic::Status::internal("inventory io")),
                    _ => Err(tonic::Status::not_found("unknown reference")),
                }
            },
        )
        .serve();

    let e1_ka = with_components(&e1, vec![kernel_component("1", true)]);
    let e1_kb = with_components(&e1, vec![kernel_component("2", true)]);
    let e1_ka_nofmt = with_components(&e1, vec![kernel_component("1", false)]);
    let arch = e0.guest().architecture;
    let ub_a = ExecutionMetadata::initial_firecracker(arch, vec![kernel_component("1", true)]);
    let ub_b = ExecutionMetadata::initial_firecracker(arch, vec![kernel_component("2", true)]);

    for (name, saved, producer, allowed) in [
        ("same_e0", Some(&e0), &e0, true),
        ("same_e1", Some(&e1), &e1, true),
        ("e1_refuses_e0", Some(&e1), &e0, false),
        ("e0_refuses_e1", Some(&e0), &e1, false),
        ("unbound_allows_e0", None, &e0, true),
        ("same_ref_diff_kernel", Some(&e1_ka), &e1_kb, false),
        ("same_ref_opt_format", Some(&e1_ka), &e1_ka_nofmt, true),
        ("unbound_diff_kernel", Some(&ub_a), &ub_b, false),
    ] {
        let dir = tempfile::tempdir().unwrap();
        write_runtime_json(dir.path(), producer);
        let row = sandbox_row_with(saved);
        let res = refuse_superseded_checkpoint_with_node(
            &node.connector(),
            &row,
            dir.path(),
            LOCAL,
            true,
        )
        .await;
        assert_eq!(res.is_ok(), allowed, "{name}: {res:?}");
        if !allowed {
            assert_eq!(res.unwrap_err().code(), Code::FailedPrecondition, "{name}");
        }
    }

    // Corrupt sidecar fails closed even when sandbox.execution_metadata is None.
    let corrupt_dir = tempfile::tempdir().unwrap();
    fs::write(corrupt_dir.path().join("runtime.json"), b"{corrupt").unwrap();
    let unbound_row = sandbox_row_with(None);
    let err = refuse_superseded_checkpoint_with_node(
        &node.connector(),
        &unbound_row,
        corrupt_dir.path(),
        LOCAL,
        true,
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);

    let mut client = crate::service::tail_support::connect_node(&node.connector())
        .await
        .unwrap();
    // Rollback preflight helper refuses superseded E0 named snapshot before mutating state.
    let snap = tempfile::tempdir().unwrap();
    write_runtime_json(snap.path(), &e0);
    let e1_row = sandbox_row_with(Some(&e1));
    let err =
        refuse_superseded_checkpoint_with_client(&mut client, &e1_row, snap.path(), LOCAL, true)
            .await
            .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);

    // Pre-selected consumer avoids duplicate node-manager RPCs.
    let p_row = sandbox_row_with(Some(&patched_exec));
    let before = resolve_calls.load(Ordering::SeqCst);
    refuse_superseded_execution_with_client(&mut client, &p_row, &e0, Some(&patched_exec))
        .await
        .unwrap();
    assert_eq!(resolve_calls.load(Ordering::SeqCst), before);

    // Unknown compatible consumer resolves via node-manager and succeeds;
    // unknown consumer with different kernel fails locally when components are present
    // and fails via node-manager definition check when components are omitted.
    refuse_superseded_execution_with_client(&mut client, &p_row, &e0, None)
        .await
        .unwrap();
    let i_row = sandbox_row_with(Some(&incompat_exec));
    let err = refuse_superseded_execution_with_client(&mut client, &i_row, &e0, None)
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    let i_row_nocomp = sandbox_row_with(Some(&with_components(&incompat_exec, vec![])));
    let unbound_e0 = ExecutionMetadata::initial_firecracker(arch, vec![]);
    let before_i = resolve_calls.load(Ordering::SeqCst);
    let err =
        refuse_superseded_execution_with_client(&mut client, &i_row_nocomp, &unbound_e0, None)
            .await
            .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    assert!(resolve_calls.load(Ordering::SeqCst) > before_i);

    // Transient Unavailable and Internal statuses propagate as retryable.
    let u_row = sandbox_row_with(Some(&unavail_exec));
    let err = refuse_superseded_execution_with_node(&node.connector(), &u_row, &e0)
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::Unavailable);
    let n_row = sandbox_row_with(Some(&internal_exec));
    let err = refuse_superseded_execution_with_node(&node.connector(), &n_row, &e0)
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::Internal);
}

#[tokio::test]
async fn state_format_v1_contradictions_and_allocation_merge_rules() {
    let (e0, e1) = environments();
    let (_, service, id) = test_service(SandboxState::Suspended, Some(&e0));
    let sandbox = service.lookup_sandbox(&id).unwrap();

    let unbound_sf = |ver: &str| {
        let sf = StateFormatIdentity {
            format: StateFormatName::parse(FIRECRACKER_STATE_FORMAT).unwrap(),
            version: StateFormatVersion::parse(ver).unwrap(),
        };
        ExecutionMetadata::new(e0.runtime().clone(), e0.guest(), Some(sf), vec![]).unwrap()
    };
    let (sf_9_0, sf_9_1, sf_10_0) = (
        unbound_sf("9.0.0"),
        unbound_sf("9.1.0"),
        unbound_sf("10.0.0"),
    );
    use super::LocalRestoreCompatibility as Compat;
    assert_eq!(
        super::local_restore_compatibility(&sf_9_0, &sf_10_0),
        Compat::Incompatible
    );
    assert_eq!(
        super::local_restore_compatibility(&sf_10_0, &sf_9_0),
        Compat::Incompatible
    );
    assert_eq!(
        super::local_restore_compatibility(&sf_9_0, &sf_9_1),
        Compat::Compatible
    );
    assert_eq!(
        super::local_restore_compatibility(&sf_9_1, &sf_9_0),
        Compat::Incompatible
    );
    assert!(super::parse_state_version("v9.0.0").is_some());
    assert!(super::parse_state_version("vv9.0.0").is_none());

    let host_arch = e0.guest().architecture;
    super::resolve_snapshot_meta_execution(&snapshot_meta(1, "fc", Some(&e1)), host_arch)
        .unwrap_err();
    let mut good_v1 = snapshot_meta(1, "fc", Some(&e0));
    let vcpu2 = Some(VcpuCount::new(NonZeroU32::new(2).unwrap()));
    let vcpu4 = Some(VcpuCount::new(NonZeroU32::new(4).unwrap()));
    good_v1.execution = Some(
        SnapshotExecutionMetadata::new(e0.clone())
            .unwrap()
            .with_cpu_budget(vcpu2)
            .with_guest_memory(Some(MemorySize::mib(2048).unwrap())),
    );
    let resolved_v1 = super::resolve_snapshot_meta_execution(&good_v1, host_arch).unwrap();
    assert_eq!(resolved_v1.cpu_budget().map(|v| v.get().get()), Some(2));
    assert_eq!(
        resolved_v1.guest_memory().map(|m| m.as_mib_ceil()),
        Some(2048)
    );
    refuse_superseded_execution_with_node(
        &service.node_manager,
        &sandbox,
        &resolved_v1.into_execution(),
    )
    .await
    .unwrap();

    // Allocation fields merge across runtime.json and snapshot.json; conflicts fail closed.
    let dir = tempfile::tempdir().unwrap();
    let rt = SnapshotExecutionMetadata::new(e0.clone())
        .unwrap()
        .with_cpu_budget(vcpu4)
        .with_host_cpu(Some(HostCpu::parse("genuineintel-6-85-7").unwrap()));
    fs::write(
        dir.path().join("runtime.json"),
        serde_json::to_vec(&rt).unwrap(),
    )
    .unwrap();
    let write_snap = |exec: SnapshotExecutionMetadata| {
        let mut s = snapshot_meta(SNAPSHOT_METADATA_VERSION, "fc", None);
        s.execution = Some(exec);
        fs::write(
            dir.path().join("snapshot.json"),
            serde_json::to_vec(&s).unwrap(),
        )
        .unwrap();
    };
    write_snap(
        SnapshotExecutionMetadata::new(e0.clone())
            .unwrap()
            .with_guest_memory(Some(MemorySize::mib(4096).unwrap())),
    );
    let merged = checkpoint_producer_snapshot_execution(dir.path(), LOCAL).unwrap();
    assert_eq!(merged.cpu_budget().map(|b| b.get().get()), Some(4));
    assert_eq!(merged.guest_memory().map(|m| m.as_mib_ceil()), Some(4096));

    write_snap(
        SnapshotExecutionMetadata::new(e0.clone())
            .unwrap()
            .with_cpu_budget(vcpu2),
    );
    checkpoint_producer_snapshot_execution(dir.path(), LOCAL).unwrap_err();

    let amd = Some(HostCpu::parse("authenticamd-25-1-1").unwrap());
    write_snap(
        SnapshotExecutionMetadata::new(e0)
            .unwrap()
            .with_host_cpu(amd),
    );
    let err = checkpoint_producer_snapshot_execution(dir.path(), LOCAL).unwrap_err();
    assert!(err.contains("host_cpu"), "{err}");
}

fn launch_checkpoint<'a>(
    sandbox: &'a SandboxRow,
    restored_snapshot: RestoredSnapshotProvenance,
) -> StartFromCheckpointLaunch<'a> {
    StartFromCheckpointLaunch {
        vcpu: None,
        activation_auto_lifecycle: None,
        operation_activation_attempt_id: None,
        sandbox,
        blocking: false,
        netns_path: None,
        target_state: SandboxState::Started,
        execution_generation: None,
        space_api_route_identity: Default::default(),
        route_identity_provenance:
            crate::auto_lifecycle_delete_receipts::RouteIdentityProvenance::Unfenced,
        open_activation_claim_eligible: false,
        restored_snapshot,
        expected_node_execution: None,
    }
}

#[tokio::test]
async fn start_from_checkpoint_supersession_and_other_node_remote_replacement() {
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

    let run_case = |row_exec: ExecutionMetadata,
                    rt_exec: ExecutionMetadata,
                    snap_exec: Option<ExecutionMetadata>,
                    provenance: RestoredSnapshotProvenance| {
        let (e0_def, e1_def, e0, e1) = (e0_def.clone(), e1_def.clone(), e0.clone(), e1.clone());
        async move {
            let tmp = tempfile::tempdir().unwrap();
            let conn = db::test_conn();
            let id = SandboxId::new();
            let id_str = id.to_string();
            db::fixture::insert_test_sandbox(&conn, &id_str, SandboxState::Suspended);
            db::upsert_sandbox_execution_metadata(&conn, &id_str, &row_exec).unwrap();
            let cache_dir = tmp.path().join("cache");
            let sbx_dir = cache_dir.join(&id_str);
            let instance_dir = sbx_dir.join("instance");
            let snapshot_dir = sbx_dir.join("snapshot");
            fs::create_dir_all(&instance_dir).unwrap();
            fs::create_dir_all(&snapshot_dir).unwrap();
            fs::write(instance_dir.join("rootfs.ext4"), b"").unwrap();
            let meta = pplx_space_artifact_model::SandboxArtifactMetadata::new(
                id,
                row_exec.clone(),
                "seed".parse().unwrap(),
                None,
            );
            fs::write(
                sbx_dir.join("metadata.json"),
                serde_json::to_vec(&meta).unwrap(),
            )
            .unwrap();
            fs::write(snapshot_dir.join("memory"), vec![0u8; 4096]).unwrap();
            write_runtime_json(&snapshot_dir, &rt_exec);
            if let Some(se) = snap_exec {
                let bytes =
                    serde_json::to_vec(&snapshot_meta(SNAPSHOT_METADATA_VERSION, "fc", Some(&se)))
                        .unwrap();
                fs::write(snapshot_dir.join("snapshot.json"), bytes).unwrap();
            }
            let allocations = Arc::new(AtomicUsize::new(0));
            let allocs = allocations.clone();
            let e1_ref = e1_def.reference().to_string();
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
                    move |req: ResolveExecutionEnvironmentRequest| {
                        let is_e1 = match &req.compatible {
                            Some(Compatible::RestoreSource(s)) => {
                                s.environment.as_deref() == Some(e1_ref.as_str())
                            }
                            _ => req.reference.as_deref() == Some(e1_ref.as_str()),
                        };
                        let (def, exec) = if is_e1 {
                            (&e1_def, &e1)
                        } else {
                            (&e0_def, &e0)
                        };
                        Ok(ResolveExecutionEnvironmentResponse {
                            accepted_selection: ExecutionEnvironmentSelection::Restore as i32,
                            definition: Some(def.into()),
                            execution: Some(exec.into()),
                        })
                    },
                )
                .unary("Allocate", move |_: AllocateRequest| {
                    allocs.fetch_add(1, Ordering::SeqCst);
                    Err::<AllocateResponse, _>(tonic::Status::aborted("reached_allocate"))
                })
                .serve();

            let tpl_resp = pplx_space_template_mgr_client::proto::GetTemplateResponse {
                network_policy: Some(crate::service::network_policy::network_policy_to_proto(
                    &Default::default(),
                )),
                network_policy_authority: db::PolicyAuthority::Local.as_proto_i32(),
                ..Default::default()
            };
            let mut opts = SandboxManagerServiceOptions::for_test_in(tmp.path());
            opts.node_manager = node.connector();
            opts.template_resolver =
                Arc::new(crate::template_resolver::fake::FakeTemplateResolver::new(
                    move || Ok(tonic::Response::new(tpl_resp.clone())),
                ));
            opts.create_cache_dir = Some(cache_dir);
            opts.sandbox_runtime_live = Arc::new(|_| false);
            let service = SandboxManagerService::new_with_options(conn, opts);
            let mut row = service.lookup_sandbox(&id_str).unwrap();
            row.template_hash = None;
            let err = service
                .start_from_checkpoint(launch_checkpoint(&row, provenance))
                .await
                .unwrap_err();
            (
                err,
                allocations.load(Ordering::SeqCst),
                service.lookup_sandbox(&id_str).unwrap(),
            )
        }
    };

    // Local superseded E0 checkpoint against E1 row is refused before Allocate.
    let (err, allocs, after) = run_case(
        e1.clone(),
        e0.clone(),
        None,
        RestoredSnapshotProvenance::default(),
    )
    .await;
    assert_eq!(err.code(), Code::FailedPrecondition, "{err}");
    assert!(err.message().contains("superseded"), "{err}");
    assert_eq!(allocs, 0);
    assert_eq!(after.state, SandboxStatus::from(SandboxState::Suspended));

    // OtherNode remote replacement stages E1 snapshot.json over stale residual E0 row
    // and stale E0 runtime.json -> must NOT refuse as superseded.
    let remote_prov = RestoredSnapshotProvenance {
        storage_uri: Some("s3://bucket/newer-e1".into()),
        remote_snapshot_staged: true,
        remote_replaces_residual_binding: true,
        ..Default::default()
    };
    let (err2, allocs2, _) = run_case(e0.clone(), e0.clone(), Some(e1.clone()), remote_prov).await;
    assert_eq!(err2.code(), Code::Aborted, "{err2}");
    assert_eq!(allocs2, 1);
}

#[tokio::test]
async fn start_legacy_and_warm_start_refuse_superseded_without_mutation() {
    use crate::proto::{SpaceApiRouteIdentity, StartRequest};

    let (e0, e1) = environments();
    let route_id = |id: &str| {
        Some(SpaceApiRouteIdentity {
            sandbox_id: Some(id.to_owned()),
            route_generation: Some(1),
            execution_generation: Some(1),
            ..Default::default()
        })
    };

    // Legacy uncatalogued Suspended sandbox: refused without adopting local_artifact.
    let (tmp, service, id) = test_service(SandboxState::Suspended, Some(&e1));
    let snap_dir = tmp.path().join("cache").join(&id).join("snapshot");
    fs::create_dir_all(&snap_dir).unwrap();
    fs::write(snap_dir.join("vmstate"), b"fake-vmstate").unwrap();
    fs::write(snap_dir.join("memory"), b"fake-memory").unwrap();
    write_runtime_json(&snap_dir, &e0);

    let req = StartRequest {
        sandbox_id: id.clone(),
        checkpoint: Some("suspend".into()),
        route_identity: route_id(&id),
        ..Default::default()
    };
    let err = service.start_sandbox(req, false).await.unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition, "{err}");
    assert!(err.message().contains("superseded"), "{err}");
    let row = service.lookup_sandbox(&id).unwrap();
    assert!(row.current_local_artifact_id.is_none());
    assert_eq!(row.execution_metadata.as_ref(), Some(&e1));

    // Warm start on Stopped E1 sandbox with pre-existing superseded E0 snapshot/vmstate:
    // refused BEFORE write_warm_start_restaged, preserving Stopped state and artifact pin.
    let (tmp2, service2, id2) = test_service(SandboxState::Stopped, Some(&e1));
    let pinned = LocalArtifactId::new();
    let instance_dir = tmp2.path().join("cache").join(&id2).join("instance");
    let snap_dir2 = tmp2.path().join("cache").join(&id2).join("snapshot");
    fs::create_dir_all(&instance_dir).unwrap();
    fs::create_dir_all(&snap_dir2).unwrap();
    fs::write(snap_dir2.join("vmstate"), b"stale-vmstate").unwrap();
    fs::write(snap_dir2.join("memory"), b"stale-memory").unwrap();
    write_runtime_json(&snap_dir2, &e0);
    let execution = service2.lookup_sandbox(&id2).unwrap().node_execution_id;
    let path_str = instance_dir.to_string_lossy().into_owned();
    service2
        .local_artifacts
        .publish_stopped(&id2, execution, pinned, &path_str)
        .unwrap();

    let req2 = StartRequest {
        sandbox_id: id2.clone(),
        from_warm: true,
        route_identity: route_id(&id2),
        ..Default::default()
    };
    let err2 = service2.start_sandbox(req2, false).await.unwrap_err();
    assert_eq!(err2.code(), Code::FailedPrecondition, "{err2}");
    assert!(err2.message().contains("superseded"), "{err2}");
    let after2 = service2.lookup_sandbox(&id2).unwrap();
    assert_eq!(after2.state, SandboxStatus::from(SandboxState::Stopped));
    assert_eq!(after2.current_local_artifact_id, Some(pinned));
}
