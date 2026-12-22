//! Reader-only tests for superseded-checkpoint fencing, sidecar decoding,
//! remote-restage provenance, and mixed-version Restore compatibility.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::{fs, num::NonZeroU32, path::Path, sync::Arc};

use pplx_space_byte_size::MemorySize;
use pplx_space_execution_common::environment::EnvironmentDefinition;
use pplx_space_execution_spec::*;
use pplx_space_node_mgr_client::proto::resolve_execution_environment_request::Compatible;
use pplx_space_node_mgr_client::proto::*;
use pplx_space_node_runtime_core::catalog::CompiledEnvironment;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::LocalArtifactId;
use tonic::Code;

use super::tests::environments;
use super::{
    CheckpointSidecarSource::{Local as LOCAL, RemoteStaged as REMOTE},
    LocalRestoreCompatibility as Compat, checkpoint_producer_execution as read_exec,
    checkpoint_producer_snapshot_execution as read_snap_exec,
    refuse_superseded_checkpoint_with_client as dir_client,
    refuse_superseded_checkpoint_with_node as dir_node,
    refuse_superseded_execution_with_client as exec_client,
    refuse_superseded_execution_with_node as exec_node,
};
use crate::auto_lifecycle_delete_receipts::RouteIdentityProvenance::Unfenced;
use crate::db::{self, SandboxRow};
use crate::node_manager_transport::{NodeManagerConnector, fake::FakeNodeManager};
use crate::proto::{SpaceApiRouteIdentity, StartRequest};
use crate::service::create::StartFromCheckpointLaunch;
use crate::service::create_support::RestoredSnapshotProvenance;
use crate::service::network_policy::network_policy_to_proto;
use crate::service::tail_support::connect_node;
use crate::service::{SandboxManagerService, SandboxManagerServiceOptions};
use crate::snapshot_upload::{SNAPSHOT_METADATA_VERSION as V2, SnapshotMeta};
use crate::state::{SandboxState, SandboxStatus};
use crate::template_resolver::fake::FakeTemplateResolver;

const FP: Code = Code::FailedPrecondition;

fn w(dir: &Path, name: &str, bytes: &[u8]) {
    fs::write(dir.join(name), bytes).unwrap();
}
fn jb<T: serde::Serialize>(v: &T) -> Vec<u8> {
    serde_json::to_vec(v).unwrap()
}
fn sem(e: &ExecutionMetadata) -> SnapshotExecutionMetadata {
    SnapshotExecutionMetadata::new(e.clone()).unwrap()
}
fn write_rt(dir: &Path, e: &ExecutionMetadata) {
    w(dir, "runtime.json", &jb(&sem(e)));
}
fn is_err<T: std::fmt::Debug>(r: Result<T, tonic::Status>, code: Code) {
    assert_eq!(r.unwrap_err().code(), code);
}
fn ok_resp(
    d: &EnvironmentDefinition,
    e: &ExecutionMetadata,
) -> Result<ResolveExecutionEnvironmentResponse, tonic::Status> {
    Ok(ResolveExecutionEnvironmentResponse {
        definition: Some(d.into()),
        execution: Some(e.into()),
        accepted_selection: ExecutionEnvironmentSelection::Restore as i32,
    })
}
fn snap_meta(v: u32, rt: &str, exec: Option<&ExecutionMetadata>) -> SnapshotMeta {
    let j = serde_json::json!({
        "version": v, "sandbox_id": SandboxId::new().to_string(), "size_bytes": 16,
        "created_at": "2026-01-01T00:00:00Z", "source": {"runtime": rt, "template_id": "default"}
    });
    let mut m: SnapshotMeta = serde_json::from_value(j).unwrap();
    m.execution = exec.map(sem);
    m
}

struct Fx {
    _tmp: tempfile::TempDir,
    svc: SandboxManagerService,
    id: SandboxId,
    inst: std::path::PathBuf,
    sdir: std::path::PathBuf,
}

fn svc_with(
    state: SandboxState,
    binding: Option<&ExecutionMetadata>,
    base_dir: Option<String>,
    node: Option<NodeManagerConnector>,
) -> Fx {
    let tmp = tempfile::tempdir().unwrap();
    let conn = db::test_conn();
    let id = SandboxId::new();
    let id_s = id.to_string();
    db::fixture::insert_test_sandbox(&conn, &id_s, state);
    if let Some(exec) = binding {
        db::upsert_sandbox_execution_metadata(&conn, &id_s, exec).unwrap();
    }
    let cache = tmp.path().join("cache");
    let (inst, sdir) = (
        cache.join(&id_s).join("instance"),
        cache.join(&id_s).join("snapshot"),
    );
    fs::create_dir_all(&inst).unwrap();
    fs::create_dir_all(&sdir).unwrap();
    let mut opts = SandboxManagerServiceOptions::for_test_in(tmp.path());
    opts.create_cache_dir = Some(cache);
    opts.sandbox_runtime_live = Arc::new(|_| false);
    if base_dir.is_some() || node.is_some() {
        let resp = pplx_space_template_mgr_client::proto::GetTemplateResponse {
            snapshot_dir: base_dir,
            network_policy: Some(network_policy_to_proto(&Default::default())),
            network_policy_authority: db::PolicyAuthority::Local.as_proto_i32(),
            ..Default::default()
        };
        opts.template_resolver = Arc::new(FakeTemplateResolver::new(move || {
            Ok(tonic::Response::new(resp.clone()))
        }));
    }
    if let Some(nm) = node {
        opts.node_manager = nm;
    }
    let svc = SandboxManagerService::new_with_options(conn, opts);
    Fx {
        _tmp: tmp,
        svc,
        id,
        inst,
        sdir,
    }
}

fn row_with(binding: Option<&ExecutionMetadata>) -> SandboxRow {
    let fx = svc_with(SandboxState::Suspended, binding, None, None);
    fx.svc.lookup_sandbox(&fx.id.to_string()).unwrap()
}

fn kcomp(ch: &str, with_fmt: bool) -> ArtifactComponentMetadata {
    ArtifactComponentMetadata {
        kind: ArtifactComponentKind::Kernel,
        role: Some(ArtifactComponentRole::parse("boot").unwrap()),
        version: Some(ArtifactVersion::parse("6.1.155").unwrap()),
        digest: Some(format!("sha256:{}", ch.repeat(64)).parse().unwrap()),
        format: with_fmt.then(|| ArtifactFormat::parse("vmlinux").unwrap()),
    }
}

fn patch_json<T: serde::Serialize + serde::de::DeserializeOwned>(
    base: &T,
    key: &str,
    val: serde_json::Value,
) -> T {
    let mut v = serde_json::to_value(base).unwrap();
    v[key] = val;
    serde_json::from_value(v).unwrap()
}

fn clone_def(
    base: &EnvironmentDefinition,
    rt_ch: &str,
    k_ch: Option<&str>,
) -> (EnvironmentDefinition, ExecutionMetadata) {
    let hex = |c: &str| format!("sha256:{}", c.repeat(64)).parse().unwrap();
    let mut spec = base.descriptor().spec().clone();
    let RuntimeBinding::ManagedRelease(rel) = &mut spec.runtime;
    rel.digest = hex(rt_ch);
    if let Some(ch) = k_ch {
        let d = hex(ch);
        match &mut spec.boot {
            BootProfile::LinuxDirectV1 { kernel } => kernel.digest = d,
            BootProfile::ArtifactsV1 { artifacts, .. } => {
                let mut c = artifacts[0].component().clone();
                c.digest = d;
                let (r, f) = (artifacts[0].role().clone(), artifacts[0].format().clone());
                artifacts[0] = BootArtifact::new(r, c, f);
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
    let host_arch = crate::service::tail_support::host_architecture().unwrap();
    let u0 = ExecutionMetadata::initial_firecracker(e0.guest().architecture, vec![]);
    let sm = |v, rt, e| jb(&snap_meta(v, rt, e));
    let (v2_e1, v2_e0, v2_u0) = (
        sm(V2, "fc", Some(&e1)),
        sm(V2, "fc", Some(&e0)),
        sm(V2, "fc", Some(&u0)),
    );
    let (v2_none, v2_bad_rt) = (sm(V2, "fc", None), sm(V2, "ch", Some(&e1)));
    let (v1_fc, v1_ch) = (sm(1, "fc", None), sm(1, "ch", None));
    let v1_mod = |f: fn(&mut SnapshotMeta)| {
        let mut m = snap_meta(1, "fc", None);
        f(&mut m);
        jb(&m)
    };
    let v1_prt =
        v1_mod(|m| m.source.runtime_version = Some(RuntimeVersion::parse("1.15.1").unwrap()));
    let v1_pk = v1_mod(|m| m.source.kernel_digest = Some(format!("sha256:{}", "a".repeat(64))));
    let s_ok: &[u8] = br#"{"name":"s","type":"full","timestamp":"2026-01-01T00:00:00Z"}"#;
    let s_nots: &[u8] = br#"{"name":"s","type":"full"}"#;
    let s_ex: &[u8] =
        br#"{"name":"s","type":"full","timestamp":"2026-01-01T00:00:00Z","execution":{}}"#;
    let (r0, r1, s0, s1) = (
        Some(&e0),
        Some(&e1),
        Some(e0.environment()),
        Some(e1.environment()),
    );

    let v1_e0_exp = (host_arch == e0.guest().architecture).then_some(e0.environment());
    for (n, src, rt, snap, exp) in [
        ("local_matching_v2", LOCAL, r1, Some(&v2_e1[..]), s1),
        ("local_runtime_only", LOCAL, r1, None, s1),
        ("local_v2_only", LOCAL, None, Some(&v2_e1), s1),
        ("local_e0_with_unbound_v2", LOCAL, r0, Some(&v2_u0), s0),
        ("local_e1_rejects_unbound_v2", LOCAL, r1, Some(&v2_u0), None),
        ("local_v1_fc_rejects_e1_rt", LOCAL, r1, Some(&v1_fc), None),
        ("local_v1_partial_rt", LOCAL, r0, Some(&v1_prt), None),
        ("local_v1_partial_kernel", LOCAL, r0, Some(&v1_pk), None),
        ("remote_v1_stale_rt", REMOTE, r1, Some(&v1_fc), Some(None)),
        ("remote_v2_stale_rt", REMOTE, r0, Some(&v2_e1), s1),
        ("remote_no_snap", REMOTE, r0, None, None),
        ("remote_sched_snap", REMOTE, r0, Some(s_ok), None),
        ("local_v2_bad_rt", LOCAL, None, Some(&v2_bad_rt), None),
        ("local_v1_mismatched_kind", LOCAL, r0, Some(&v1_ch), None),
        ("local_v2_disagreement", LOCAL, r1, Some(&v2_e0), None),
        ("local_v2_missing_exec", LOCAL, r1, Some(&v2_none), None),
        ("local_sched_valid", LOCAL, r1, Some(s_ok), s1),
        ("local_sched_no_ts", LOCAL, r1, Some(s_nots), None),
        ("local_sched_with_exec", LOCAL, r1, Some(s_ex), None),
        ("local_empty_object", LOCAL, r1, Some(b"{}"), None),
        ("local_corrupt_snapshot", LOCAL, r1, Some(b"{bad"), None),
        ("local_both_absent_e0", LOCAL, None, None, Some(None)),
        ("local_v1_e0", LOCAL, r0, Some(&v1_fc), v1_e0_exp),
    ] {
        let d = tempfile::tempdir().unwrap();
        if let Some(exec) = rt {
            write_rt(d.path(), exec);
        }
        if let Some(b) = snap {
            w(d.path(), "snapshot.json", b);
        }
        let res = read_exec(d.path(), src);
        match exp {
            Some(env) => assert_eq!(res.unwrap().environment(), env, "{n}"),
            None => assert!(res.is_err(), "{n}: {res:?}"),
        }
    }

    let ub_a = ExecutionMetadata::initial_firecracker(host_arch, vec![kcomp("1", true)]);
    let ub_b = ExecutionMetadata::initial_firecracker(host_arch, vec![kcomp("2", true)]);
    let d = tempfile::tempdir().unwrap();
    write_rt(d.path(), &ub_a);
    w(d.path(), "snapshot.json", &v1_fc);
    if let Ok(m) = read_exec(d.path(), LOCAL) {
        assert_eq!(m.components(), ub_a.components());
        assert_eq!(
            super::local_restore_compatibility(&m, &ub_b),
            Compat::Incompatible
        );
    }
    fs::remove_file(d.path().join("snapshot.json")).unwrap();
    let rt_path = d.path().join("runtime.json");
    w(d.path(), "runtime.json", b"{bad");
    read_exec(d.path(), LOCAL).unwrap_err();
    let target = d.path().join("real.json");
    write_rt(d.path(), &e1);
    fs::rename(&rt_path, &target).unwrap();
    std::os::unix::fs::symlink(&target, &rt_path).unwrap();
    read_exec(d.path(), LOCAL).unwrap_err();
    fs::remove_file(&rt_path).unwrap();
    let oversized = vec![b' '; (super::MAX_SIDECAR_JSON_BYTES + 1) as usize];
    w(d.path(), "snapshot.json", &oversized);
    read_exec(d.path(), LOCAL).unwrap_err();
}

#[tokio::test]
async fn refuse_superseded_local_catalog_components_and_restore_selection() {
    let (e0, e1) = environments();
    let compiled = CompiledEnvironment::for_architecture(e0.guest().architecture).unwrap();
    let base = compiled[0].definition();
    let [(p_d, p), (r_d, r), (i_d, i), (x_d, x), (u_d, u), (n_d, n)] = [
        ("a", None),
        ("f", None),
        ("b", Some("e")),
        ("9", None),
        ("c", None),
        ("d", None),
    ]
    .map(|(rev, k)| clone_def(base, rev, k));
    let k = [base, &p_d, &r_d, &i_d, &x_d, &u_d, &n_d].map(|d| d.reference().to_string());
    let (e0_d, e0_c, p_e, i_e) = (base.clone(), e0.clone(), p.clone(), i.clone());
    let calls = Arc::new(AtomicUsize::new(0));
    let c = calls.clone();
    let handler = move |req: ResolveExecutionEnvironmentRequest| {
        c.fetch_add(1, Ordering::SeqCst);
        let Some(Compatible::RestoreSource(src)) = &req.compatible else {
            return Err(tonic::Status::invalid_argument("must use RestoreSource"));
        };
        match src.environment.as_deref() {
            Some(s) if s == k[0] => ok_resp(&e0_d, &e0_c),
            Some(s) if s == k[1] || s == k[2] => ok_resp(&p_d, &p_e),
            Some(s) if s == k[3] => ok_resp(&i_d, &i_e),
            Some(s) if s == k[4] => Err(tonic::Status::failed_precondition("revoked")),
            Some(s) if s == k[5] => Err(tonic::Status::unavailable("restarting")),
            Some(s) if s == k[6] => Err(tonic::Status::internal("inventory io")),
            _ => Err(tonic::Status::not_found("unknown")),
        }
    };
    let node = FakeNodeManager::default()
        .unary("ResolveExecutionEnvironment", handler)
        .serve();

    let mut opt_c = e1.components().to_vec();
    opt_c[0].format = None;
    let e1_opt = patch_json(&e1, "components", serde_json::to_value(opt_c).unwrap());
    let bad_k = serde_json::to_value([kcomp("2", true)]).unwrap();
    let e1_bad_k = patch_json(&e1, "components", bad_k);
    let mut bad_rt = serde_json::to_value(&e1).unwrap();
    bad_rt["runtime"]["version"] = serde_json::json!("99.99.99");
    let e1_bad_rt: ExecutionMetadata = serde_json::from_value(bad_rt).unwrap();
    let arch = e0.guest().architecture;
    let ub_a = ExecutionMetadata::initial_firecracker(arch, vec![kcomp("1", true)]);
    let ub_b = ExecutionMetadata::initial_firecracker(arch, vec![kcomp("2", true)]);
    let conn = node.connector();

    for (saved, prod, ok) in [
        (Some(&e0), &e0, true),
        (Some(&e1), &e1, true),
        (Some(&e1), &e0, false),
        (Some(&e0), &e1, false),
        (None, &e0, true),
        (Some(&e1), &e1_bad_k, false),
        (Some(&e1_bad_rt), &e1_bad_rt, false),
        (Some(&e1), &e1_opt, true),
        (Some(&ub_a), &ub_b, false),
    ] {
        let dir = tempfile::tempdir().unwrap();
        write_rt(dir.path(), prod);
        let res = dir_node(&conn, &row_with(saved), dir.path(), LOCAL, true).await;
        if ok {
            res.unwrap();
        } else {
            is_err(res, FP);
        }
    }

    let dir = tempfile::tempdir().unwrap();
    w(dir.path(), "runtime.json", b"{corrupt");
    let r1 = dir_node(&conn, &row_with(None), dir.path(), LOCAL, true).await;
    is_err(r1, FP);
    write_rt(dir.path(), &e0);
    let mut cl = connect_node(&conn).await.unwrap();
    let r2 = dir_client(&mut cl, &row_with(Some(&e1)), dir.path(), LOCAL, true).await;
    is_err(r2, FP);

    let p_row = row_with(Some(&p));
    let before = calls.load(Ordering::SeqCst);
    exec_client(&mut cl, &p_row, &e0, Some(&p)).await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), before);
    let i_nc = patch_json(&i, "components", serde_json::json!([]));
    let u0 = ExecutionMetadata::initial_firecracker(arch, vec![]);
    for (saved, prod, want, calls_node) in [
        (&p, &e0, None, true),
        (&r, &p, None, true),
        (&p, &x, Some(FP), true),
        (&i, &e0, Some(FP), false),
        (&i_nc, &u0, Some(FP), true),
        (&u, &e0, Some(Code::Unavailable), true),
        (&n, &e0, Some(Code::Internal), true),
    ] {
        let before_c = calls.load(Ordering::SeqCst);
        let res = exec_client(&mut cl, &row_with(Some(saved)), prod, None).await;
        match want {
            None => res.unwrap(),
            Some(c) => is_err(res, c),
        }
        assert_eq!(calls.load(Ordering::SeqCst) > before_c, calls_node);
    }
}

#[tokio::test(start_paused = true)]
async fn rollback_preflight_times_out_on_stalled_node_manager() {
    let (e0, _) = environments();
    let compiled = CompiledEnvironment::for_architecture(e0.guest().architecture).unwrap();
    let (_, unknown) = clone_def(compiled[0].definition(), "7", None);
    let stall = |_: ResolveExecutionEnvironmentRequest| {
        std::future::pending::<Result<ResolveExecutionEnvironmentResponse, tonic::Status>>()
    };
    let node = FakeNodeManager::default()
        .unary_async("ResolveExecutionEnvironment", stall)
        .serve();
    let dir = tempfile::tempdir().unwrap();
    write_rt(dir.path(), &e0);
    let mut cl = connect_node(&node.connector()).await.unwrap();
    let res = dir_client(&mut cl, &row_with(Some(&unknown)), dir.path(), LOCAL, true).await;
    is_err(res, Code::DeadlineExceeded);
}

#[tokio::test]
async fn state_format_v1_contradictions_and_allocation_merge_rules() {
    let (e0, e1) = environments();
    let fx = svc_with(SandboxState::Suspended, Some(&e0), None, None);
    let sandbox = fx.svc.lookup_sandbox(&fx.id.to_string()).unwrap();
    let sf = |v: &str| {
        let val = serde_json::json!({"format": FIRECRACKER_STATE_FORMAT, "version": v});
        patch_json(
            &ExecutionMetadata::initial_firecracker(e0.guest().architecture, vec![]),
            "state_format",
            val,
        )
    };
    let (sf90, sf91, sf10) = (sf("9.0.0"), sf("9.1.0"), sf("10.0.0"));
    for (a, b, exp) in [
        (&sf90, &sf10, Compat::Incompatible),
        (&sf10, &sf90, Compat::Incompatible),
        (&sf90, &sf91, Compat::Compatible),
        (&sf91, &sf90, Compat::Incompatible),
    ] {
        assert_eq!(super::local_restore_compatibility(a, b), exp);
    }
    assert!(super::parse_state_version("v9.0.0").is_some());
    assert!(super::parse_state_version("vv9.0.0").is_none());

    let arch = e0.guest().architecture;
    super::resolve_snapshot_meta_execution(&snap_meta(1, "fc", Some(&e1)), arch).unwrap_err();
    let vcpu = |n| Some(VcpuCount::new(NonZeroU32::new(n).unwrap()));
    let mib = |n| Some(MemorySize::mib(n).unwrap());
    let mut good_v1 = snap_meta(1, "fc", Some(&e0));
    good_v1.execution = Some(
        sem(&e0)
            .with_cpu_budget(vcpu(2))
            .with_guest_memory(mib(2048)),
    );
    let res = super::resolve_snapshot_meta_execution(&good_v1, arch).unwrap();
    assert_eq!(res.cpu_budget().map(|v| v.get().get()), Some(2));
    assert_eq!(res.guest_memory().map(|m| m.as_mib_ceil()), Some(2048));
    exec_node(&fx.svc.node_manager, &sandbox, &res.into_execution())
        .await
        .unwrap();

    let dir = tempfile::tempdir().unwrap();
    let intel = Some(HostCpu::parse("genuineintel-6-85-7").unwrap());
    let amd = Some(HostCpu::parse("authenticamd-25-1-1").unwrap());
    let rt = jb(&sem(&e0).with_cpu_budget(vcpu(4)).with_host_cpu(intel));
    w(dir.path(), "runtime.json", &rt);
    let ws = |exec| {
        let mut s = snap_meta(V2, "fc", None);
        s.execution = Some(exec);
        w(dir.path(), "snapshot.json", &jb(&s));
    };
    ws(sem(&e0).with_guest_memory(mib(4096)));
    let merged = read_snap_exec(dir.path(), LOCAL).unwrap();
    assert_eq!(merged.cpu_budget().map(|b| b.get().get()), Some(4));
    assert_eq!(merged.guest_memory().map(|m| m.as_mib_ceil()), Some(4096));
    ws(sem(&e0).with_cpu_budget(vcpu(2)));
    read_snap_exec(dir.path(), LOCAL).unwrap_err();
    ws(sem(&e0).with_host_cpu(amd));
    assert!(
        read_snap_exec(dir.path(), LOCAL)
            .unwrap_err()
            .contains("host_cpu")
    );
}

#[tokio::test]
async fn start_from_checkpoint_supersession_and_remote_replacement() {
    let (e0, e1) = environments();
    let compiled = CompiledEnvironment::for_architecture(e0.guest().architecture).unwrap();
    let def = |e| {
        CompiledEnvironment::of_execution(&compiled, e)
            .unwrap()
            .definition()
            .clone()
    };
    let (e0_d, e1_d) = (def(&e0), def(&e1));
    let allocs = Arc::new(AtomicUsize::new(0));
    let (a, e1_ref, e0_c, e1_c) = (
        allocs.clone(),
        e1_d.reference().to_string(),
        e0.clone(),
        e1.clone(),
    );
    let resolve = move |req: ResolveExecutionEnvironmentRequest| {
        let is_e1 = match &req.compatible {
            Some(Compatible::RestoreSource(s)) => s.environment.as_deref() == Some(&e1_ref),
            _ => req.reference.as_deref() == Some(&e1_ref),
        };
        if is_e1 {
            ok_resp(&e1_d, &e1_c)
        } else {
            ok_resp(&e0_d, &e0_c)
        }
    };
    let node = FakeNodeManager::default()
        .unary("GetNetworkPoolStatus", |_: NetworkPoolStatusRequest| {
            Ok(NetworkPoolStatusResponse {
                sandbox_cgroup_memory_mib: 4096,
                sandbox_guest_memory_max_mib: 3968,
                sandbox_memory_headroom_mib: 128,
                ..Default::default()
            })
        })
        .unary("ResolveExecutionEnvironment", resolve)
        .unary("Allocate", move |_: AllocateRequest| {
            a.fetch_add(1, Ordering::SeqCst);
            Err::<AllocateResponse, _>(tonic::Status::aborted("reached_allocate"))
        })
        .serve();

    let remote = RestoredSnapshotProvenance {
        storage_uri: Some("s3://bucket/newer-e1".into()),
        remote_snapshot_staged: true,
        remote_replaces_residual_binding: true,
        ..Default::default()
    };
    let ch_val = serde_json::json!({"kind": "cloud-hypervisor", "version": "48.0.0"});
    let ch = patch_json(&e0, "runtime", ch_val);
    for (row_e, rt_e, snap, prov, want_code, want_allocs) in [
        (&e1, &e0, None, Default::default(), FP, 0),
        (
            &e0,
            &e0,
            Some(("fc", &e1)),
            remote.clone(),
            Code::Aborted,
            1,
        ),
        (&e0, &ch, Some(("ch", &ch)), remote, FP, 0),
    ] {
        allocs.store(0, Ordering::SeqCst);
        let fx = svc_with(
            SandboxState::Suspended,
            Some(row_e),
            None,
            Some(node.connector()),
        );
        let id_s = fx.id.to_string();
        w(&fx.inst, "rootfs.ext4", b"");
        let meta = pplx_space_artifact_model::SandboxArtifactMetadata::new(
            fx.id,
            row_e.clone(),
            "seed".parse().unwrap(),
            None,
        );
        w(fx.inst.parent().unwrap(), "metadata.json", &jb(&meta));
        w(&fx.sdir, "memory", &vec![0u8; 4096]);
        write_rt(&fx.sdir, rt_e);
        if let Some((rt_name, se)) = snap {
            let b = jb(&snap_meta(V2, rt_name, Some(se)));
            w(&fx.sdir, "snapshot.json", &b);
        }
        let mut row = fx.svc.lookup_sandbox(&id_s).unwrap();
        row.template_hash = None;
        let launch = StartFromCheckpointLaunch {
            vcpu: None,
            activation_auto_lifecycle: None,
            operation_activation_attempt_id: None,
            sandbox: &row,
            blocking: false,
            netns_path: None,
            target_state: SandboxState::Started,
            execution_generation: None,
            space_api_route_identity: Default::default(),
            route_identity_provenance: Unfenced,
            open_activation_claim_eligible: false,
            restored_snapshot: prov,
            expected_node_execution: None,
        };
        is_err(fx.svc.start_from_checkpoint(launch).await, want_code);
        assert_eq!(allocs.load(Ordering::SeqCst), want_allocs);
        if want_allocs == 0 {
            let st = fx.svc.lookup_sandbox(&id_s).unwrap().state;
            assert_eq!(st, SandboxStatus::from(SandboxState::Suspended));
        }
    }
}

#[tokio::test]
async fn start_legacy_and_warm_start_refuse_superseded_without_mutation() {
    let (e0, e1) = environments();
    let req = |id: &str, cp: Option<&str>, from_warm: bool| StartRequest {
        sandbox_id: id.to_owned(),
        checkpoint: cp.map(str::to_owned),
        from_warm,
        route_identity: Some(SpaceApiRouteIdentity {
            sandbox_id: Some(id.to_owned()),
            route_generation: Some(1),
            execution_generation: Some(1),
            ..Default::default()
        }),
        ..Default::default()
    };

    let fx = svc_with(SandboxState::Suspended, Some(&e1), None, None);
    let id_s = fx.id.to_string();
    w(&fx.sdir, "vmstate", b"v");
    w(&fx.sdir, "memory", b"m");
    write_rt(&fx.sdir, &e0);
    let r = fx
        .svc
        .start_sandbox(req(&id_s, Some("suspend"), false), false)
        .await;
    is_err(r, FP);
    let row = fx.svc.lookup_sandbox(&id_s).unwrap();
    assert!(row.current_local_artifact_id.is_none());
    assert_eq!(row.execution_metadata.as_ref(), Some(&e1));

    let base_tmp = tempfile::tempdir().unwrap();
    let base_dir = base_tmp.path();
    w(base_dir, "vmstate.base", b"v");
    w(base_dir, "snapshot.base", b"m");
    write_rt(base_dir, &e1);
    for base_copy in [false, true] {
        let base_opt = base_copy.then(|| base_dir.to_string_lossy().into_owned());
        let fx = svc_with(SandboxState::Stopped, Some(&e1), base_opt, None);
        let id_s = fx.id.to_string();
        if base_copy {
            let b = jb(&snap_meta(V2, "fc", Some(&e0)));
            w(&fx.sdir, "snapshot.json", &b);
        } else {
            w(&fx.sdir, "vmstate", b"v");
            w(&fx.sdir, "memory", b"m");
            write_rt(&fx.sdir, &e0);
        }
        let pin = LocalArtifactId::new();
        let ex = fx.svc.lookup_sandbox(&id_s).unwrap().node_execution_id;
        let la = &fx.svc.local_artifacts;
        la.publish_stopped(&id_s, ex, pin, &fx.inst.to_string_lossy())
            .unwrap();
        let r = fx.svc.start_sandbox(req(&id_s, None, true), false).await;
        is_err(r, FP);
        assert!(!base_copy || !fx.sdir.join("vmstate").exists());
        let after = fx.svc.lookup_sandbox(&id_s).unwrap();
        assert_eq!(after.state, SandboxStatus::from(SandboxState::Stopped));
        assert_eq!(after.current_local_artifact_id, Some(pin));
    }
}
