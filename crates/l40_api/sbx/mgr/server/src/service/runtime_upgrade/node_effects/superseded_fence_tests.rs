//! Reader-only tests for superseded-checkpoint fencing and mixed-version Restore selection.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::{fs, num::NonZeroU32, os::unix::fs::PermissionsExt, path::Path, sync::Arc};

use pplx_space_artifact_model::SnapshotArtifact as Art;
use pplx_space_byte_size::MemorySize;
use pplx_space_execution_common::environment::EnvironmentDefinition;
use pplx_space_execution_spec::*;
use pplx_space_node_mgr_client::environment_selection::SelectedEnvironment;
use pplx_space_node_mgr_client::proto::{resolve_execution_environment_request::Compatible, *};
use pplx_space_node_runtime_core::catalog::CompiledEnvironment;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::{ArtifactKind, ArtifactOrigin, LocalArtifactId};
use pplx_space_subject_model::SubjectId;
use pplx_space_volmgr_client::*;
use tonic::Code;

use super::{
    CheckpointSidecarOptions as Opts, PriorRestoreSelection as Prior, tests::environments, *,
};
use crate::node_manager_transport::{NodeManagerConnector, fake::FakeNodeManager};
use crate::proto::{RollbackRequest, SpaceApiRouteIdentity};
use crate::service::{
    SandboxManagerService, SandboxManagerServiceOptions, activation_support::internal_request,
    create_support::effective_base_snapshot_runtime_metadata,
    environment_selection::select_restore_with_client, tail_support::connect_node,
};
use crate::snapshot_upload::{SNAPSHOT_METADATA_VERSION as V2, SnapshotMeta};
use crate::{db, db::SandboxRow, state::SandboxState};

const FP: Code = Code::FailedPrecondition;
fn w(d: &Path, n: &str, b: &[u8]) {
    fs::write(d.join(n), b).unwrap();
}
fn jb<T: serde::Serialize>(v: &T) -> Vec<u8> {
    serde_json::to_vec(v).unwrap()
}
fn wj<T: serde::Serialize>(d: &Path, n: &str, v: &T) {
    w(d, n, &jb(v));
}
fn sem(e: &ExecutionMetadata) -> SnapshotExecutionMetadata {
    SnapshotExecutionMetadata::new(e.clone()).unwrap()
}
fn env(m: SnapshotExecutionMetadata) -> Option<EnvironmentReference> {
    m.into_execution().environment()
}
fn fp<T>(r: Result<T, tonic::Status>) {
    assert_eq!(r.err().unwrap().code(), FP);
}
fn sm(v: u32, e: Option<SnapshotExecutionMetadata>) -> SnapshotMeta {
    let mut m: SnapshotMeta = serde_json::from_value(serde_json::json!({
        "version": v, "sandbox_id": SandboxId::new().to_string(), "size_bytes": 16,
        "created_at": "2026-01-01T00:00:00Z", "source": {"runtime": "fc", "template_id": "default"}
    }))
    .unwrap();
    m.execution = e;
    m
}
fn clone_def(base: &EnvironmentDefinition, rc: &str) -> (EnvironmentDefinition, ExecutionMetadata) {
    let mut spec = base.descriptor().spec().clone();
    let RuntimeBinding::ManagedRelease(rel) = &mut spec.runtime;
    rel.digest = format!("sha256:{}", rc.repeat(64)).parse().unwrap();
    let def = EnvironmentDefinition::new(EnvironmentDescriptor::try_from(spec).unwrap());
    (def.clone(), def.execution_requirements().unwrap())
}
fn mk_svc(
    st: SandboxState,
    bind: Option<&ExecutionMetadata>,
    nm: Option<NodeManagerConnector>,
) -> (tempfile::TempDir, SandboxManagerService, String) {
    let (tmp, conn, s) = (
        tempfile::tempdir().unwrap(),
        db::test_conn(),
        SandboxId::new().to_string(),
    );
    db::fixture::insert_test_sandbox(&conn, &s, st);
    if let Some(e) = bind {
        db::upsert_sandbox_execution_metadata(&conn, &s, e).unwrap();
    }
    let cache = tmp.path().join("cache");
    fs::create_dir_all(cache.join(&s)).unwrap();
    let mut o = SandboxManagerServiceOptions::for_test_in(tmp.path());
    (o.create_cache_dir, o.sandbox_runtime_live) = (Some(cache), Arc::new(|_: &str| false));
    o.node_manager = nm.unwrap_or(o.node_manager);
    (tmp, SandboxManagerService::new_with_options(conn, o), s)
}
fn row_of(b: Option<&ExecutionMetadata>) -> SandboxRow {
    let (_t, svc, s) = mk_svc(SandboxState::Suspended, b, None);
    svc.lookup_sandbox(&s).unwrap()
}

#[tokio::test]
async fn sidecar_decoding_symlink_encrypted_and_retry_provenance() {
    let (e0, e1) = environments();
    let e1e = e1.environment();
    let rraw = read_checkpoint_execution_and_memory_with_options;
    let rs = |r: &Path, s: &[&str], o| rraw(r, s, &o, false);
    let env_of = |r: &Path, s: &[&str], o| env(rs(r, s, o).unwrap());
    let sc = |rem, rt: &ExecutionMetadata, sn: &[u8]| {
        let d = tempfile::tempdir().unwrap();
        wj(d.path(), "runtime.json", &sem(rt));
        w(d.path(), "snapshot.json", sn);
        rs(d.path(), &[], Opts::for_suspend_sandbox(&row_of(None), rem)).map(env)
    };
    let v2_1 = jb(&sm(V2, Some(sem(&e1))));
    let (v2_0, v1) = (jb(&sm(V2, Some(sem(&e0)))), jb(&sm(1, None)));
    let sched = jb(&serde_json::json!({
        "name": "f", "type": "full", "timestamp": "2026-01-01T00:00:00Z", "label": "x".repeat(2 << 20)
    }));
    let inv = jb(&serde_json::json!({
        "name": "f", "timestamp": "t", "sandbox_id": "s", "label": "l",
        "source": {"template_id": "tpl", "content_hash": "abc"}
    }));
    assert_eq!(sc(false, &e1, &v2_1).unwrap(), e1e);
    sc(false, &e1, &v2_0).unwrap_err();
    for s in [&sched[..], &inv[..], br#"{"label":"m"}"#] {
        assert_eq!(sc(false, &e1, s).unwrap(), e1e);
    }
    assert_eq!(sc(true, &e0, &v2_1).unwrap(), e1e);
    assert_eq!(sc(true, &e1, &v1).unwrap(), None);
    let (root, sid) = (tempfile::tempdir().unwrap(), SandboxId::new().to_string());
    let (real, inst) = (
        root.path().join("real"),
        root.path().join(&sid).join("instance"),
    );
    fs::create_dir_all(&real).unwrap();
    fs::create_dir_all(&inst).unwrap();
    wj(&real, "runtime.json", &sem(&e1));
    std::os::unix::fs::symlink(&real, root.path().join("link")).unwrap();
    rs(root.path(), &["link"], Opts::default()).unwrap_err();
    let mut enc = row_of(Some(&e0));
    (enc.id, enc.volume_encryption) = (sid.clone(), true);
    let (so, wo) = (Opts::for_suspend_sandbox, Opts::for_warm_existing);
    let (eo, sp) = (so(&enc, false), [sid.as_str(), "snapshot"]);
    rs(root.path(), &sp, eo.clone()).unwrap_err();
    for f in ["cow.luks", "snapshot.luks"] {
        w(&inst, f, b"k");
        fs::set_permissions(inst.join(f), fs::Permissions::from_mode(0o000)).unwrap();
    }
    assert_eq!(env_of(root.path(), &sp, eo.clone()), None);
    rs(root.path(), &sp, so(&enc, true)).unwrap_err();
    fs::remove_file(inst.join("cow.luks")).unwrap();
    std::os::unix::fs::symlink(inst.join("snapshot.luks"), inst.join("cow.luks")).unwrap();
    rs(root.path(), &sp, eo).unwrap_err();
    let (rsid, aid) = (SandboxId::new(), LocalArtifactId::new());
    let rdir = root.path().join(rsid.to_string()).join("snapshot");
    fs::create_dir_all(&rdir).unwrap();
    let mut rm = sm(V2, Some(sem(&e1)));
    (rm.sandbox_id, rm.local_artifact_id) = (rsid.to_string(), Some(aid));
    let sbytes = jb(&rm);
    let len = sbytes.len() as u64;
    wj(&rdir, "runtime.json", &sem(&e0));
    w(&rdir, "snapshot.json", &sbytes);
    let wpv = |n, raw, art: Option<Art>, k: &str, sz| {
        let p = verified_replica_provenance_path(n);
        let pn = p.file_name().unwrap().to_str().unwrap();
        let v = serde_json::json!({
            "version": VERIFIED_REPLICA_PROVENANCE_VERSION, "raw": raw, "snapshot_artifact": art,
            "subject_id": SubjectId::Sandbox(rsid).to_string(), "object_size": sz, "local_size": sz,
            "s3_uri": format!("s3://bucket/suspend_snapshots/{rsid}/{k}?region=us-east-1"),
        });
        wj(&rdir, pn, &v);
    };
    let mut rr = row_of(Some(&e1));
    rr.id = rsid.to_string();
    rr.current_local_artifact_id = Some(aid);
    rr.current_local_artifact_origin = Some(ArtifactOrigin::Suspend);
    let (opts, rp) = (so(&rr, false), [rr.id.as_str(), "snapshot"]);
    let (sj, mj) = ("snapshot.json", "metadata.json");
    for (raw, art, k, sz) in [
        (true, Some(Art::Metadata), mj, len),
        (false, Some(Art::Memory), mj, len),
        (false, Some(Art::Metadata), "vmstate", len),
        (false, Some(Art::Metadata), mj, len + 1),
    ] {
        wpv(sj, raw, art, k, sz);
        rs(root.path(), &rp, opts.clone()).unwrap_err();
    }
    wpv(sj, false, None, mj, len);
    let mut unpin = rr.clone();
    unpin.current_local_artifact_id = None;
    rs(root.path(), &rp, so(&unpin, false)).unwrap_err();
    rs(root.path(), &rp, opts.clone()).unwrap_err();
    w(&rdir, "vmstate", b"v");
    w(&rdir, "memory", b"m");
    rs(root.path(), &rp, opts.clone()).unwrap_err();
    for (n, a) in [("vmstate", Art::VmState), ("memory", Art::Memory)] {
        wpv(n, false, Some(a), a.file_name(), 1);
    }
    assert_eq!(env_of(root.path(), &rp, opts.clone()), e1e);
    let mp = pplx_space_volmgr_client::verified_replica_provenance_path("memory");
    let mp = rdir.join(mp.file_name().unwrap());
    std::fs::remove_file(&mp).unwrap();
    std::fs::create_dir(&mp).unwrap();
    assert!(matches!(
        checkpoint_execution_metadata_for_sandbox(&rr, root.path()).await,
        Err(Refusal::Retry(_))
    ));
    std::fs::remove_dir(&mp).unwrap();
    wpv(
        "memory",
        false,
        Some(Art::Memory),
        Art::Memory.file_name(),
        1,
    );
    let upg = checkpoint_execution_metadata_for_sandbox(&rr, root.path())
        .await
        .unwrap();
    assert_eq!(env(upg), e1e);
    let rw = |s: &[&str], o| rraw(root.path(), s, &o, true);
    assert_eq!(env(rw(&rp, wo(&rr)).unwrap()), e1e);
    let mut wpin = rr.clone();
    wpin.current_local_artifact_id = Some(LocalArtifactId::new());
    rw(&rp, wo(&wpin)).unwrap_err();
    assert!(matches!(
        checkpoint_execution_metadata_for_sandbox(&wpin, root.path()).await,
        Err(Refusal::Final(_))
    ));
    crate::snapshot_restore::replace_restored_sidecar(&rdir, &rm).unwrap();
    wpv(sj, false, Some(Art::Metadata), mj, len + 40);
    rs(root.path(), &rp, opts.clone()).unwrap_err();
    rm.rootfs_diff_format = Some("btrfs-send-v1".into());
    let mut orig_send = rm.clone();
    orig_send.rootfs_send_source_id = Some(uuid::Uuid::now_v7());
    let orig_len = serde_json::to_vec_pretty(&orig_send).unwrap().len() as u64;
    crate::snapshot_restore::replace_restored_sidecar(&rdir, &rm).unwrap();
    wpv(sj, false, Some(Art::Metadata), mj, orig_len);
    assert_eq!(env_of(root.path(), &rp, opts.clone()), e1e);
    w(&rdir, "vmstate", b"re-staged");
    rs(root.path(), &rp, opts).unwrap_err();
    rw(&["real"], wo(&rr)).unwrap_err();
    rw(&["real"], wo(&enc)).unwrap();
}

#[tokio::test]
async fn supersession_node_selection_and_warm_base_preflight() {
    let (e0, e1) = environments();
    let (e0e, e1e) = (e0.environment(), e1.environment());
    let cat = CompiledEnvironment::for_architecture(e0.guest().architecture).unwrap();
    let e0_d = CompiledEnvironment::of_execution(&cat, &e0)
        .unwrap()
        .definition();
    let [(p_d, p), (x_d, x), (cb_d, cb)] = ["a", "9", "1"].map(|rc| clone_def(e0_d, rc));
    let resolves = Arc::new(AtomicUsize::new(0));
    let rc = resolves.clone();
    let [p_ref, cb_ref, x_ref] = [&p_d, &cb_d, &x_d].map(|d| d.reference().to_string());
    let (p_d2, p2, cb_d2, cb2) = (p_d.clone(), p.clone(), cb_d.clone(), cb.clone());
    let h = move |req: ResolveExecutionEnvironmentRequest| {
        rc.fetch_add(1, Ordering::SeqCst);
        let env = match &req.compatible {
            Some(Compatible::RestoreSource(s)) => s.environment.as_deref(),
            _ => req.reference.as_deref(),
        };
        let resp = |d: &EnvironmentDefinition, e: &ExecutionMetadata, s| {
            Ok(ResolveExecutionEnvironmentResponse {
                definition: Some(d.into()),
                execution: Some(e.into()),
                accepted_selection: s as i32,
            })
        };
        match env {
            Some(e) if e == p_ref => resp(&p_d2, &p2, ExecutionEnvironmentSelection::Restore),
            Some(e) if e == cb_ref => resp(&cb_d2, &cb2, ExecutionEnvironmentSelection::ColdBoot),
            Some(e) if e == x_ref => Err(tonic::Status::failed_precondition("revoked")),
            _ => Err(tonic::Status::not_found("unknown")),
        }
    };
    let node = FakeNodeManager::default()
        .unary("ResolveExecutionEnvironment", h)
        .serve();
    let conn = node.connector();
    let [r0, r1, rp, ru] = [Some(&e0), Some(&e1), Some(&p), None].map(row_of);
    let d = tempfile::tempdir().unwrap();
    wj(d.path(), "runtime.json", &sem(&e0));
    let dnd = refuse_superseded_checkpoint_with_node;
    let chk = |r, b| dnd(&conn, r, (d.path(), &[]), Opts::default(), b);
    chk(&r0, true).await.unwrap();
    fp(chk(&r1, true).await);
    chk(&r1, false).await.unwrap();
    let (mut ru_bad, mut ru_ch) = (ru.clone(), ru);
    (ru_bad.execution_metadata_undecodable, ru_ch.runtime) = (true, "ch".into());
    fp(chk(&ru_bad, true).await);
    fp(chk(&ru_ch, false).await);
    let mut v1_v9 = sm(1, None);
    v1_v9.source.runtime_version = Some(e0.runtime().version.clone());
    v1_v9.source.state_format_version = Some("v9.0.0".parse().unwrap());
    let v9 = resolve_snapshot_meta_execution(&v1_v9, e0.guest().architecture).unwrap();
    assert_eq!(local_restore_compatibility(v9.execution(), &e0), Some(true));
    assert_eq!(local_restore_compatibility(&e0, v9.execution()), Some(true));
    assert_eq!(
        local_restore_compatibility(&e1, v9.execution()),
        Some(false)
    );
    assert_eq!(
        local_restore_compatibility(v9.execution(), &e1),
        Some(false)
    );
    for (a, b) in [(sem(&e0), v9.clone()), (v9, sem(&e0))] {
        assert_eq!(env(reconcile_sidecar_pair(d.path(), a, b).unwrap()), e0e);
    }
    let mut cl = connect_node(&conn).await.unwrap();
    let before = resolves.load(Ordering::SeqCst);
    let ecl = refuse_superseded_execution_with_client;
    let sel = SelectedEnvironment {
        definition: p_d,
        execution: p,
    };
    ecl(&mut cl, &rp, &e0, Prior::Selected(&sel)).await.unwrap();
    assert_eq!(resolves.load(Ordering::SeqCst), before);
    fp(ecl(&mut cl, &rp, &x, Prior::Unchecked).await);
    fp(select_restore_with_client(&mut cl, &cb).await);
    let (base, dst) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    wj(base.path(), "metadata.json", &sem(&e1));
    w(base.path(), "snapshot.base", &[0u8; 64]);
    let v2 = VcpuCount::new(NonZeroU32::new(2).unwrap());
    let eff = effective_base_snapshot_runtime_metadata(base.path(), Some(v2)).unwrap();
    let bmem = base.path().join("snapshot.base");
    let (ps, ss) = ([r1.id.as_str(), "snapshot"], ["sym", "snapshot"]);
    let pnd = refuse_superseded_prospective_checkpoint_with_node;
    let pr = |segs| pnd(&conn, &r1, eff.clone(), (dst.path(), segs), &bmem);
    pr(&ps).await.unwrap();
    std::os::unix::fs::symlink(base.path(), dst.path().join("sym")).unwrap();
    fp(pr(&ss).await);
    let snap = dst.path().join(&r1.id).join("snapshot");
    fs::create_dir_all(&snap).unwrap();
    let mm = sem(&e1).with_guest_memory(Some(MemorySize::mib(2048).unwrap()));
    let mut disk_m = sm(V2, Some(mm.clone()));
    disk_m.artifact_kind = Some(ArtifactKind::Disk);
    wj(&snap, "snapshot.json", &disk_m);
    pr(&ps).await.unwrap();
    let rraw = read_checkpoint_execution_and_memory_with_options;
    let rd = || rraw(dst.path(), &ps, &Opts::default(), false);
    rd().unwrap_err();
    wj(&snap, "runtime.json", &sem(&e1));
    assert_eq!(env(rd().unwrap()), e1e);
    wj(&snap, "snapshot.json", &sm(V2, Some(mm)));
    fp(pr(&ps).await);
    // Forced CAS-miss on raced warm-start restage returns Aborted without self-deadlocking.
    let slot = Arc::new(std::sync::OnceLock::<(Arc<SandboxManagerService>, String)>::new());
    let (sl, p_d3, p3, e0_d2, e0_2) = (
        slot.clone(),
        sel.definition,
        sel.execution.clone(),
        e0_d.clone(),
        e0.clone(),
    );
    let race_node = FakeNodeManager::default()
        .unary(
            "ResolveExecutionEnvironment",
            move |req: ResolveExecutionEnvironmentRequest| {
                let (svc, id) = sl.get().unwrap();
                let _ = db::restage_for_warm_start(&svc.db_conn().unwrap(), id).unwrap();
                let env = match &req.compatible {
                    Some(Compatible::RestoreSource(s)) => s.environment.as_deref(),
                    _ => req.reference.as_deref(),
                };
                let (d, e) = if env == Some(p_d3.reference().to_string().as_str()) {
                    (&p_d3, &p3)
                } else {
                    (&e0_d2, &e0_2)
                };
                Ok(ResolveExecutionEnvironmentResponse {
                    definition: Some(d.into()),
                    execution: Some(e.into()),
                    accepted_selection: ExecutionEnvironmentSelection::Restore as i32,
                })
            },
        )
        .serve();
    let (_t, svc, s) = mk_svc(
        SandboxState::Stopped,
        Some(&e0),
        Some(race_node.connector()),
    );
    let svc = Arc::new(svc);
    let _ = slot.set((svc.clone(), s.clone()));
    let ws = svc.cache_root().join(&s).join("snapshot");
    fs::create_dir_all(&ws).unwrap();
    let _ = ["vmstate", "memory"].map(|f| w(&ws, f, b"x"));
    wj(&ws, "runtime.json", &sem(&sel.execution));
    let req = crate::proto::StartRequest {
        sandbox_id: s,
        from_warm: true,
        ..Default::default()
    };
    let err = svc.start_sandbox(req, false).await.unwrap_err();
    assert_eq!(err.code(), Code::Aborted, "{err}");
}

#[tokio::test(start_paused = true)]
async fn rollback_rpc_refuses_superseded_memory_mismatch_and_stalled_node_before_mutation() {
    let (e0, e1) = environments();
    let cat = CompiledEnvironment::cached_for_architecture(e0.guest().architecture).unwrap();
    let (_, unknown) = clone_def(cat[0].definition(), "7");
    type Resp = Result<ResolveExecutionEnvironmentResponse, tonic::Status>;
    let stall = |_: ResolveExecutionEnvironmentRequest| std::future::pending::<Resp>();
    let node = FakeNodeManager::default()
        .unary_async("ResolveExecutionEnvironment", stall)
        .serve();
    let mm_s = sem(&e1).with_guest_memory(Some(MemorySize::mib(2048).unwrap()));
    let mm = jb(&sm(V2, Some(mm_s)));
    for (bind, rt_exec, snap_json, want) in [
        (&e1, &e0, None, FP),
        (&e1, &e1, Some(mm.as_slice()), FP),
        (&unknown, &e0, None, Code::DeadlineExceeded),
    ] {
        let (_t, svc, s) = mk_svc(SandboxState::Started, Some(bind), Some(node.connector()));
        let snap = svc.cache_root().join(&s).join("snapshots/f-snap");
        fs::create_dir_all(&snap).unwrap();
        let _ = ["rootfs.ext4", "vmstate", "memory"].map(|f| w(&snap, f, b"x"));
        wj(&snap, "runtime.json", &sem(rt_exec));
        if let Some(sj) = snap_json {
            w(&snap, "snapshot.json", sj);
        }
        let mut rid = SpaceApiRouteIdentity::default();
        (
            rid.sandbox_id,
            rid.route_generation,
            rid.execution_generation,
        ) = (Some(s.clone()), Some(1), Some(1));
        let req = internal_request(RollbackRequest {
            sandbox_id: s.clone(),
            snapshot_name: "f-snap".into(),
            auto_restart: true,
            route_identity: Some(rid),
            ..Default::default()
        });
        assert_eq!(svc.rollback(req).await.unwrap_err().code(), want);
        let st = svc.lookup_sandbox(&s).unwrap().state;
        assert_eq!(st, SandboxState::Started.into());
    }
}

#[tokio::test]
async fn already_on_target_restores_pinned_target_checkpoint_over_residual_binding() {
    let (e0, e1) = environments();
    let e1_ref = e1.environment().unwrap();
    let cat = CompiledEnvironment::cached_for_architecture(e1.guest().architecture).unwrap();
    let e1_d = CompiledEnvironment::of_execution(cat, &e1)
        .unwrap()
        .definition()
        .clone();
    let (e1_d2, e1_2) = (e1_d.clone(), e1.clone());
    let node = FakeNodeManager::default()
        .unary(
            "GetNetworkPoolStatus",
            |_: pplx_space_node_mgr_client::proto::NetworkPoolStatusRequest| {
                Ok(
                    pplx_space_node_mgr_client::proto::NetworkPoolStatusResponse {
                        sandbox_cgroup_memory_mib: 4096,
                        sandbox_memory_headroom_mib: 256,
                        sandbox_guest_memory_max_mib: 3840,
                        ..Default::default()
                    },
                )
            },
        )
        .unary(
            "ResolveExecutionEnvironment",
            move |_: ResolveExecutionEnvironmentRequest| {
                Ok(ResolveExecutionEnvironmentResponse {
                    definition: Some((&e1_d2).into()),
                    execution: Some((&e1_2).into()),
                    accepted_selection: ExecutionEnvironmentSelection::Restore as i32,
                })
            },
        )
        .serve();
    let (_t, svc, s) = mk_svc(SandboxState::Suspended, Some(&e0), Some(node.connector()));
    let pin = LocalArtifactId::new();
    let root = svc.cache_root().join(&s);
    let snap = root.join("snapshot");
    fs::create_dir_all(root.join("instance")).unwrap();
    w(&root.join("instance"), "rootfs.ext4", b"x");
    let mut row = svc.lookup_sandbox(&s).unwrap();
    row.template_hash = Some(format!("sha256:{}", "a".repeat(64)));
    row.pool_template = Some("seed".into());
    row.current_local_artifact_id = Some(pin);
    let md =
        crate::service::tail_support::sandbox_artifact_metadata_json(&row, e0.clone(), None, None)
            .unwrap();
    w(&root, "metadata.json", md.as_bytes());
    fs::create_dir_all(&snap).unwrap();
    w(&snap, "memory", &[0u8; 4096]);
    wj(&snap, "runtime.json", &sem(&e1));
    let mut meta = sm(V2, Some(sem(&e1)));
    meta.local_artifact_id = Some(pin);
    wj(&snap, "snapshot.json", &meta);
    async fn launch(
        svc: &SandboxManagerService,
        sbx: &SandboxRow,
        vtc: Option<(EnvironmentReference, LocalArtifactId)>,
    ) -> tonic::Status {
        svc.start_from_checkpoint(crate::service::create::StartFromCheckpointLaunch {
            vcpu: None,
            activation_auto_lifecycle: None,
            operation_activation_attempt_id: None,
            sandbox: sbx,
            blocking: false,
            netns_path: None,
            target_state: SandboxState::Started,
            execution_generation: None,
            space_api_route_identity: Default::default(),
            route_identity_provenance:
                crate::auto_lifecycle_delete_receipts::RouteIdentityProvenance::Unfenced,
            open_activation_claim_eligible: false,
            restored_snapshot: crate::service::create_support::RestoredSnapshotProvenance {
                verified_target_checkpoint: vtc,
                ..Default::default()
            },
            expected_node_execution: None,
        })
        .await
        .unwrap_err()
    }
    let err_plain = launch(&svc, &row, None).await;
    assert_eq!(err_plain.code(), FP, "{err_plain}");
    assert!(err_plain.message().contains("superseded"), "{err_plain}");
    let err_wrong_pin = launch(&svc, &row, Some((e1_ref, LocalArtifactId::new()))).await;
    assert_eq!(err_wrong_pin.code(), FP, "{err_wrong_pin}");
    assert!(
        err_wrong_pin.message().contains("superseded"),
        "{err_wrong_pin}"
    );
    let err_verified = launch(&svc, &row, Some((e1_ref, pin))).await;
    assert!(
        !err_verified.message().contains("superseded"),
        "verified AlreadyOnTarget checkpoint must pass supersession fence: {err_verified}"
    );
    let mut bad = row.clone();
    bad.execution_metadata_undecodable = true;
    let err_bad = launch(&svc, &bad, Some((e1_ref, pin))).await;
    assert_eq!(err_bad.code(), FP, "{err_bad}");
}
