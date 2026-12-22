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
use pplx_space_snapshot_model::{ArtifactOrigin, LocalArtifactId};
use pplx_space_subject_model::SubjectId;
use pplx_space_volmgr_client::*;
use tonic::Code;

use super::{
    CheckpointSidecarOptions as Opts, PriorRestoreSelection as Prior,
    read_checkpoint_execution_and_memory_with_options as read_raw,
    refuse_superseded_checkpoint_with_node as dir_nd,
    refuse_superseded_execution_with_client as ex_cl,
    refuse_superseded_prospective_checkpoint_with_node as prosp_nd, tests::environments,
};
use crate::db::{self, SandboxRow};
use crate::node_manager_transport::{NodeManagerConnector, fake::FakeNodeManager};
use crate::proto::{RollbackRequest, SpaceApiRouteIdentity};
use crate::service::{
    SandboxManagerService, SandboxManagerServiceOptions, activation_support::internal_request,
    create_support::effective_base_snapshot_runtime_metadata,
    environment_selection::select_restore_with_client, tail_support::connect_node,
};
use crate::snapshot_upload::{SNAPSHOT_METADATA_VERSION as V2, SnapshotMeta};
use crate::state::SandboxState;

const FP: Code = Code::FailedPrecondition;
fn w(d: &Path, n: &str, b: &[u8]) {
    fs::write(d.join(n), b).unwrap();
}
fn jb<T: serde::Serialize>(v: &T) -> Vec<u8> {
    serde_json::to_vec(v).unwrap()
}
fn sem(e: &ExecutionMetadata) -> SnapshotExecutionMetadata {
    SnapshotExecutionMetadata::new(e.clone()).unwrap()
}
fn rs(r: &Path, s: &[&str], o: Opts) -> Result<SnapshotExecutionMetadata, String> {
    read_raw(r, s, &o, false)
}
fn r_env(r: &Path, s: &[&str], o: Opts) -> Option<EnvironmentReference> {
    rs(r, s, o).unwrap().into_execution().environment()
}
fn fp<T>(r: Result<T, tonic::Status>) {
    assert_eq!(r.err().unwrap().code(), FP);
}
fn sm_mib(e: &ExecutionMetadata, mib: u64) -> SnapshotMeta {
    sm(
        V2,
        Some(sem(e).with_guest_memory(Some(MemorySize::mib(mib).unwrap()))),
    )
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
    let tmp = tempfile::tempdir().unwrap();
    let (conn, s) = (db::test_conn(), SandboxId::new().to_string());
    db::fixture::insert_test_sandbox(&conn, &s, st);
    if let Some(e) = bind {
        db::upsert_sandbox_execution_metadata(&conn, &s, e).unwrap();
    }
    let cache = tmp.path().join("cache");
    fs::create_dir_all(cache.join(&s)).unwrap();
    let mut o = SandboxManagerServiceOptions::for_test_in(tmp.path());
    o.create_cache_dir = Some(cache);
    o.sandbox_runtime_live = Arc::new(|_| false);
    if let Some(n) = nm {
        o.node_manager = n;
    }
    (tmp, SandboxManagerService::new_with_options(conn, o), s)
}
fn row_of(b: Option<&ExecutionMetadata>) -> SandboxRow {
    let (_t, svc, s) = mk_svc(SandboxState::Suspended, b, None);
    svc.lookup_sandbox(&s).unwrap()
}
fn sc(
    rem: bool,
    rt: &ExecutionMetadata,
    sn: &[u8],
) -> Result<Option<EnvironmentReference>, String> {
    let d = tempfile::tempdir().map_err(|e| e.to_string())?;
    w(d.path(), "runtime.json", &jb(&sem(rt)));
    w(d.path(), "snapshot.json", sn);
    let o = Opts {
        remote_staged: rem,
        ..Default::default()
    };
    rs(d.path(), &[], o).map(|m| m.into_execution().environment())
}
fn pv(id: SandboxId, raw: bool, art: Art, uri: &str, sz: u64) -> Vec<u8> {
    jb(&serde_json::json!({
        "version": VERIFIED_REPLICA_PROVENANCE_VERSION,
        "subject_id": SubjectId::Sandbox(id).to_string(),
        "s3_uri": uri, "raw": raw, "snapshot_artifact": art,
        "object_size": sz, "local_size": sz
    }))
}

#[tokio::test]
async fn sidecar_decoding_symlink_encrypted_and_retry_provenance() {
    let (e0, e1) = environments();
    let (v2_1, v2_0) = (jb(&sm(V2, Some(sem(&e1)))), jb(&sm(V2, Some(sem(&e0)))));
    let sched = jb(&serde_json::json!({
        "name": "f", "type": "full", "timestamp": "2026-01-01T00:00:00Z", "label": "x".repeat(2 << 20)
    }));
    assert_eq!(sc(false, &e1, &v2_1).unwrap(), e1.environment());
    sc(false, &e1, &v2_0).unwrap_err();
    assert_eq!(sc(false, &e1, &sched).unwrap(), e1.environment());
    assert_eq!(sc(true, &e0, &v2_1).unwrap(), e1.environment());
    assert_eq!(sc(true, &e1, &jb(&sm(1, None))).unwrap(), None);

    let root = tempfile::tempdir().unwrap();
    let real = root.path().join("real");
    fs::create_dir_all(&real).unwrap();
    w(&real, "runtime.json", &jb(&sem(&e1)));
    std::os::unix::fs::symlink(&real, root.path().join("link")).unwrap();
    rs(root.path(), &["link"], Opts::default()).unwrap_err();

    let sid = SandboxId::new().to_string();
    let inst = root.path().join(&sid).join("instance");
    fs::create_dir_all(&inst).unwrap();
    let mut enc = row_of(Some(&e0));
    enc.id = sid.clone();
    enc.volume_encryption = true;
    let eo = Opts::for_suspend_sandbox(&enc, false);
    let sp = [sid.as_str(), "snapshot"];
    rs(root.path(), &sp, eo.clone()).unwrap_err();
    for f in ["cow.luks", "snapshot.luks"] {
        w(&inst, f, b"k");
        fs::set_permissions(inst.join(f), fs::Permissions::from_mode(0o000)).unwrap();
    }
    assert_eq!(r_env(root.path(), &sp, eo.clone()), None);
    rs(root.path(), &sp, Opts::for_suspend_sandbox(&enc, true)).unwrap_err();
    fs::remove_file(inst.join("cow.luks")).unwrap();
    std::os::unix::fs::symlink(inst.join("snapshot.luks"), inst.join("cow.luks")).unwrap();
    rs(root.path(), &sp, eo).unwrap_err();

    let (rsid, aid) = (SandboxId::new(), LocalArtifactId::new());
    let rdir = root.path().join(rsid.to_string()).join("snapshot");
    fs::create_dir_all(&rdir).unwrap();
    let mut rm = sm(V2, Some(sem(&e1)));
    rm.sandbox_id = rsid.to_string();
    rm.local_artifact_id = Some(aid);
    let sbytes = jb(&rm);
    let len = sbytes.len() as u64;
    w(&rdir, "runtime.json", &jb(&sem(&e0)));
    w(&rdir, "snapshot.json", &sbytes);
    let pn = verified_replica_provenance_path("snapshot.json");
    let pname = pn.file_name().unwrap().to_str().unwrap();
    let ok_u = format!("s3://b/suspend_snapshots/{rsid}/metadata.json?region=us-east-1");
    let bad_u = format!("s3://b/suspend_snapshots/{rsid}/vmstate?region=us-east-1");
    let mut rr = row_of(Some(&e1));
    rr.id = rsid.to_string();
    rr.current_local_artifact_id = Some(aid);
    rr.current_local_artifact_origin = Some(ArtifactOrigin::Suspend);
    let opts = Opts::for_suspend_sandbox(&rr, false);
    let rp = [rr.id.as_str(), "snapshot"];
    for bad in [
        pv(rsid, true, Art::Metadata, &ok_u, len),
        pv(rsid, false, Art::Memory, &ok_u, len),
        pv(rsid, false, Art::Metadata, &bad_u, len),
        pv(rsid, false, Art::Metadata, &ok_u, len + 1),
    ] {
        w(&rdir, pname, &bad);
        rs(root.path(), &rp, opts.clone()).unwrap_err();
    }
    w(&rdir, pname, &pv(rsid, false, Art::Metadata, &ok_u, len));
    let mut unpin = rr.clone();
    unpin.current_local_artifact_id = None;
    rs(root.path(), &rp, Opts::for_suspend_sandbox(&unpin, false)).unwrap_err();
    assert_eq!(r_env(root.path(), &rp, opts.clone()), e1.environment());
    // Legacy remote manifest rewritten by replace_restored_sidecar to strip rootfs_send_source_id.
    let mut leg = rm.clone();
    leg.rootfs_send_source_id = Some(uuid::Uuid::now_v7());
    let orig_len = serde_json::to_vec_pretty(&leg).unwrap().len() as u64;
    crate::snapshot_restore::replace_restored_sidecar(&rdir, &rm).unwrap();
    w(
        &rdir,
        pname,
        &pv(rsid, false, Art::Metadata, &ok_u, orig_len),
    );
    assert_eq!(r_env(root.path(), &rp, opts.clone()), e1.environment());
    // Plaintext warm preflight requires `memory`; encrypted warm stays exempt.
    read_raw(root.path(), &["real"], &Opts::for_warm_existing(&rr), true).unwrap_err();
    read_raw(root.path(), &["real"], &Opts::for_warm_existing(&enc), true).unwrap();
}

#[tokio::test]
async fn supersession_node_selection_and_warm_base_preflight() {
    let (e0, e1) = environments();
    let cat = CompiledEnvironment::for_architecture(e0.guest().architecture).unwrap();
    let e0_d = CompiledEnvironment::of_execution(&cat, &e0)
        .unwrap()
        .definition()
        .clone();
    let [(p_d, p), (x_d, x), (cb_d, cb)] = ["a", "9", "1"].map(|rc| clone_def(&e0_d, rc));
    let resolves = Arc::new(AtomicUsize::new(0));
    let rc = resolves.clone();
    let (sr, scb) = (
        ExecutionEnvironmentSelection::Restore as i32,
        ExecutionEnvironmentSelection::ColdBoot as i32,
    );
    let tbl = [
        (
            p_d.reference().to_string(),
            Some((p_d.clone(), p.clone(), sr)),
        ),
        (
            cb_d.reference().to_string(),
            Some((cb_d.clone(), cb.clone(), scb)),
        ),
        (x_d.reference().to_string(), None),
    ];
    let h = move |req: ResolveExecutionEnvironmentRequest| {
        rc.fetch_add(1, Ordering::SeqCst);
        let env = match &req.compatible {
            Some(Compatible::RestoreSource(s)) => s.environment.as_deref(),
            _ => req.reference.as_deref(),
        };
        match env.and_then(|e| tbl.iter().find(|(k, _)| k == e)) {
            Some((_, Some((d, e, s)))) => Ok(ResolveExecutionEnvironmentResponse {
                definition: Some(d.into()),
                execution: Some(e.into()),
                accepted_selection: *s,
            }),
            Some((_, None)) => Err(tonic::Status::failed_precondition("revoked")),
            None => Err(tonic::Status::not_found("unknown")),
        }
    };
    let node = FakeNodeManager::default()
        .unary("ResolveExecutionEnvironment", h)
        .serve();
    let conn = node.connector();
    let (r0, r1, rp) = (row_of(Some(&e0)), row_of(Some(&e1)), row_of(Some(&p)));
    let mut ru = row_of(None);
    let d = tempfile::tempdir().unwrap();
    w(d.path(), "runtime.json", &jb(&sem(&e0)));
    let chk = |r, b| dir_nd(&conn, r, d.path(), &[], Opts::default(), b);
    chk(&r0, true).await.unwrap();
    fp(chk(&r1, true).await);
    chk(&r1, false).await.unwrap();
    ru.runtime = "ch".into();
    fp(chk(&ru, false).await);

    let mut cl = connect_node(&conn).await.unwrap();
    let sel_p = SelectedEnvironment {
        definition: p_d,
        execution: p,
    };
    let before = resolves.load(Ordering::SeqCst);
    ex_cl(&mut cl, &rp, &e0, Prior::Selected(&sel_p))
        .await
        .unwrap();
    assert_eq!(resolves.load(Ordering::SeqCst), before);
    fp(ex_cl(&mut cl, &rp, &x, Prior::Unchecked).await);
    fp(select_restore_with_client(&mut cl, &cb).await);

    let (base, dst) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    w(base.path(), "metadata.json", &jb(&sem(&e1)));
    let bmem = base.path().join("snapshot.base");
    w(base.path(), "snapshot.base", &[0u8; 64]);
    let v2 = VcpuCount::new(NonZeroU32::new(2).unwrap());
    let eff = effective_base_snapshot_runtime_metadata(base.path(), Some(v2)).unwrap();
    let (ps, ss) = ([r1.id.as_str(), "snapshot"], ["sym", "snapshot"]);
    prosp_nd(&conn, &r1, eff.clone(), dst.path(), &ps, &bmem)
        .await
        .unwrap();
    std::os::unix::fs::symlink(base.path(), dst.path().join("sym")).unwrap();
    fp(prosp_nd(&conn, &r1, eff.clone(), dst.path(), &ss, &bmem).await);
    let snap = dst.path().join(&r1.id).join("snapshot");
    fs::create_dir_all(&snap).unwrap();
    w(&snap, "snapshot.json", &jb(&sm_mib(&e1, 2048)));
    fp(prosp_nd(&conn, &r1, eff, dst.path(), &ps, &bmem).await);
}

#[tokio::test(start_paused = true)]
async fn rollback_rpc_refuses_superseded_memory_mismatch_and_stalled_node_before_mutation() {
    let (e0, e1) = environments();
    let cat = CompiledEnvironment::cached_for_architecture(e0.guest().architecture).unwrap();
    let (_, unknown) = clone_def(cat[0].definition(), "7");
    let node = FakeNodeManager::default()
        .unary_async(
            "ResolveExecutionEnvironment",
            |_: ResolveExecutionEnvironmentRequest| {
                std::future::pending::<Result<ResolveExecutionEnvironmentResponse, tonic::Status>>()
            },
        )
        .serve();
    let mm = jb(&sm_mib(&e1, 2048));
    for (bind, rt_exec, snap_json, want) in [
        (&e1, &e0, None, FP),
        (&e1, &e1, Some(mm.as_slice()), FP),
        (&unknown, &e0, None, Code::DeadlineExceeded),
    ] {
        let (_t, svc, s) = mk_svc(SandboxState::Started, Some(bind), Some(node.connector()));
        let snap = svc.cache_root().join(&s).join("snapshots/f-snap");
        fs::create_dir_all(&snap).unwrap();
        for f in ["rootfs.ext4", "vmstate", "memory"] {
            w(&snap, f, b"x");
        }
        w(&snap, "runtime.json", &jb(&sem(rt_exec)));
        if let Some(sj) = snap_json {
            w(&snap, "snapshot.json", sj);
        }
        let rid = SpaceApiRouteIdentity {
            sandbox_id: Some(s.clone()),
            route_generation: Some(1),
            execution_generation: Some(1),
            ..Default::default()
        };
        let req = internal_request(RollbackRequest {
            sandbox_id: s.clone(),
            snapshot_name: "f-snap".into(),
            auto_restart: true,
            route_identity: Some(rid),
            ..Default::default()
        });
        assert_eq!(svc.rollback(req).await.unwrap_err().code(), want);
        assert_eq!(
            svc.lookup_sandbox(&s).unwrap().state,
            SandboxState::Started.into()
        );
    }
}
