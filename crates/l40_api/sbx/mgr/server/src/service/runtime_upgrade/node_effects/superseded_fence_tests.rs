//! Reader-only tests for superseded-checkpoint fencing and mixed-version Restore selection.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::{fs, num::NonZeroU32, path::Path, sync::Arc};

use pplx_space_byte_size::MemorySize;
use pplx_space_execution_common::environment::EnvironmentDefinition;
use pplx_space_execution_spec::*;
use pplx_space_node_mgr_client::environment_selection::SelectedEnvironment;
use pplx_space_node_mgr_client::proto::{resolve_execution_environment_request::Compatible, *};
use pplx_space_node_runtime_core::catalog::CompiledEnvironment;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::{ArtifactOrigin, LocalArtifactId};
use pplx_space_volmgr_client::*;
use tonic::Code;

use super::tests::environments;
use super::{
    CheckpointSidecarOptions as Opts, PriorRestoreSelection as Prior,
    checkpoint_producer_snapshot_execution_with_options as read_snap,
    refuse_superseded_checkpoint_with_node as dir_nd,
    refuse_superseded_execution_with_client as ex_cl,
    refuse_superseded_prospective_checkpoint_with_node as prosp_nd,
    refuse_superseded_snapshot_meta_with_node as meta_nd,
};
use crate::db::{self, SandboxRow};
use crate::node_manager_transport::{NodeManagerConnector, fake::FakeNodeManager};
use crate::proto::{RollbackRequest, SpaceApiRouteIdentity};
use crate::service::activation_support::internal_request;
use crate::service::create_support::effective_base_snapshot_runtime_metadata;
use crate::service::environment_selection::select_restore_with_client;
use crate::service::tail_support::connect_node;
use crate::service::{SandboxManagerService, SandboxManagerServiceOptions};
use crate::snapshot_upload::{SNAPSHOT_METADATA_VERSION as V2, SnapshotMeta};
use crate::state::{SandboxState, SandboxStatus};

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
    let conn = db::test_conn();
    let s = SandboxId::new().to_string();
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
    remote: bool,
    rt: &ExecutionMetadata,
    sn: &[u8],
) -> Result<Option<EnvironmentReference>, String> {
    let d = tempfile::tempdir().map_err(|e| e.to_string())?;
    w(d.path(), "runtime.json", &jb(&sem(rt)));
    w(d.path(), "snapshot.json", sn);
    let mut o = Opts::local_only();
    o.remote_staged = remote;
    read_snap(d.path(), &[], o).map(|m| m.into_execution().environment())
}

#[tokio::test]
async fn sidecar_decoding_symlink_encrypted_and_retry_provenance() {
    let (e0, e1) = environments();
    let v2_1 = jb(&sm(V2, Some(sem(&e1))));
    let v2_0 = jb(&sm(V2, Some(sem(&e0))));
    let sched = br#"{"name":"f","type":"full","timestamp":"2026-01-01T00:00:00Z","label":"pre"}"#;
    assert_eq!(sc(false, &e1, &v2_1).unwrap(), e1.environment());
    sc(false, &e1, &v2_0).unwrap_err();
    assert_eq!(sc(false, &e1, sched).unwrap(), e1.environment());
    assert_eq!(sc(true, &e0, &v2_1).unwrap(), e1.environment());
    assert_eq!(sc(true, &e1, &jb(&sm(1, None))).unwrap(), None);

    let root = tempfile::tempdir().unwrap();
    let real = root.path().join("real");
    fs::create_dir_all(&real).unwrap();
    w(&real, "runtime.json", &jb(&sem(&e1)));
    std::os::unix::fs::symlink(&real, root.path().join("link")).unwrap();
    read_snap(root.path(), &["link"], Opts::local_only()).unwrap_err();

    let sid = SandboxId::new().to_string();
    let inst = root.path().join(&sid).join("instance");
    fs::create_dir_all(&inst).unwrap();
    let mut enc = row_of(Some(&e0));
    (enc.id, enc.volume_encryption) = (sid.clone(), true);
    let eo = Opts::for_suspend_sandbox(&enc, false);
    read_snap(root.path(), &[&sid, "snapshot"], eo.clone()).unwrap_err();
    w(&inst, "cow.luks", b"c");
    w(&inst, "snapshot.luks", b"s");
    let got = read_snap(root.path(), &[&sid, "snapshot"], eo.clone()).unwrap();
    assert_eq!(got.into_execution().environment(), None);
    let ro = Opts::for_suspend_sandbox(&enc, true);
    read_snap(root.path(), &[&sid, "snapshot"], ro).unwrap_err();

    let (rsid, aid) = (SandboxId::new(), LocalArtifactId::new());
    let rdir = root.path().join(rsid.to_string()).join("snapshot");
    fs::create_dir_all(&rdir).unwrap();
    let mut rm = sm(V2, Some(sem(&e1)));
    (rm.sandbox_id, rm.local_artifact_id) = (rsid.to_string(), Some(aid));
    w(&rdir, "runtime.json", &jb(&sem(&e0)));
    w(&rdir, "snapshot.json", &jb(&rm));
    let prov = serde_json::json!({
        "version": VERIFIED_REPLICA_PROVENANCE_VERSION, "raw": true, "object_size": 16, "local_size": 16,
        "subject_id": pplx_space_subject_model::SubjectId::Sandbox(rsid).to_string(),
        "s3_uri": format!("s3://b/suspend_snapshots/{rsid}/metadata.json?region=us-east-1"),
    });
    let pn = verified_replica_provenance_path("snapshot.json");
    w(&rdir, pn.file_name().unwrap().to_str().unwrap(), &jb(&prov));
    let mut rr = row_of(Some(&e1));
    rr.id = rsid.to_string();
    rr.current_local_artifact_id = Some(aid);
    rr.current_local_artifact_origin = Some(ArtifactOrigin::Suspend);
    let opts = Opts::for_suspend_sandbox(&rr, false);
    let got = read_snap(root.path(), &[&rr.id, "snapshot"], opts).unwrap();
    assert_eq!(got.into_execution().environment(), e1.environment());
}

#[tokio::test]
async fn supersession_node_selection_and_warm_base_preflight() {
    let (e0, e1) = environments();
    let comp = CompiledEnvironment::for_architecture(e0.guest().architecture).unwrap();
    let e0_d = CompiledEnvironment::of_execution(&comp, &e0)
        .unwrap()
        .definition()
        .clone();
    let [(p_d, p), (x_d, x), (cb_d, cb)] = ["a", "9", "1"].map(|rc| clone_def(&e0_d, rc));
    let resolves = Arc::new(AtomicUsize::new(0));
    let rc = resolves.clone();
    let table = [
        (
            p_d.reference().to_string(),
            Ok((
                p_d.clone(),
                p.clone(),
                ExecutionEnvironmentSelection::Restore as i32,
            )),
        ),
        (
            cb_d.reference().to_string(),
            Ok((
                cb_d.clone(),
                cb.clone(),
                ExecutionEnvironmentSelection::ColdBoot as i32,
            )),
        ),
        (
            x_d.reference().to_string(),
            Err(tonic::Status::failed_precondition("revoked")),
        ),
    ];
    let node = FakeNodeManager::default()
        .unary(
            "ResolveExecutionEnvironment",
            move |req: ResolveExecutionEnvironmentRequest| {
                rc.fetch_add(1, Ordering::SeqCst);
                let env = match &req.compatible {
                    Some(Compatible::RestoreSource(s)) => s.environment.as_deref(),
                    _ => req.reference.as_deref(),
                };
                match env.and_then(|e| table.iter().find(|(k, _)| k == e)) {
                    Some((_, Ok((d, e, s)))) => Ok(ResolveExecutionEnvironmentResponse {
                        definition: Some(d.into()),
                        execution: Some(e.into()),
                        accepted_selection: *s,
                    }),
                    Some((_, Err(s))) => Err(s.clone()),
                    None => Err(tonic::Status::not_found("unknown")),
                }
            },
        )
        .serve();
    let conn = node.connector();
    let (r0, r1, rp, ru) = (
        row_of(Some(&e0)),
        row_of(Some(&e1)),
        row_of(Some(&p)),
        row_of(None),
    );
    let d = tempfile::tempdir().unwrap();
    w(d.path(), "runtime.json", &jb(&sem(&e0)));
    dir_nd(&conn, &r0, d.path(), &[], Opts::local_only(), true)
        .await
        .unwrap();
    let err = dir_nd(&conn, &r1, d.path(), &[], Opts::local_only(), true)
        .await
        .unwrap_err();
    assert_eq!(err.code(), FP);
    meta_nd(&conn, &r1, &sm(V2, Some(sem(&e1))), true)
        .await
        .unwrap();
    assert_eq!(
        meta_nd(&conn, &r1, &sm(V2, Some(sem(&e0))), true)
            .await
            .unwrap_err()
            .code(),
        FP
    );
    assert_eq!(
        meta_nd(&conn, &ru, &sm(V2, None), false)
            .await
            .unwrap_err()
            .code(),
        FP
    );
    meta_nd(&conn, &r1, &sm(V2, Some(sem(&e0))), false)
        .await
        .unwrap();

    let mut cl = connect_node(&conn).await.unwrap();
    let sel_p = SelectedEnvironment {
        definition: p_d.clone(),
        execution: p.clone(),
    };
    let before = resolves.load(Ordering::SeqCst);
    ex_cl(&mut cl, &rp, &e0, Prior::Selected(&sel_p))
        .await
        .unwrap();
    assert_eq!(resolves.load(Ordering::SeqCst), before);
    assert_eq!(
        ex_cl(&mut cl, &rp, &x, Prior::Unchecked)
            .await
            .unwrap_err()
            .code(),
        FP
    );
    assert_eq!(
        select_restore_with_client(&mut cl, &cb)
            .await
            .unwrap_err()
            .code(),
        FP
    );

    let (base, dst) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    w(base.path(), "metadata.json", &jb(&sem(&e1)));
    let bmem = base.path().join("snapshot.base");
    w(base.path(), "snapshot.base", &[0u8; 64]);
    let v2 = VcpuCount::new(NonZeroU32::new(2).unwrap());
    let eff = effective_base_snapshot_runtime_metadata(base.path(), Some(v2)).unwrap();
    prosp_nd(&conn, &r1, eff.clone(), dst.path(), &["snapshot"], &bmem)
        .await
        .unwrap();
    let snap = dst.path().join("snapshot");
    fs::create_dir_all(&snap).unwrap();
    let mm = sm(
        V2,
        Some(sem(&e1).with_guest_memory(Some(MemorySize::mib(2048).unwrap()))),
    );
    w(&snap, "snapshot.json", &jb(&mm));
    let err = prosp_nd(&conn, &r1, eff, dst.path(), &["snapshot"], &bmem)
        .await
        .unwrap_err();
    assert_eq!(err.code(), FP);
}

#[tokio::test(start_paused = true)]
async fn rollback_rpc_refuses_superseded_memory_mismatch_and_stalled_node_before_mutation() {
    let (e0, e1) = environments();
    let d0 = CompiledEnvironment::cached_for_architecture(e0.guest().architecture).unwrap()[0]
        .definition();
    let (_, unknown) = clone_def(d0, "7");
    let node = FakeNodeManager::default()
        .unary_async(
            "ResolveExecutionEnvironment",
            |_: ResolveExecutionEnvironmentRequest| {
                std::future::pending::<Result<ResolveExecutionEnvironmentResponse, tonic::Status>>()
            },
        )
        .serve();
    let mm = jb(&sm(
        V2,
        Some(sem(&e1).with_guest_memory(Some(MemorySize::mib(2048).unwrap()))),
    ));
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
        let req = internal_request(RollbackRequest {
            sandbox_id: s.clone(),
            snapshot_name: "f-snap".into(),
            auto_restart: true,
            route_identity: Some(SpaceApiRouteIdentity {
                sandbox_id: Some(s.clone()),
                route_generation: Some(1),
                execution_generation: Some(1),
                ..Default::default()
            }),
            ..Default::default()
        });
        assert_eq!(svc.rollback(req).await.unwrap_err().code(), want);
        let st = svc.lookup_sandbox(&s).unwrap().state;
        assert_eq!(st, SandboxStatus::from(SandboxState::Started));
    }
}
