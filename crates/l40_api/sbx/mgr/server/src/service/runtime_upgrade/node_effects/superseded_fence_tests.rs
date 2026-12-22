//! Reader-only tests for superseded-checkpoint fencing and mixed-version Restore selection.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::{fs, num::NonZeroU32, path::Path, sync::Arc};

use pplx_space_execution_common::environment::EnvironmentDefinition;
use pplx_space_execution_spec::*;
use pplx_space_node_mgr_client::environment_selection::SelectedEnvironment;
use pplx_space_node_mgr_client::proto::resolve_execution_environment_request::Compatible;
use pplx_space_node_mgr_client::proto::*;
use pplx_space_node_runtime_core::catalog::CompiledEnvironment;
use pplx_space_sandbox_model::SandboxId;
use tonic::Code;

use super::tests::environments;
use super::{
    CheckpointSidecarSource::{Local as L, RemoteStaged as R},
    PriorRestoreSelection as Prior, checkpoint_producer_snapshot_execution_under as read_snap,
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
fn err_is<T: std::fmt::Debug>(r: Result<T, tonic::Status>, c: Code) -> tonic::Status {
    let e = r.unwrap_err();
    assert_eq!(e.code(), c, "{e}");
    e
}
fn sm(v: u32, rt: &str, e: Option<&ExecutionMetadata>) -> SnapshotMeta {
    let mut m: SnapshotMeta = serde_json::from_value(serde_json::json!({
        "version": v, "sandbox_id": SandboxId::new().to_string(), "size_bytes": 16,
        "created_at": "2026-01-01T00:00:00Z", "source": {"runtime": rt, "template_id": "default"}
    }))
    .unwrap();
    m.execution = e.map(sem);
    m
}
fn clone_def(base: &EnvironmentDefinition, rc: &str) -> (EnvironmentDefinition, ExecutionMetadata) {
    let mut spec = base.descriptor().spec().clone();
    let RuntimeBinding::ManagedRelease(rel) = &mut spec.runtime;
    rel.digest = format!("sha256:{}", rc.repeat(64)).parse().unwrap();
    let def = EnvironmentDefinition::new(EnvironmentDescriptor::try_from(spec).unwrap());
    let exec = def.execution_requirements().unwrap();
    (def, exec)
}
fn svc_with(
    st: SandboxState,
    bind: Option<&ExecutionMetadata>,
    nm: Option<NodeManagerConnector>,
) -> (
    tempfile::TempDir,
    SandboxManagerService,
    String,
    std::path::PathBuf,
) {
    let tmp = tempfile::tempdir().unwrap();
    let conn = db::test_conn();
    let s = SandboxId::new().to_string();
    db::fixture::insert_test_sandbox(&conn, &s, st);
    if let Some(e) = bind {
        db::upsert_sandbox_execution_metadata(&conn, &s, e).unwrap();
    }
    let cache = tmp.path().join("cache");
    let sdir = cache.join(&s);
    fs::create_dir_all(&sdir).unwrap();
    let mut o = SandboxManagerServiceOptions::for_test_in(tmp.path());
    o.create_cache_dir = Some(cache);
    o.sandbox_runtime_live = Arc::new(|_| false);
    if let Some(n) = nm {
        o.node_manager = n;
    }
    (
        tmp,
        SandboxManagerService::new_with_options(conn, o),
        s,
        sdir,
    )
}
fn row_of(b: Option<&ExecutionMetadata>) -> SandboxRow {
    let (_t, svc, s, _) = svc_with(SandboxState::Suspended, b, None);
    svc.lookup_sandbox(&s).unwrap()
}

#[tokio::test]
async fn sidecar_decoding_and_symlink_fence() {
    let (e0, e1) = environments();
    let (v2_1, v2_0, v1) = (
        jb(&sm(V2, "fc", Some(&e1))),
        jb(&sm(V2, "fc", Some(&e0))),
        jb(&sm(1, "fc", None)),
    );
    let s_ok: &[u8] = br#"{"name":"f-1","type":"full","timestamp":"2026-01-01T00:00:00Z"}"#;
    let s_bad: &[u8] = br#"{"name":"s","type":"full","timestamp":"2026-01-01T00:00:00Z","x":"1"}"#;
    for (src, rt, sn, exp) in [
        (L, Some(&e1), Some(&v2_1[..]), Some(e1.environment())),
        (L, Some(&e1), Some(&v2_0), None),
        (L, Some(&e1), Some(s_ok), Some(e1.environment())),
        (L, Some(&e1), Some(s_bad), None),
        (L, Some(&e1), Some(b"{bad"), None),
        (R, Some(&e1), Some(&v1), Some(None)),
        (R, Some(&e0), Some(&v2_1), Some(e1.environment())),
        (R, Some(&e0), None, None),
    ] {
        let d = tempfile::tempdir().unwrap();
        if let Some(e) = rt {
            w(d.path(), "runtime.json", &jb(&sem(e)));
        }
        if let Some(b) = sn {
            w(d.path(), "snapshot.json", b);
        }
        let res = read_snap(d.path(), &[], src).map(|m| m.into_execution().environment());
        assert_eq!(res.ok(), exp);
    }
    let root = tempfile::tempdir().unwrap();
    let real = root.path().join("real");
    fs::create_dir_all(&real).unwrap();
    w(&real, "runtime.json", &jb(&sem(&e1)));
    std::os::unix::fs::symlink(&real, root.path().join("link")).unwrap();
    read_snap(root.path(), &["link"], L).unwrap_err();
}

#[tokio::test]
async fn supersession_node_selection_and_warm_base_preflight() {
    let (e0, e1) = environments();
    let comp = CompiledEnvironment::for_architecture(e0.guest().architecture).unwrap();
    let def = |e| {
        CompiledEnvironment::of_execution(&comp, e)
            .unwrap()
            .definition()
            .clone()
    };
    let (e0_d, e1_d) = (def(&e0), def(&e1));
    let [(p_d, p), (x_d, x), (u_d, u), (cb_d, cb), (un_d, un)] =
        ["a", "9", "c", "1", "2"].map(|rc| clone_def(&e0_d, rc));
    let resolves = Arc::new(AtomicUsize::new(0));
    let rc = resolves.clone();
    let (rs, cs, us) = (
        ExecutionEnvironmentSelection::Restore as i32,
        ExecutionEnvironmentSelection::ColdBoot as i32,
        ExecutionEnvironmentSelection::Unspecified as i32,
    );
    let table = [
        (
            e0_d.reference().to_string(),
            Ok((e0_d.clone(), e0.clone(), rs)),
        ),
        (
            e1_d.reference().to_string(),
            Ok((e1_d.clone(), e1.clone(), rs)),
        ),
        (
            p_d.reference().to_string(),
            Ok((p_d.clone(), p.clone(), rs)),
        ),
        (
            cb_d.reference().to_string(),
            Ok((cb_d.clone(), cb.clone(), cs)),
        ),
        (
            un_d.reference().to_string(),
            Ok((un_d.clone(), un.clone(), us)),
        ),
        (
            x_d.reference().to_string(),
            Err(tonic::Status::failed_precondition("revoked")),
        ),
        (
            u_d.reference().to_string(),
            Err(tonic::Status::unavailable("restarting")),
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

    // Local catalog, remote meta pre-download, same-ref mismatch, Prior reuse, ColdBoot/Unspecified.
    let (r0, r1, rp) = (row_of(Some(&e0)), row_of(Some(&e1)), row_of(Some(&p)));
    let d = tempfile::tempdir().unwrap();
    w(d.path(), "runtime.json", &jb(&sem(&e0)));
    dir_nd(&conn, &r0, d.path(), &[], L, true).await.unwrap();
    err_is(dir_nd(&conn, &r1, d.path(), &[], L, true).await, FP);
    meta_nd(&conn, &r1, &sm(V2, "fc", Some(&e1))).await.unwrap();
    err_is(meta_nd(&conn, &r1, &sm(V2, "fc", Some(&e0))).await, FP);
    let mut cl = connect_node(&conn).await.unwrap();
    let mut j = serde_json::to_value(&p).unwrap();
    j["runtime"]["version"] = serde_json::json!("99.99.99");
    let r_bad = row_of(Some(&serde_json::from_value(j).unwrap()));
    let sel_p = SelectedEnvironment {
        definition: p_d.clone(),
        execution: p.clone(),
    };
    err_is(
        ex_cl(&mut cl, &r_bad, &p, Prior::Selected(&sel_p)).await,
        FP,
    );
    let before = resolves.load(Ordering::SeqCst);
    ex_cl(&mut cl, &rp, &e0, Prior::Selected(&sel_p))
        .await
        .unwrap();
    assert_eq!(resolves.load(Ordering::SeqCst), before);
    err_is(ex_cl(&mut cl, &rp, &x, Prior::Unchecked).await, FP);
    err_is(
        ex_cl(&mut cl, &row_of(Some(&u)), &e0, Prior::Unchecked).await,
        Code::Unavailable,
    );
    err_is(select_restore_with_client(&mut cl, &cb).await, FP);
    assert!(
        select_restore_with_client(&mut cl, &un)
            .await
            .unwrap()
            .is_none()
    );

    // Warm-start prospective base_copy preflight: effective cpu_budget=2 conflicts with residual c4/E0.
    let base = tempfile::tempdir().unwrap();
    w(base.path(), "metadata.json", &jb(&sem(&e1)));
    let v2 = VcpuCount::new(NonZeroU32::new(2).unwrap());
    let eff = effective_base_snapshot_runtime_metadata(base.path(), Some(v2)).unwrap();
    assert_eq!(eff.cpu_budget(), Some(v2));
    let mut e1_c4 = sm(V2, "fc", None);
    e1_c4.execution =
        Some(sem(&e1).with_cpu_budget(Some(VcpuCount::new(NonZeroU32::new(4).unwrap()))));
    let dst = tempfile::tempdir().unwrap();
    let snap = dst.path().join("snapshot");
    prosp_nd(&conn, &r1, eff.clone(), dst.path(), &["snapshot"])
        .await
        .unwrap();
    fs::create_dir_all(&snap).unwrap();
    w(&snap, "snapshot.json", &jb(&sm(V2, "fc", Some(&e0))));
    let e = err_is(
        prosp_nd(&conn, &r1, eff.clone(), dst.path(), &["snapshot"]).await,
        FP,
    );
    assert!(e.message().contains("sidecars disagree"));
    w(&snap, "snapshot.json", &jb(&e1_c4));
    let e = err_is(
        prosp_nd(&conn, &r1, eff, dst.path(), &["snapshot"]).await,
        FP,
    );
    assert!(e.message().contains("cpu_budget"));
}

#[tokio::test(start_paused = true)]
async fn rollback_rpc_refuses_superseded_and_stalled_node_before_mutation() {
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
    for (bind, want) in [(&e1, FP), (&unknown, Code::DeadlineExceeded)] {
        let (_t, svc, s, root) =
            svc_with(SandboxState::Started, Some(bind), Some(node.connector()));
        let snap = root.join("snapshots/f-snap");
        fs::create_dir_all(&snap).unwrap();
        for f in ["rootfs.ext4", "vmstate", "memory"] {
            w(&snap, f, b"x");
        }
        w(&snap, "runtime.json", &jb(&sem(&e0)));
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
        err_is(svc.rollback(req).await, want);
        assert_eq!(
            svc.lookup_sandbox(&s).unwrap().state,
            SandboxStatus::from(SandboxState::Started)
        );
    }
}
