//! Reader-only tests for superseded-checkpoint fencing and mixed-version Restore selection.

use std::os::unix::{fs::symlink, net::UnixListener};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst as SEQ};
use std::{fs, sync::Arc};
use tempfile::TempDir;

use pplx_space_cpu_arch::Arch;
use pplx_space_execution_common::environment::EnvironmentDefinition as Def;
use pplx_space_execution_spec::{ExecutionMetadata as Ex, *};
use pplx_space_node_mgr_client::environment_selection::SelectedEnvironment;
use pplx_space_node_mgr_client::proto::{
    ExecutionEnvironmentSelection as Sel, ResolveExecutionEnvironmentRequest as ResolveReq,
    ResolveExecutionEnvironmentResponse as ResolveResp,
    resolve_execution_environment_request::Compatible, *,
};
use pplx_space_node_runtime_core::catalog::CompiledEnvironment;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::{ArtifactKind, ArtifactOrigin, LocalArtifactId as Pin};
use tonic::Code::{Aborted as AB, FailedPrecondition as FP, Unavailable as UN};
use tonic::Status as St;

use super::{
    CheckpointSidecarOptions as Opts, checkpoint_execution_metadata_for_sandbox as ckpt_meta,
    read_checkpoint_snapshot_execution as read_snap,
    refuse_superseded_checkpoint_with_node as ref_ckpt,
    refuse_superseded_execution_with_client as ref_exec, tests::environments, *,
};
use crate::db::{self, RestoreTransferScopeRow, SandboxRow};
use crate::node_manager_transport::fake::{FakeNodeManager, ServedNodeManager};
use crate::proto::{RollbackRequest, StartRequest};
use crate::service::activation_support::{self as act, internal_request};
use crate::service::create_support::bind_disk_execution;
use crate::service::environment_selection::select_restore_with_client;
use crate::service::start::{
    StartAdmission,
    restore_staging::{
        finish_in_place_restore as fin_rst, prepare_suspend_restore_dir as prep_rst,
    },
};
use crate::service::tail_support::{connect_node, sandbox_artifact_metadata_json};
use crate::service::test_options::test_node_id;
use crate::service::{SandboxManagerService as Svc, SandboxManagerServiceOptions as SvcOpts};
use crate::snapshot_restore::RestorePrepared;
use crate::snapshot_upload::{SNAPSHOT_METADATA_VERSION as V2, SnapshotMeta};
use crate::state::SandboxState;

const HASH_A: &str = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const URI: &str = "s3://snapshots/suspend/e0?region=us-east-1";
const PAST: &str = "sentinel-past-fence";
const STOP: &str = "sentinel-stop";
type Counter = Arc<AtomicUsize>;
type FakeNode = (ServedNodeManager, Arc<AtomicBool>, Counter, Counter);

fn wf(d: &Path, n: &str, b: &[u8]) {
    fs::write(d.join(n), b).unwrap();
}
fn wj<T: serde::Serialize>(d: &Path, n: &str, v: &T) {
    wf(d, n, &serde_json::to_vec(v).unwrap());
}
fn sem(e: &Ex) -> SnapshotExecutionMetadata {
    SnapshotExecutionMetadata::new(e.clone()).unwrap()
}
fn eh(e: St, c: tonic::Code, s: &str) {
    assert!(e.code() == c && e.message().contains(s), "{e}");
}
fn row(svc: &Svc, id: &str) -> SandboxRow {
    svc.lookup_sandbox(id).unwrap()
}
fn set(svc: &Svc, id: &str, clause: &str) {
    let q = format!("UPDATE sandboxes SET {clause} WHERE id=?1");
    svc.db.lock().unwrap().execute(&q, [id]).unwrap();
}
fn adopt(svc: &Svc, id: &str, pin: Pin, d: &Path) {
    let p = d.to_string_lossy();
    svc.local_artifacts().adopt_suspended(id, pin, &p).unwrap();
}
fn sm(v: u32, e: Option<SnapshotExecutionMetadata>) -> SnapshotMeta {
    let id = SandboxId::new();
    let j = format!(
        r#"{{"version":{v},"sandbox_id":"{id}","size_bytes":16,"created_at":"2026-01-01T00:00:00Z","source":{{"runtime":"fc","template_id":"default"}}}}"#
    );
    let mut m: SnapshotMeta = serde_json::from_str(&j).unwrap();
    m.execution = e;
    m
}
fn fmeta(sid: &str, ex: Option<&Ex>, pin: Option<Pin>) -> SnapshotMeta {
    let mut m = sm(V2, ex.map(sem));
    (m.sandbox_id, m.local_artifact_id) = (sid.into(), pin);
    (m.artifact_kind, m.artifact_origin) =
        (Some(ArtifactKind::Full), Some(ArtifactOrigin::Suspend));
    m
}
fn seed_ckpt(svc: &Svc, s: &str, pin: Pin, ex: &Ex) -> (PathBuf, PathBuf) {
    let r = svc.cache_root().join(s);
    let sn = r.join("snapshot");
    fs::create_dir_all(r.join("instance")).unwrap();
    fs::create_dir_all(&sn).unwrap();
    wf(&r, "instance/rootfs.ext4", b"x");
    wf(&sn, "vmstate", b"vm");
    wf(&sn, "memory", &[0u8; 4096]);
    wj(&sn, "snapshot.json", &fmeta(s, Some(ex), Some(pin)));
    (r, sn)
}
fn seed_md(root: &Path, r: &SandboxRow, ex: &Ex) {
    let j = sandbox_artifact_metadata_json(r, ex.clone(), None, None).unwrap();
    fs::write(root.join("metadata.json"), j).unwrap();
}
type Node = ServedNodeManager;
fn mk_svc(st: SandboxState, b: Option<&Ex>, nm: Option<&Node>) -> (TempDir, Svc, String) {
    let tmp = tempfile::tempdir().unwrap();
    let (conn, s) = (db::test_conn(), SandboxId::new().to_string());
    db::fixture::insert_test_sandbox(&conn, &s, st);
    let q = "UPDATE sandboxes SET template_hash=?1, pool_template='seed' WHERE id=?2";
    conn.execute(q, [HASH_A, &s]).unwrap();
    if let Some(e) = b {
        db::upsert_sandbox_execution_metadata(&conn, &s, e).unwrap();
    }
    let cache = tmp.path().join("cache");
    fs::create_dir_all(cache.join(&s)).unwrap();
    let mut o = SvcOpts::for_test_in(tmp.path());
    (o.create_cache_dir, o.sandbox_runtime_live) = (Some(cache), Arc::new(|_: &str| false));
    if let Some(n) = nm {
        o.node_manager = n.connector();
    }
    (tmp, Svc::new_with_options(conn, o), s)
}
fn rresp(d: &Def, e: &Ex, sel: Sel) -> ResolveResp {
    let mut r = ResolveResp::default();
    (r.definition, r.execution, r.accepted_selection) =
        (Some(d.into()), Some(e.into()), sel as i32);
    r
}
fn row_of(b: Option<&Ex>) -> SandboxRow {
    let (_t, svc, s) = mk_svc(SandboxState::Suspended, b, None);
    row(&svc, &s)
}
fn req_env(req: &ResolveReq) -> Option<&str> {
    match &req.compatible {
        Some(Compatible::RestoreSource(s)) => s.environment.as_deref(),
        _ => req.reference.as_deref(),
    }
}
fn mk_node(e0: &Ex, e1: &Ex) -> FakeNode {
    let rej = Arc::new(AtomicBool::new(false));
    let (cc, rc) = (Counter::default(), Counter::default());
    let cat = CompiledEnvironment::cached_for_architecture(e0.guest().architecture).unwrap();
    let (d0, d1) = (cat[0].definition().clone(), cat[1].definition().clone());
    let (s0, s1) = (e0.environment().unwrap(), e1.environment().unwrap());
    let (s0, s1) = (s0.to_string(), s1.to_string());
    let (e0, e1, rj, c2, r2) = (e0.clone(), e1.clone(), rej.clone(), cc.clone(), rc.clone());
    let p = NetworkPoolStatusResponse {
        sandbox_cgroup_memory_mib: 4096,
        sandbox_memory_headroom_mib: 256,
        sandbox_guest_memory_max_mib: 3840,
        ..Default::default()
    };
    let res = move |req: ResolveReq| match req_env(&req) {
        Some(e) if e == s0 => Ok(rresp(&d0, &e0, Sel::Restore)),
        Some(e) if e == s1 && !rj.load(SEQ) => Ok(rresp(&d1, &e1, Sel::Restore)),
        _ => Err(St::failed_precondition("revoked")),
    };
    let nm =
        FakeNodeManager::default()
            .unary(
                "GetNetworkPoolStatus",
                move |_: NetworkPoolStatusRequest| Ok(p.clone()),
            )
            .unary("ResolveExecutionEnvironment", res)
            .unary("Allocate", |_: AllocateRequest| {
                Err::<AllocateResponse, _>(St::aborted(PAST))
            })
            .unary(
                "BtrfsDeleteSandboxInstance",
                |_: BtrfsDeleteSandboxInstanceRequest| {
                    Ok(BtrfsDeleteSandboxInstanceResponse::default())
                },
            )
            .unary("CleanupSandbox", move |_: CleanupSandboxRequest| {
                c2.fetch_add(1, SEQ);
                Err::<CleanupSandboxResponse, _>(St::aborted(STOP))
            })
            .unary(
                "RollbackBtrfsSnapshot",
                move |_: RollbackBtrfsSnapshotRequest| {
                    r2.fetch_add(1, SEQ);
                    Err::<RollbackBtrfsSnapshotResponse, _>(St::aborted("sentinel-btrfs"))
                },
            )
            .serve();
    (nm, rej, cc, rc)
}

#[tokio::test]
async fn sidecar_decoding_symlink_and_pin_provenance() {
    let (e0, e1) = environments();
    let rd = |p: &Path, o: &Opts| read_ckpt_with_opts(p, &[], o, false);
    let sc = |rem, rt: &Ex, sn: &SnapshotMeta| {
        let d = tempfile::tempdir().unwrap();
        wj(d.path(), "runtime.json", &sem(rt));
        wj(d.path(), "snapshot.json", sn);
        let o = Opts {
            remote_staged: rem,
            ..Opts::default()
        };
        rd(d.path(), &o).map(|(m, _)| m.into_execution().environment())
    };
    let (v2_1, v2_0, v1) = (sm(V2, Some(sem(&e1))), sm(V2, Some(sem(&e0))), sm(1, None));
    assert_eq!(sc(false, &e1, &v2_1).unwrap(), e1.environment());
    sc(false, &e1, &v2_0).unwrap_err();
    assert_eq!(sc(true, &e0, &v2_1).unwrap(), e1.environment());
    assert_eq!(sc(true, &e1, &v1).unwrap(), None);

    let (root, rsid) = (tempfile::tempdir().unwrap(), SandboxId::new());
    let rdir = root.path().join(rsid.to_string()).join("snapshot");
    fs::create_dir_all(&rdir).unwrap();
    symlink(&rdir, root.path().join("link")).unwrap();
    let rce = |s: &str| {
        let (p, seg) = (root.path().to_path_buf(), s.to_owned());
        async move {
            read_snap("s", &p, &[&seg], Opts::default(), false)
                .await
                .unwrap_err()
                .code()
        }
    };
    assert_eq!((rce("link").await, rce("missing").await), (FP, UN));
    fs::create_dir_all(root.path().join("nonreg/runtime.json")).unwrap();
    fs::create_dir_all(root.path().join("socksidecar")).unwrap();
    let _sock = UnixListener::bind(root.path().join("socksidecar/runtime.json")).unwrap();
    for seg in ["nonreg", "socksidecar"] {
        let r = rd(&root.path().join(seg), &Opts::default());
        assert!(matches!(r, Err(SidecarErr::Invalid(_))) && rce(seg).await == FP);
    }

    let (dir, sid) = (tempfile::tempdir().unwrap(), SandboxId::new().to_string());
    let (other, actual, expected) = (SandboxId::new().to_string(), Pin::new(), Pin::new());
    let raw = serde_json::json!({"version":2,"sandbox_id":sid,"local_artifact_id":actual.to_string(),
        "artifact_kind":"full","artifact_origin":"suspend","source":{"runtime":"firecracker"},
        "execution":{"schema_version":99,"missing_state_format":true}});
    let read = |s: &str, p: Pin| {
        let mut o = Opts::for_suspend_sandbox(&row_of(None), false);
        o.allow_absent_dir = true;
        (o.expected_sandbox_id, o.expected_pin) = (Some(s.into()), Some(p));
        rd(dir.path(), &o)
    };
    let b1 = serde_json::to_vec(&fmeta(&sid, None, Some(actual))).unwrap();
    for bytes in [b1, serde_json::to_vec(&raw).unwrap()] {
        wf(dir.path(), "snapshot.json", &bytes);
        for (s, p) in [(sid.as_str(), expected), (other.as_str(), actual)] {
            assert!(matches!(read(s, p), Err(SidecarErr::WrongPin(_))));
        }
        assert!(matches!(read(&sid, actual), Err(SidecarErr::Invalid(_))));
    }
    let sched =
        |s: &str| serde_json::json!({"name":"n","timestamp":"2026-01-01T00:00:00Z","sandbox_id":s});
    wj(dir.path(), "runtime.json", &sem(&e0));
    wj(dir.path(), "snapshot.json", &sched(&other));
    assert!(matches!(read(&sid, actual), Err(SidecarErr::WrongPin(_))));
    wj(dir.path(), "snapshot.json", &sched(&sid));
    read(&sid, actual).unwrap();
    for (enc, pm) in [(false, None), (true, Some(expected))] {
        let id = SandboxId::new().to_string();
        let snap = dir.path().join(&id).join("snapshot");
        fs::create_dir_all(&snap).unwrap();
        wj(&snap, "runtime.json", &sem(&e0));
        wj(&snap, "snapshot.json", &fmeta(&id, Some(&e1), pm));
        let mut r = row_of(Some(&e0));
        (r.id, r.volume_encryption, r.current_local_artifact_id) = (id, enc, Some(expected));
        let res = ckpt_meta(&r, dir.path()).await;
        if enc {
            assert_eq!(res.unwrap().execution(), &e0);
        } else {
            assert!(matches!(res, Err(Refusal::Retry(s)) if s.code() == FP));
        }
    }
}

#[tokio::test]
async fn supersession_node_selection_and_v_prefixed_legacy_symmetry() {
    let (e0, e1) = environments();
    let cat = CompiledEnvironment::for_architecture(e0.guest().architecture).unwrap();
    let e0_d = CompiledEnvironment::of_execution(&cat, &e0)
        .unwrap()
        .definition();
    let [(p_d, p), (x_d, x), (cb_d, cb)] = ["a", "9", "1"].map(|rc| {
        let mut spec = e0_d.descriptor().spec().clone();
        let RuntimeBinding::ManagedRelease(rel) = &mut spec.runtime;
        rel.digest = format!("sha256:{}", rc.repeat(64)).parse().unwrap();
        let def = Def::new(EnvironmentDescriptor::try_from(spec).unwrap());
        (def.clone(), def.execution_requirements().unwrap())
    });
    let resolves = Arc::new(AtomicUsize::new(0));
    let [pr, cr, xr] = [&p_d, &cb_d, &x_d].map(|d| d.reference().to_string());
    let (rc, pd2, p2) = (resolves.clone(), p_d.clone(), p.clone());
    let (cd2, c2) = (cb_d.clone(), cb.clone());
    let res_fn = move |req: ResolveReq| {
        rc.fetch_add(1, SEQ);
        match req_env(&req) {
            Some(e) if e == pr => Ok(rresp(&pd2, &p2, Sel::Restore)),
            Some(e) if e == cr => Ok(rresp(&cd2, &c2, Sel::ColdBoot)),
            Some(e) if e == xr => Err(St::failed_precondition("revoked")),
            _ => Err(St::not_found("unknown")),
        }
    };
    let node = FakeNodeManager::default()
        .unary("ResolveExecutionEnvironment", res_fn)
        .serve();
    let conn = node.connector();
    let [r0, r1, rp, ru] = [Some(&e0), Some(&e1), Some(&p), None].map(row_of);
    let d = tempfile::tempdir().unwrap();
    wf(d.path(), "vmstate", b"vm");
    wf(d.path(), "memory", &[0u8; 64]);
    wj(d.path(), "runtime.json", &sem(&e0));
    let chk = |r, b| ref_ckpt(&conn, r, (d.path(), &[]), Opts::default(), b);
    chk(&r0, true).await.unwrap();
    assert_eq!(chk(&r1, true).await.unwrap_err().code(), FP);
    chk(&r1, false).await.unwrap();
    chk(&ru, true).await.unwrap();

    let mut v1_v9 = sm(1, None);
    v1_v9.source.runtime_version = Some(e0.runtime().version.clone());
    v1_v9.source.state_format_version = Some("v9.0.0".parse().unwrap());
    let v9 = resolve_snap_exec(&v1_v9, e0.guest().architecture).unwrap();
    let ve = v9.execution();
    let cases = [
        (ve, &e0, true),
        (&e0, ve, true),
        (&e1, ve, false),
        (ve, &e1, false),
    ];
    for (a, b, exp) in cases {
        assert_eq!(local_compat(a, b), Some(exp));
    }
    for (a, b) in [(sem(&e0), v9.clone()), (v9, sem(&e0))] {
        let got = reconcile_pair(d.path(), a, b).unwrap().into_execution();
        assert_eq!(got.environment(), e0.environment());
    }
    let mut cl = connect_node(&conn).await.unwrap();
    let before = resolves.load(SEQ);
    let sel = SelectedEnvironment {
        definition: p_d,
        execution: p,
    };
    ref_exec(&mut cl, &rp, &e0, Some(Some(&sel))).await.unwrap();
    assert_eq!(resolves.load(SEQ), before);
    let ex = ref_exec(&mut cl, &rp, &x, None).await.unwrap_err();
    let cbe = select_restore_with_client(&mut cl, &cb).await.unwrap_err();
    assert_eq!((ex.code(), cbe.code()), (FP, FP));
}

type Susp = (TempDir, Svc, String, SandboxRow, PathBuf, PathBuf, Pin);
fn mk_susp(bind: Option<&Ex>, ck: &Ex, node: &ServedNodeManager, do_adopt: bool) -> Susp {
    let (t, sv, sid) = mk_svc(SandboxState::Suspended, bind, Some(node));
    let p0 = Pin::new();
    let (rt, sn) = seed_ckpt(&sv, &sid, p0, ck);
    if do_adopt {
        adopt(&sv, &sid, p0, &sn);
    }
    let r = row(&sv, &sid);
    (t, sv, sid, r, rt, sn, p0)
}
async fn start_susp(svc: &Svc, id: &str) -> St {
    let mut req = StartRequest::default();
    (req.sandbox_id, req.checkpoint) = (id.into(), Some("suspend".into()));
    let a = act::IdentityFreeDirectActivationAuthority::LocalProducer;
    let f = svc.start_sandbox_with_upgrade_authority(req, false, a, StartAdmission::default());
    Box::pin(f).await.unwrap_err()
}
async fn warm(s: &Svc, sid: &str) -> St {
    let mut q = StartRequest::default();
    (q.sandbox_id, q.from_warm) = (sid.into(), true);
    s.start_sandbox(q, false).await.unwrap_err()
}
async fn rst(s: &Svc, q: &StartRequest, u: Option<&str>) -> St {
    let u = u.map(str::to_owned);
    s.restore_suspended_for_test(q, u).await.unwrap_err()
}

#[tokio::test]
async fn ordinary_restore_and_full_rollback_fences() {
    let (e0, e1) = environments();
    let (node, ..) = mk_node(&e0, &e1);
    let (_t, svc, s, r0, root, snap, pin) = mk_susp(Some(&e0), &e1, &node, true);
    wj(&snap, "runtime.json", &sem(&e1));
    seed_md(&root, &r0, &e0);
    eh(start_susp(&svc, &s).await, FP, "superseded");

    let _ = seed_ckpt(&svc, &s, pin, &e0);
    wj(&snap, "runtime.json", &sem(&e0));
    db::upsert_sandbox_execution_metadata(&svc.db.lock().unwrap(), &s, &e1).unwrap();
    seed_md(&root, &row(&svc, &s), &e1);
    eh(start_susp(&svc, &s).await, FP, "superseded");
    set(&svc, &s, "volume_encryption=1");
    eh(start_susp(&svc, &s).await, AB, PAST);

    let (_te, svce, se, re, roote, snape, _) = mk_susp(Some(&e1), &e0, &node, false);
    wj(&snape, "runtime.json", &sem(&e0));
    set(
        &svce,
        &se,
        "volume_encryption=1,current_local_artifact_id=NULL",
    );
    seed_md(&roote, &re, &e1);
    eh(start_susp(&svce, &se).await, AB, PAST);
    assert!(row(&svce, &se).current_local_artifact_id.is_some());

    let (_t2, svc2, s2, _, root2, _, _) = mk_susp(None, &e0, &node, true);
    set(&svc2, &s2, "execution_metadata_json='{not-json'");
    let row_u = row(&svc2, &s2);
    assert!(row_u.execution_metadata.is_none());
    seed_md(&root2, &row_u, &e0);
    eh(start_susp(&svc2, &s2).await, AB, PAST);

    let (rb_node, rej, cc, rc) = mk_node(&e0, &e1);
    let seed_snap = |root: &Path, sid: &str, name: &str, exec: &Ex| {
        let d = root.join("snapshots").join(name);
        fs::create_dir_all(&d).unwrap();
        wf(&d, "rootfs.ext4", b"snap-rootfs");
        wf(&d, "vmstate", b"v");
        wf(&d, "memory", &[0u8; 4096]);
        wj(&d, "runtime.json", &sem(exec));
        wj(&d, "snapshot.json", &fmeta(sid, Some(exec), None));
    };
    async fn rb(svc: &Svc, sid: &str, name: &str, auto: bool) -> St {
        let mut r = RollbackRequest::default();
        (r.sandbox_id, r.snapshot_name, r.auto_restart) = (sid.into(), name.into(), auto);
        svc.rollback(internal_request(r)).await.unwrap_err()
    }
    let mk_rb = |enc: bool| {
        let (t, svc, s) = mk_svc(SandboxState::Started, Some(&e1), Some(&rb_node));
        let owner = &pplx_space_accounts::ROOT_SANDBOX_OWNER;
        db::update_user(&svc.db.lock().unwrap(), &s, owner).unwrap();
        if enc {
            set(&svc, &s, "volume_encryption=1");
        }
        let r = svc.cache_root().join(&s);
        fs::create_dir_all(r.join("instance")).unwrap();
        wf(&r, "instance/rootfs.ext4", b"live-e1-disk");
        (t, svc, s, r)
    };
    let (_trb, svrb, srb, rrb) = mk_rb(false);
    seed_snap(&rrb, &srb, "f-e0-snap", &e0);
    seed_snap(&rrb, &srb, "f-e1-snap", &e1);
    seed_snap(&rrb, "other-sbx", "f-foreign", &e1);
    eh(rb(&svrb, &srb, "f-e0-snap", true).await, FP, "superseded");
    eh(
        rb(&svrb, &srb, "f-foreign", true).await,
        FP,
        "another sandbox",
    );
    assert_eq!((cc.load(SEQ), rc.load(SEQ)), (0, 0));
    let after = row(&svrb, &srb);
    assert!(
        after.state.is_unowned(SandboxState::Started)
            && after.execution_metadata.as_ref() == Some(&e1)
    );
    assert_eq!(
        fs::read(rrb.join("instance/rootfs.ext4")).unwrap(),
        b"live-e1-disk"
    );
    assert!(!rrb.join("snapshot").exists());
    rej.store(true, SEQ);
    eh(rb(&svrb, &srb, "f-e1-snap", true).await, FP, "revoked");
    rej.store(false, SEQ);
    assert_eq!(cc.load(SEQ), 0);
    eh(rb(&svrb, &srb, "f-e1-snap", true).await, AB, STOP);
    assert_eq!(cc.load(SEQ), 1);
    for (enc, n, ex, auto) in [
        (true, "f-e0", &e0, true),
        (true, "f-e1", &e1, true),
        (false, "f-e0", &e0, false),
    ] {
        let (_ti, svci, si, ri) = mk_rb(enc);
        seed_snap(&ri, &si, n, ex);
        eh(rb(&svci, &si, n, auto).await, AB, STOP);
    }
    for enc in [false, true] {
        let (_ts, svcs, ss, roots) = mk_rb(enc);
        seed_snap(&roots, &ss, "f-e1-snap", &e1);
        let out = tempfile::tempdir().unwrap();
        symlink(out.path(), roots.join("snapshot")).unwrap();
        let e = rb(&svcs, &ss, "f-e1-snap", true).await;
        eh(e, FP, "rollback destination");
    }
    assert_eq!(cc.load(SEQ), 4);
}

#[tokio::test]
async fn warm_start_and_source_node_remote_recovery_fences() {
    let (e0, e1) = environments();
    let (_t, svc, id) = mk_svc(SandboxState::Stopped, Some(&e1), None);
    let root = svc.cache_root().join(&id);
    let (snap, disk) = (root.join("snapshot"), root.join("instance"));
    fs::create_dir_all(&snap).unwrap();
    fs::create_dir_all(&disk).unwrap();
    let dpin = Pin::new();
    wf(&disk, "rootfs.ext4", b"e1-disk");
    let (nex, dp) = (row(&svc, &id).node_execution_id, disk.to_string_lossy());
    svc.local_artifacts()
        .publish_stopped(&id, nex, dpin, &dp)
        .unwrap();
    wf(&snap, "vmstate", b"vm");
    wj(&snap, "runtime.json", &sem(&e0));
    eh(warm(&svc, &id).await, FP, "memory is missing");
    assert_eq!(row(&svc, &id).current_local_artifact_id, Some(dpin));
    wf(&snap, "memory", &[0u8; 64]);
    assert_eq!(warm(&svc, &id).await.code(), FP);
    let r = row(&svc, &id);
    assert!(r.state.is_unowned(SandboxState::Stopped) && r.current_local_artifact_id == Some(dpin));
    wj(&snap, "runtime.json", &sem(&e1));
    wj(
        &snap,
        "snapshot.json",
        &fmeta(&id, Some(&e1), Some(Pin::new())),
    );
    assert!(!warm(&svc, &id).await.message().contains("does not match"));
    assert!(row(&svc, &id).state.is_unowned(SandboxState::Suspended));

    let cat = CompiledEnvironment::for_architecture(Arch::X86_64).unwrap();
    let e1_disk = cat[1..]
        .iter()
        .map(|c| c.definition().execution_requirements().unwrap())
        .find(|c| bind_disk_execution(Some(c), e0.clone()).is_ok())
        .unwrap();
    let (node, ..) = mk_node(&e0, &e1_disk);
    let this_node = test_node_id().to_string();
    let mk_sreq = |sid: &str| {
        let mut q = StartRequest::default();
        (q.sandbox_id, q.checkpoint) = (sid.into(), Some("suspend".into()));
        q.suspend_restore_source_node = Some(this_node.clone());
        q.suspend_restore_storage_uri = Some(URI.into());
        q
    };

    let (_tu, svcu, uid, urow, uroot, usnap, up0) = mk_susp(Some(&e0), &e0, &node, false);
    seed_md(&uroot, &urow, &e0);
    let ureq = mk_sreq(&uid);
    wj(
        &usnap,
        "snapshot.json",
        &fmeta("other-sbx", Some(&e0), Some(up0)),
    );
    eh(rst(&svcu, &ureq, None).await, FP, "another sandbox");
    assert!(row(&svcu, &uid).current_local_artifact_id.is_none());
    wj(&usnap, "snapshot.json", &fmeta(&uid, Some(&e0), Some(up0)));
    eh(rst(&svcu, &ureq, None).await, AB, PAST);
    assert_eq!(row(&svcu, &uid).current_local_artifact_id, Some(up0));
    ckpt_meta(&row(&svcu, &uid), svcu.cache_root())
        .await
        .unwrap();

    // Already-catalogued pin after auto-stop + warm restage must not collide or mint a mismatched pin.
    let (_tc2, svcc2, cid2, crow2, croot2, csnap2, cp0) = mk_susp(Some(&e0), &e0, &node, true);
    seed_md(&croot2, &crow2, &e0);
    assert!(matches!(
        db::stop_suspended_for_auto_lifecycle(&svcc2.db_conn().unwrap(), &cid2).unwrap(),
        db::StateWriteOutcome::Applied { .. }
    ));
    assert!(matches!(
        db::restage_for_warm_start(&svcc2.db_conn().unwrap(), &cid2).unwrap(),
        db::StateWriteOutcome::Applied { .. }
    ));
    assert!(row(&svcc2, &cid2).current_local_artifact_id.is_none());
    // A sidecar naming an artifact catalogued under a different sandbox/path is refused.
    let (other_sbx, other_pin) = (SandboxId::new().to_string(), Pin::new());
    db::fixture::insert_test_sandbox(
        &svcc2.db_conn().unwrap(),
        &other_sbx,
        SandboxState::Suspended,
    );
    svcc2
        .local_artifacts()
        .adopt_suspended(
            &other_sbx,
            other_pin,
            &croot2.join("other-path").to_string_lossy(),
        )
        .unwrap();
    wj(
        &csnap2,
        "snapshot.json",
        &fmeta(&cid2, Some(&e0), Some(other_pin)),
    );
    eh(
        rst(&svcc2, &mk_sreq(&cid2), None).await,
        FP,
        "owned by another entry",
    );
    wj(
        &csnap2,
        "snapshot.json",
        &fmeta(&cid2, Some(&e0), Some(cp0)),
    );
    eh(rst(&svcc2, &mk_sreq(&cid2), None).await, AB, PAST);
    assert!(row(&svcc2, &cid2).current_local_artifact_id.is_none());
    ckpt_meta(&row(&svcc2, &cid2), svcc2.cache_root())
        .await
        .unwrap();

    let (_tr, svcr, sid, rrow, rroot, rsnap, p0) = mk_susp(Some(&e1_disk), &e0, &node, true);
    seed_md(&rroot, &rrow, &e0);
    let sreq = mk_sreq(&sid);
    eh(rst(&svcr, &sreq, None).await, FP, "superseded");
    fs::remove_file(rsnap.join("vmstate")).unwrap();
    eh(warm(&svcr, &sid).await, FP, "pinned suspend checkpoint");
    assert!(rsnap.join("snapshot.json").exists());
    wf(&rsnap, "vmstate", b"vm");

    let mut gp = e0.guest();
    gp.architecture = [Arch::Aarch64, Arch::X86_64][(gp.architecture != Arch::X86_64) as usize];
    let bad = Ex::new(e0.runtime().clone(), gp, e0.state_format().cloned(), vec![]).unwrap();
    wj(&rsnap, "snapshot.json", &fmeta(&sid, Some(&bad), Some(p0)));
    eh(rst(&svcr, &sreq, Some(URI)).await, FP, "runtime or guest");

    // Unremovable runtime.json unwinds a newly-created uncontaminated scope even when rootfs.ext4 exists,
    // while preserving an already-recorded dirty scope.
    assert!(rroot.join("instance/rootfs.ext4").exists());
    let prep_f = |u: &str| prep_rst(&svcr, &rrow, sid.clone(), Some(u.into()), None, None, None);
    fs::create_dir(rsnap.join("runtime.json")).unwrap();
    let _ = prep_f(URI).await.unwrap_err();
    assert!(!svcr.checkpoint_replacement_pending(&sid).unwrap());
    fs::remove_dir(rsnap.join("runtime.json")).unwrap();
    wj(&rsnap, "runtime.json", &sem(&e1_disk));
    let vl = tokio::net::UnixListener::bind(_tr.path().join("absent-volume-manager.sock")).unwrap();
    let vsvc = tower::service_fn(|req: http::Request<tonic::body::Body>| async move {
        use crate::service::answer;
        use pplx_space_volmgr_client::proto as vol;
        let r = if req.uri().path().ends_with("/CancelTransfer") {
            answer(req, |_: vol::CancelTransferRequest| {
                Ok(vol::CancelTransferResponse::default())
            })
            .await
        } else {
            St::invalid_argument("stop").into_http::<tonic::body::Body>()
        };
        Ok::<_, std::convert::Infallible>(r)
    });
    let vsrv = tokio::spawn(
        tonic::transport::Server::builder()
            .serve_with_incoming(vsvc, tokio_stream::wrappers::UnixListenerStream::new(vl)),
    );
    let _ = prep_f("not-a-uri").await.unwrap_err();
    assert!(!rsnap.join("runtime.json").exists());
    assert!(svcr.checkpoint_replacement_pending(&sid).unwrap());
    let cur_scope = || {
        db::read::sandbox_view(&svcr.db_conn().unwrap(), &sid)
            .restore_scope()
            .scope()
            .unwrap()
            .unwrap()
            .transfer_scope_id
    };
    let scope_id_1 = cur_scope();
    fs::create_dir(rsnap.join("runtime.json")).unwrap();
    let err = prep_f(URI).await.unwrap_err();
    vsrv.abort();
    assert!(
        err.to_string().contains("remove stale runtime.json"),
        "{err}"
    );
    assert!(svcr.checkpoint_replacement_pending(&sid).unwrap());
    let scope_id = cur_scope();
    assert_ne!(scope_id, scope_id_1);
    fs::remove_dir(rsnap.join("runtime.json")).unwrap();
    let p_rem = Pin::new();
    let meta = fmeta(&sid, Some(&e0), Some(p_rem));
    wj(&rsnap, "snapshot.json", &meta);
    let mk_prep = |d: &Path, p, m| RestorePrepared {
        snapshot_dir: d.to_path_buf(),
        storage_uri: URI.into(),
        local_artifact_id: Some(p),
        artifact_kind: Some(ArtifactKind::Full),
        meta: m,
    };
    fin_rst(&svcr, &rrow, scope_id, None, mk_prep(&rsnap, p_rem, meta))
        .await
        .unwrap();
    assert!(!svcr.checkpoint_replacement_pending(&sid).unwrap());
    assert_eq!(row(&svcr, &sid).current_local_artifact_id, Some(p_rem));
    assert_eq!(row(&svcr, &sid).execution_metadata.as_ref(), Some(&e1_disk));
    eh(rst(&svcr, &sreq, None).await, FP, "superseded");
    eh(rst(&svcr, &sreq, Some(URI)).await, AB, PAST);

    // Unbound legacy row with no disk metadata.json stays unbound across finish_in_place_restore.
    let legacy = Ex::initial_firecracker(e0.guest().architecture, vec![]);
    for bind in [None, Some(&legacy)] {
        let (_tc, svcc, cid, crow, croot, csnap, _) = mk_susp(bind, &e0, &node, true);
        let (pl, sid_l) = (
            Pin::new(),
            pplx_space_snapshot_model::TransferScopeId::new(),
        );
        let ml = fmeta(&cid, Some(&e0), Some(pl));
        wj(&csnap, "snapshot.json", &ml);
        let sc = RestoreTransferScopeRow {
            transfer_scope_id: sid_l,
            execution_generation: None,
            activation_attempt_id: None,
            staging_dir: croot.join("stage").to_string_lossy().into_owned(),
        };
        assert!(db::begin_in_place_restore(&svcc.db_conn().unwrap(), &crow, None, &sc).unwrap());
        fin_rst(&svcc, &crow, sid_l, None, mk_prep(&csnap, pl, ml))
            .await
            .unwrap();
        assert_eq!(row(&svcc, &cid).execution_metadata.as_ref(), bind);
        eh(rst(&svcc, &mk_sreq(&cid), Some(URI)).await, AB, PAST);
    }
}
