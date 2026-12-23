//! Reader-only tests for superseded-checkpoint fencing and mixed-version Restore selection.

use std::os::unix::{fs::symlink, net::UnixListener};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst as SEQ};
use std::{fs, sync::Arc};
use tempfile::TempDir;

use pplx_space_artifact_model::SnapshotArtifact as Art;
use pplx_space_cpu_arch::Arch;
use pplx_space_execution_common::environment::EnvironmentDefinition as Def;
use pplx_space_execution_spec::{ExecutionMetadata as Ex, *};
use pplx_space_node_mgr_client::environment_selection::SelectedEnvironment;
use pplx_space_node_mgr_client::proto::{
    self as np, ExecutionEnvironmentSelection as Sel,
    ResolveExecutionEnvironmentRequest as ResolveReq,
    ResolveExecutionEnvironmentResponse as ResolveResp,
    resolve_execution_environment_request::Compatible,
};
use pplx_space_node_runtime_core::catalog::CompiledEnvironment;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::{
    ArtifactKind, ArtifactOrigin, LocalArtifactId as Pin, TransferScopeId,
};
use pplx_space_subject_model::SubjectId;
use pplx_space_volmgr_client::*;
use tonic::Code::{Aborted as AB, FailedPrecondition as FP, Unavailable as UN};
use tonic::Status as St;

use super::{
    CheckpointSidecarOptions as Opts, check_local_supersession as chk_loc,
    check_rollback_full_snapshot_restore_with_client as chk_rb,
    checkpoint_execution_metadata_for_sandbox as ckpt_meta,
    read_checkpoint_snapshot_execution as read_snap,
    refuse_superseded_checkpoint_with_node as ref_ckpt,
    refuse_superseded_execution_with_client as ref_exec, tests::environments, *,
};
use crate::db::{self, RestoreTransferScopeRow, SandboxRow};
use crate::node_manager_transport::fake::{FakeNodeManager as FakeNm, ServedNodeManager as Node};
use crate::proto::{RollbackRequest, StartRequest};
use crate::service::activation_support::{self as act, internal_request};
use crate::service::create_support::bind_disk_execution;
use crate::service::environment_selection::select_restore_with_client;
use crate::service::start::StartAdmission;
use crate::service::start::restore_staging::finish_in_place_restore as fin_rst;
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
type FakeNode = (Node, Arc<AtomicBool>, Counter, Counter);

#[derive(Default)]
struct OrdSt {
    resolves: AtomicUsize,
    saved_hits: AtomicUsize,
    fail_2nd: AtomicBool,
}

fn wf(d: &Path, n: &str, b: &[u8]) {
    fs::write(d.join(n), b).unwrap();
}
fn wj<T: serde::Serialize>(d: &Path, n: &str, v: &T) {
    wf(d, n, &serde_json::to_vec(v).unwrap());
}
fn sem(e: &Ex) -> SnapshotExecutionMetadata {
    SnapshotExecutionMetadata::new(e.clone()).unwrap()
}
fn wmeta(d: &Path, sid: &str, ex: &Ex, pin: Option<Pin>) {
    wj(d, "snapshot.json", &fmeta(sid, Some(ex), pin));
}
fn wrun(d: &Path, ex: &Ex) {
    wj(d, "runtime.json", &sem(ex));
}
fn eh(e: St, c: tonic::Code, s: &str) {
    assert!(e.code() == c && e.message().contains(s), "{e}");
}
fn eh2(e: St, c: tonic::Code, a: &str, b: &str) {
    assert!(
        e.code() == c && e.message().contains(a) && e.message().contains(b),
        "{e}"
    );
}
fn fp_err<T: std::fmt::Debug>(r: Result<T, St>) {
    assert_eq!(r.unwrap_err().code(), FP);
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
    let j = format!(
        r#"{{"version":{v},"sandbox_id":"{}","size_bytes":16,"created_at":"2026-01-01T00:00:00Z","source":{{"runtime":"fc","template_id":"default"}}}}"#,
        SandboxId::new()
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
fn seed_dir(d: &Path, sid: &str, ex: &Ex, pin: Option<Pin>, run: bool) {
    fs::create_dir_all(d).unwrap();
    wf(d, "vmstate", b"vm");
    wf(d, "memory", &[0u8; 4096]);
    if run {
        wrun(d, ex);
    }
    wmeta(d, sid, ex, pin);
}
fn seed_ckpt(svc: &Svc, s: &str, pin: Pin, ex: &Ex) -> (PathBuf, PathBuf) {
    let r = svc.cache_root().join(s);
    let sn = r.join("snapshot");
    fs::create_dir_all(r.join("instance")).unwrap();
    wf(&r, "instance/rootfs.ext4", b"x");
    seed_dir(&sn, s, ex, Some(pin), false);
    (r, sn)
}
fn seed_md(root: &Path, r: &SandboxRow, ex: &Ex) {
    let j = sandbox_artifact_metadata_json(r, ex.clone(), None, None).unwrap();
    wf(root, "metadata.json", j.as_bytes());
}
fn unb(e: &Ex) -> Ex {
    let (r, sf) = (e.runtime().clone(), e.state_format().cloned());
    Ex::new(r, e.guest(), sf, e.components().to_vec()).unwrap()
}
fn fc_unb(v: &str, g: GuestPlatform) -> Ex {
    let rt = RuntimeIdentity {
        kind: RuntimeKind::Firecracker,
        version: v.parse().unwrap(),
    };
    let sf = StateFormatIdentity {
        format: StateFormatName::parse(FIRECRACKER_STATE_FORMAT).unwrap(),
        version: "10.0.0".parse().unwrap(),
    };
    Ex::new(rt, g, Some(sf), vec![]).unwrap()
}
fn base_nm() -> FakeNm {
    let p = np::NetworkPoolStatusResponse {
        sandbox_cgroup_memory_mib: 4096,
        sandbox_memory_headroom_mib: 256,
        sandbox_guest_memory_max_mib: 3840,
        ..Default::default()
    };
    let net = move |_: np::NetworkPoolStatusRequest| Ok(p.clone());
    let al = |_: np::AllocateRequest| Err::<np::AllocateResponse, _>(St::aborted(PAST));
    let del = |_: np::BtrfsDeleteSandboxInstanceRequest| {
        Ok(np::BtrfsDeleteSandboxInstanceResponse::default())
    };
    FakeNm::default()
        .unary("GetNetworkPoolStatus", net)
        .unary("Allocate", al)
        .unary("BtrfsDeleteSandboxInstance", del)
}
fn seed_snap(root: &Path, sid: &str, name: &str, exec: &Ex) -> PathBuf {
    let d = root.join("snapshots").join(name);
    seed_dir(&d, sid, exec, None, true);
    wf(&d, "rootfs.ext4", b"snap-rootfs");
    d
}
fn mk_rb_svc(node: &Node, bind: &Ex, enc: bool) -> (TempDir, Svc, String, PathBuf) {
    let (t, svc, s) = mk_svc(SandboxState::Started, Some(bind), Some(node));
    let o = &pplx_space_accounts::ROOT_SANDBOX_OWNER;
    db::update_user(&svc.db.lock().unwrap(), &s, o).unwrap();
    if enc {
        set(&svc, &s, "volume_encryption=1");
    }
    let r = svc.cache_root().join(&s);
    fs::create_dir_all(r.join("instance")).unwrap();
    wf(&r, "instance/rootfs.ext4", b"live-e1-disk");
    (t, svc, s, r)
}
async fn rb_call(svc: &Svc, sid: &str, name: &str, auto: bool) -> St {
    let r = RollbackRequest {
        sandbox_id: sid.into(),
        snapshot_name: name.into(),
        auto_restart: auto,
        ..Default::default()
    };
    svc.rollback(internal_request(r)).await.unwrap_err()
}
fn mk_svc(st: SandboxState, b: Option<&Ex>, nm: Option<&Node>) -> (TempDir, Svc, String) {
    let (tmp, conn) = (tempfile::tempdir().unwrap(), db::test_conn());
    let s = SandboxId::new().to_string();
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
    let def = |e: &Ex| {
        let r = e.environment().unwrap();
        let c = cat.iter().find(|c| c.definition().reference() == r);
        c.unwrap().definition().clone()
    };
    let (d0, d1) = (def(e0), def(e1));
    let (s0, s1) = (d0.reference().to_string(), d1.reference().to_string());
    let (e0, e1, rj, c2, r2) = (e0.clone(), e1.clone(), rej.clone(), cc.clone(), rc.clone());
    let res = move |req: ResolveReq| match req_env(&req) {
        Some(e) if e == s0 => Ok(rresp(&d0, &e0, Sel::Restore)),
        Some(e) if e == s1 && !rj.load(SEQ) => Ok(rresp(&d1, &e1, Sel::Restore)),
        _ => Err(St::failed_precondition("revoked")),
    };
    let cln = move |_: np::CleanupSandboxRequest| {
        c2.fetch_add(1, SEQ);
        Err::<np::CleanupSandboxResponse, _>(St::aborted(STOP))
    };
    let rbk = move |_: np::RollbackBtrfsSnapshotRequest| {
        r2.fetch_add(1, SEQ);
        Err::<np::RollbackBtrfsSnapshotResponse, _>(St::aborted("sentinel-btrfs"))
    };
    let nm = base_nm()
        .unary("ResolveExecutionEnvironment", res)
        .unary("CleanupSandbox", cln)
        .unary("RollbackBtrfsSnapshot", rbk)
        .serve();
    (nm, rej, cc, rc)
}

#[tokio::test]
async fn sidecar_decoding_symlink_and_pin_provenance() {
    let (e0, e1) = environments();
    let rd = |p: &Path, o: &Opts| read_ckpt_with_opts(p, &[], o, false);
    let sc = |rem, rt: Option<&Ex>, sn: &SnapshotMeta| {
        let d = tempfile::tempdir().unwrap();
        if let Some(r) = rt {
            wrun(d.path(), r);
        }
        wj(d.path(), "snapshot.json", sn);
        let o = Opts {
            remote_staged: rem,
            ..Opts::default()
        };
        rd(d.path(), &o).map(|(m, _)| m.into_execution().environment())
    };
    let (v2_1, v2_0, v1) = (sm(V2, Some(sem(&e1))), sm(V2, Some(sem(&e0))), sm(1, None));
    assert_eq!(sc(false, Some(&e1), &v2_1).unwrap(), e1.environment());
    sc(false, Some(&e1), &v2_0).unwrap_err();
    assert_eq!(sc(true, Some(&e0), &v2_1).unwrap(), e0.environment());
    assert_eq!(sc(true, Some(&e1), &v1).unwrap(), e1.environment());
    assert_eq!(sc(true, None, &v2_1).unwrap(), e1.environment());

    let (root, rsid) = (tempfile::tempdir().unwrap(), SandboxId::new());
    let rdir = root.path().join(rsid.to_string()).join("snapshot");
    fs::create_dir_all(&rdir).unwrap();
    symlink(&rdir, root.path().join("link")).unwrap();
    let rp = root.path();
    let rce = |s: &'static str| async move {
        read_snap("s", rp, &[s], Opts::default(), false)
            .await
            .unwrap_err()
            .code()
    };
    assert_eq!((rce("link").await, rce("missing").await), (FP, UN));
    fs::create_dir_all(rp.join("nonreg/runtime.json")).unwrap();
    fs::create_dir_all(rp.join("socksidecar")).unwrap();
    let _sock = UnixListener::bind(rp.join("socksidecar/runtime.json")).unwrap();
    for seg in ["nonreg", "socksidecar"] {
        let r = rd(&rp.join(seg), &Opts::default());
        assert!(matches!(r, Err(SidecarErr::Invalid(_))) && rce(seg).await == FP);
    }

    let (dir, sid) = (tempfile::tempdir().unwrap(), SandboxId::new().to_string());
    let (other, actual, expected) = (SandboxId::new().to_string(), Pin::new(), Pin::new());
    let raw = serde_json::json!({"version":2,"sandbox_id":sid,"local_artifact_id":actual.to_string(),
        "artifact_kind":"full","artifact_origin":"suspend","source":{"runtime":"firecracker"},
        "execution":{"schema_version":99,"missing_state_format":true}});
    let read = |s: &str, p: Pin| {
        let mut o = Opts::for_suspend_sandbox(&row_of(None), false);
        (o.allow_absent_dir, o.expected_sandbox_id, o.expected_pin) =
            (true, Some(s.into()), Some(p));
        rd(dir.path(), &o)
    };
    let bad_v = serde_json::to_value(fmeta(&sid, None, Some(actual))).unwrap();
    for val in [&bad_v, &raw] {
        wj(dir.path(), "snapshot.json", val);
        for (s, p) in [(sid.as_str(), expected), (other.as_str(), actual)] {
            assert!(matches!(read(s, p), Err(SidecarErr::WrongPin(_))));
        }
        assert!(matches!(read(&sid, actual), Err(SidecarErr::Invalid(_))));
    }
    let sched =
        |s: &str| serde_json::json!({"name":"n","timestamp":"2026-01-01T00:00:00Z","sandbox_id":s});
    wrun(dir.path(), &e0);
    wj(dir.path(), "snapshot.json", &sched(&other));
    assert!(matches!(read(&sid, actual), Err(SidecarErr::WrongPin(_))));
    wj(dir.path(), "snapshot.json", &sched(&sid));
    read(&sid, actual).unwrap();
    for (enc, pm) in [(false, None), (true, Some(expected))] {
        let id = SandboxId::new().to_string();
        let snap = dir.path().join(&id).join("snapshot");
        fs::create_dir_all(&snap).unwrap();
        wrun(&snap, &e0);
        wmeta(&snap, &id, &e1, pm);
        let mut r = row_of(Some(&e0));
        (r.id, r.volume_encryption, r.current_local_artifact_id) = (id, enc, Some(expected));
        match (enc, ckpt_meta(&r, dir.path()).await) {
            (true, Ok(m)) => assert_eq!(m.execution(), &e0),
            (false, Err(Refusal::Retry(s))) => assert_eq!(s.code(), FP),
            other => panic!("{other:?}"),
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
    let mk_env = |ver: Option<&str>, rc: &str, alt: bool| {
        let mut spec = e0_d.descriptor().spec().clone();
        let RuntimeBinding::ManagedRelease(rel) = &mut spec.runtime;
        if let Some(v) = ver {
            rel.runtime.version = v.parse().unwrap();
        }
        rel.digest = format!("sha256:{}", rc.repeat(64)).parse().unwrap();
        if alt && let BootProfile::ArtifactsV1 { artifacts, .. } = &mut spec.boot {
            let a = &artifacts[0];
            let mut c = a.component().clone();
            c.digest = format!("sha256:{}", "f".repeat(64)).parse().unwrap();
            artifacts[0] = BootArtifact::new(a.role().clone(), c, a.format().clone());
        }
        let d = Def::new(EnvironmentDescriptor::try_from(spec).unwrap());
        (d.clone(), d.execution_requirements().unwrap())
    };
    let [p_p, p_lo, p_eqa, p_eqb, p_boot, p_hi, p_rev, p_x, p_cb] = [
        (None, "a", false),
        (Some("1.15.0"), "2", false),
        (Some("1.15.1"), "3", false),
        (Some("1.15.1"), "4", false),
        (Some("1.15.1"), "5", true),
        (Some("1.15.2"), "6", false),
        (Some("1.15.1"), "7", false),
        (None, "9", false),
        (None, "1", false),
    ]
    .map(|(v, rc, b)| mk_env(v, rc, b));
    let st = Arc::new(OrdSt::default());
    let [s_res, s_cln] = [st.clone(), st.clone()];
    let pairs = [&p_p, &p_lo, &p_eqa, &p_eqb, &p_boot, &p_hi].map(Clone::clone);
    let [cr, xr, rev_ref, eqb_ref, e0_ref] =
        [&p_cb.0, &p_x.0, &p_rev.0, &p_eqb.0, e0_d].map(|d| d.reference().to_string());
    let (cd2, c2, e0d, e0x, guest) = (
        p_cb.0.clone(),
        p_cb.1.clone(),
        e0_d.clone(),
        e0.clone(),
        e0.guest(),
    );
    let [u160, u161] = ["1.16.0", "1.16.1"].map(|v| fc_unb(v, guest));
    let res_fn = move |req: ResolveReq| {
        s_res.resolves.fetch_add(1, SEQ);
        match req_env(&req) {
            Some(e) if e == cr => Ok(rresp(&cd2, &c2, Sel::ColdBoot)),
            Some(e) if e == xr => Err(St::failed_precondition("revoked")),
            Some(e) if e == e0_ref => Ok(rresp(&e0d, &e0x, Sel::Restore)),
            Some(e) if e == rev_ref => Ok(rresp(&pairs[2].0, &pairs[2].1, Sel::Restore)),
            Some(e)
                if e == eqb_ref
                    && s_res.saved_hits.fetch_add(1, SEQ) > 0
                    && s_res.fail_2nd.load(SEQ) =>
            {
                Err(St::unavailable("second-saved-lookup"))
            }
            env => pairs
                .iter()
                .find(|(d, _)| env == Some(d.reference().to_string().as_str()))
                .map(|(d, e)| rresp(d, e, Sel::Restore))
                .ok_or_else(|| St::not_found("unknown")),
        }
    };
    let cln_fn = move |_: np::CleanupSandboxRequest| {
        if s_cln.fail_2nd.load(SEQ) {
            assert_eq!(s_cln.saved_hits.load(SEQ), 1);
        }
        Ok(np::CleanupSandboxResponse::default())
    };
    let rbk =
        |_: np::RollbackBtrfsSnapshotRequest| Ok(np::RollbackBtrfsSnapshotResponse::default());
    let ord_node = base_nm()
        .unary("ResolveExecutionEnvironment", res_fn)
        .unary("CleanupSandbox", cln_fn)
        .unary("RollbackBtrfsSnapshot", rbk)
        .serve();
    let conn = ord_node.connector();
    let [r0, r1, rp, ru] = [Some(&e0), Some(&e1), Some(&p_p.1), None].map(row_of);
    let d = tempfile::tempdir().unwrap();
    wf(d.path(), "vmstate", b"vm");
    wf(d.path(), "memory", &[0u8; 64]);
    wrun(d.path(), &e0);
    for (r, b, ok) in [
        (&r0, true, true),
        (&r1, true, false),
        (&r1, false, true),
        (&ru, true, true),
    ] {
        let res = ref_ckpt(&conn, r, (d.path(), &[]), Opts::default(), b).await;
        if ok {
            res.unwrap();
        } else {
            fp_err(res);
        }
    }

    let mut v1_v9 = sm(1, None);
    v1_v9.source.runtime_version = Some(e0.runtime().version.clone());
    v1_v9.source.state_format_version = Some("v9.0.0".parse().unwrap());
    let v9 = resolve_snap_exec(&v1_v9, e0.guest().architecture).unwrap();
    let ve = v9.execution();
    for (a, b, exp) in [
        (ve, &e0, true),
        (&e0, ve, true),
        (&e1, ve, false),
        (ve, &e1, false),
    ] {
        assert_eq!(local_compat(a, b), Some(exp));
    }
    for (a, b) in [(sem(&e0), v9.clone()), (v9, sem(&e0))] {
        let got = reconcile_pair(d.path(), a, b).unwrap().into_execution();
        assert_eq!(got.environment(), e0.environment());
    }

    // Ordering-key rules (lower rejected, equal iff compat passes, higher admitted)
    // and fail-closed revoked saved source in both local and node-backed checks.
    let (r_eqb, r_rev) = (row_of(Some(&p_eqb.1)), row_of(Some(&p_rev.1)));
    fp_err(chk_loc(&r_eqb, &unb(&p_lo.1)));
    for (r, p) in [
        (&r_eqb, &p_lo.1),
        (&row_of(Some(&p_hi.1)), &e0),
        (&r_eqb, &p_hi.1),
    ] {
        assert!(!chk_loc(r, p).unwrap());
    }
    for (c, ok) in [
        (&p_lo, false),
        (&p_eqa, true),
        (&p_boot, false),
        (&p_hi, true),
    ] {
        assert_eq!(defs_compat(&c.0, &c.1, &p_eqb.0, &p_eqb.1), ok);
    }

    let mut ocl = connect_node(&conn).await.unwrap();
    let mk_sel = |(d, e): &(Def, Ex)| SelectedEnvironment {
        definition: d.clone(),
        execution: e.clone(),
    };
    let [sel_p, s_lo, _s_eqa, s_eqb, s_boot, s_hi] =
        [&p_p, &p_lo, &p_eqa, &p_eqb, &p_boot, &p_hi].map(mk_sel);
    let before = st.resolves.load(SEQ);
    ref_exec(&mut ocl, &rp, &e0, Some(Some(&sel_p)))
        .await
        .unwrap();
    assert_eq!(st.resolves.load(SEQ), before);
    fp_err(select_restore_with_client(&mut ocl, &p_cb.1).await);

    let [r_unres, r_lo, r_u161] = [&p_x.1, &p_lo.1, &u161].map(|e| row_of(Some(e)));
    for (row, prod, pr, ok) in [
        (&rp, &p_x.1, None, false),
        (&r_eqb, &p_lo.1, None, false),
        (&r_eqb, &p_lo.1, Some(Some(&s_lo)), false),
        (&r_eqb, &p_eqb.1, Some(Some(&s_lo)), false),
        (&r_eqb, &p_boot.1, None, false),
        (&r0, &e0, Some(Some(&s_boot)), false),
        (&r_rev, &p_eqb.1, None, false),
        (&r_rev, &p_hi.1, Some(Some(&s_hi)), false),
        (&r_rev, &p_rev.1, Some(Some(&s_lo)), false),
        (&r_unres, &p_hi.1, None, false),
        (&r_eqb, &p_eqa.1, None, true),
        (&r_eqb, &p_hi.1, None, true),
        (&r_eqb, &p_lo.1, Some(Some(&s_eqb)), true),
        (&r_rev, &p_rev.1, Some(Some(&s_hi)), true),
        (&r_lo, &e0, Some(Some(&s_lo)), true),
    ] {
        let res = ref_exec(&mut ocl, row, prod, pr).await;
        if ok { res.unwrap() } else { fp_err(res) }
    }
    // Unbound-to-unbound Firecracker takes main's behavior without inventory RPC.
    let init_fc = Ex::initial_firecracker(guest.architecture, vec![]);
    let before = st.resolves.load(SEQ);
    assert!(chk_loc(&r_u161, &u160).unwrap() && chk_loc(&r_u161, &init_fc).unwrap());
    ref_exec(&mut ocl, &r_u161, &u160, None).await.unwrap();
    ref_exec(&mut ocl, &r_u161, &init_fc, None).await.unwrap();
    assert_eq!(st.resolves.load(SEQ), before);

    // Plaintext full-snapshot rollback carries preflight admission into restart.
    st.saved_hits.store(0, SEQ);
    st.fail_2nd.store(true, SEQ);
    let (_trb, svrb, srb, rroot) = mk_rb_svc(&ord_node, &p_eqb.1, false);
    let snap = seed_snap(&rroot, &srb, "f-eq", &p_eqa.1);
    let srb_row = row(&svrb, &srb);
    seed_md(&rroot, &srb_row, &p_eqb.1);
    let segs: &[&str] = &[&srb, "snapshots", "f-eq"];
    let adm = chk_rb(&mut ocl, &srb_row, (svrb.cache_root(), segs))
        .await
        .unwrap();
    assert_eq!(
        adm.admitted_execution(&srb_row, &p_eqa.1),
        Some(p_eqa.1.clone())
    );
    assert!(adm.admitted_execution(&srb_row, &p_hi.1).is_none());
    let mut bad_rows = [srb_row.clone(), srb_row.clone(), srb_row.clone()];
    bad_rows[0].execution_metadata = Some(p_hi.1.clone());
    bad_rows[1].uuid8 = "deadbeef".parse().unwrap();
    bad_rows[2].node_execution_id =
        Some(pplx_space_sandbox_model::SandboxActivationAttemptId::new());
    for r in &bad_rows {
        assert!(adm.admitted_execution(r, &p_eqa.1).is_none());
    }
    st.saved_hits.store(0, SEQ);
    eh(rb_call(&svrb, &srb, "f-eq", true).await, AB, PAST);
    assert_eq!(st.saved_hits.load(SEQ), 1);
    st.fail_2nd.store(false, SEQ);
    let ue = unb(&p_rev.1);
    wrun(&snap, &ue);
    wmeta(&snap, &srb, &ue, None);
    let mut rev_row = srb_row;
    rev_row.execution_metadata = Some(p_rev.1.clone());
    fp_err(chk_rb(&mut ocl, &rev_row, (svrb.cache_root(), segs)).await);
    let ue = unb(&e0);

    // Ordinary E0 restore with no saved binding keeps literal runtime.json without RPC even when
    // snapshot.json disagrees, across failed-Allocate retries and without adopting snapshot CPU.
    let (_tp, svp, sp, _, _, snp, pp) = mk_susp(None, &e0, None, &ord_node, true);
    wrun(&snp, &ue);
    let mut m_cpu = fmeta(&sp, Some(&p_hi.1), Some(pp));
    let cpu4 = Some(VcpuCount::new(std::num::NonZeroU32::new(4).unwrap()));
    m_cpu.execution = Some(sem(&p_hi.1).with_cpu_budget(cpu4));
    wj(&snp, "snapshot.json", &m_cpu);
    let o_unb = Opts::for_suspend_sandbox(&row(&svp, &sp), false);
    let (got_rt, _) =
        read_ckpt_with_opts(svp.cache_root(), &[&sp, "snapshot"], &o_unb, false).unwrap();
    assert!(got_rt.execution().environment().is_none() && got_rt.cpu_budget().is_none());
    let before = st.resolves.load(SEQ);
    eh(start_susp(&svp, &sp).await, AB, PAST);
    assert!(row(&svp, &sp).execution_metadata.is_none());
    eh(start_susp(&svp, &sp).await, AB, PAST);
    assert_eq!(st.resolves.load(SEQ), before);

    // Admitted legacy unbound E0 producer keeps bound saved E0 through Prepare and retry.
    let rej_e0 = Arc::new(AtomicBool::new(false));
    let prep_ctx: Arc<std::sync::Mutex<Option<(PathBuf, SandboxRow)>>> = Default::default();
    let prep_seen: Arc<std::sync::Mutex<Option<Ex>>> = Default::default();
    let (e0c, d0c, s0) = (e0.clone(), e0_d.clone(), e0_d.reference().to_string());
    let (rj, pc, ps) = (rej_e0.clone(), prep_ctx.clone(), prep_seen.clone());
    let e0_node = base_nm()
        .unary("ResolveExecutionEnvironment", move |req: ResolveReq| {
            if req_env(&req) == Some(s0.as_str()) && !rj.load(SEQ) {
                Ok(rresp(&d0c, &e0c, Sel::Restore))
            } else {
                Err(St::failed_precondition("revoked"))
            }
        })
        .unary("Allocate", |_: np::AllocateRequest| {
            Ok(np::AllocateResponse {
                sandbox_uid: 10000,
                slot: 1,
                slot_label: "01234567".into(),
                tap_device: "tap0".into(),
                guest_mac: "02:00:00:00:00:01".into(),
                ..Default::default()
            })
        })
        .unary("PrepareSandbox", move |req: np::PrepareSandboxRequest| {
            let ex = Ex::try_from(req.requested_execution.as_ref().unwrap()).unwrap();
            let (root, r) = pc.lock().unwrap().clone().unwrap();
            seed_md(&root, &r, &ex);
            *ps.lock().unwrap() = Some(ex);
            Err::<np::PrepareSandboxResponse, _>(St::aborted("after-prepare"))
        })
        .unary("CleanupSandbox", |_: np::CleanupSandboxRequest| {
            Ok(np::CleanupSandboxResponse::default())
        })
        .unary("Release", |_: np::ReleaseRequest| {
            Ok(np::ReleaseResponse::default())
        })
        .serve();
    let (_tb, svb, sb, r_b, rt_b, snb, _) = mk_susp(Some(&e0), &init_fc, Some(&e0), &e0_node, true);
    wrun(&snb, &init_fc);
    *prep_ctx.lock().unwrap() = Some((rt_b, r_b));
    let ic = tonic::Code::Internal;
    eh(start_susp(&svb, &sb).await, ic, "after-prepare");
    assert_eq!(prep_seen.lock().unwrap().as_ref(), Some(&e0));
    assert_eq!(row(&svb, &sb).execution_metadata.as_ref(), Some(&e0));
    eh(start_susp(&svb, &sb).await, ic, "after-prepare");
    rej_e0.store(true, SEQ);
    eh(start_susp(&svb, &sb).await, FP, "superseded");
    // Mismatched-runtime unbound producers (1.15.2 / v1.15.1) against bound E0 fail
    // closed in shared admission before Allocate/upsert or rollback stop.
    rej_e0.store(false, SEQ);
    for bad in [unb(&p_hi.1), fc_unb("v1.15.1", e0.guest())] {
        let (_tu, svu, su, _, _, snu, _) = mk_susp(Some(&e0), &bad, Some(&e0), &e0_node, true);
        wrun(&snu, &bad);
        eh(start_susp(&svu, &su).await, FP, "superseded");
        assert_eq!(row(&svu, &su).execution_metadata.as_ref(), Some(&e0));
        let mut c = connect_node(&e0_node.connector()).await.unwrap();
        let r = row(&svu, &su);
        let p = (svu.cache_root(), &[su.as_str(), "snapshot"][..]);
        eh(chk_rb(&mut c, &r, p).await.unwrap_err(), FP, "superseded");
    }
}

type Susp = (TempDir, Svc, String, SandboxRow, PathBuf, PathBuf, Pin);
fn mk_susp(bind: Option<&Ex>, ck: &Ex, md: Option<&Ex>, node: &Node, do_adopt: bool) -> Susp {
    let (t, sv, sid) = mk_svc(SandboxState::Suspended, bind, Some(node));
    let p0 = Pin::new();
    let (rt, sn) = seed_ckpt(&sv, &sid, p0, ck);
    if do_adopt {
        adopt(&sv, &sid, p0, &sn);
    }
    let r = row(&sv, &sid);
    if let Some(m) = md {
        seed_md(&rt, &r, m);
    }
    (t, sv, sid, r, rt, sn, p0)
}
fn sreq(id: &str, ck: Option<&str>, warm: bool) -> StartRequest {
    let mut q = StartRequest::default();
    (q.sandbox_id, q.checkpoint, q.from_warm) = (id.into(), ck.map(str::to_owned), warm);
    q
}
async fn start_susp(svc: &Svc, id: &str) -> St {
    let q = sreq(id, Some("suspend"), false);
    let a = act::IdentityFreeDirectActivationAuthority::LocalProducer;
    let f = svc.start_sandbox_with_upgrade_authority(q, false, a, StartAdmission::default());
    Box::pin(f).await.unwrap_err()
}
async fn warm(s: &Svc, id: &str) -> St {
    s.start_sandbox(sreq(id, None, true), false)
        .await
        .unwrap_err()
}
async fn rst(s: &Svc, q: &StartRequest, u: Option<&str>) -> St {
    let f = s.restore_suspended_for_test(q, u.map(str::to_owned), None);
    f.await.unwrap_err()
}

#[tokio::test]
async fn ordinary_restore_and_full_rollback_fences() {
    let (e0, e1) = environments();
    let (node, ..) = mk_node(&e0, &e1);
    let (_t, svc, s, _, root, snap, pin) = mk_susp(Some(&e0), &e1, Some(&e0), &node, true);
    wrun(&snap, &e1);
    eh(start_susp(&svc, &s).await, FP, "superseded");

    let _ = seed_ckpt(&svc, &s, pin, &e0);
    wrun(&snap, &e0);
    db::upsert_sandbox_execution_metadata(&svc.db.lock().unwrap(), &s, &e1).unwrap();
    seed_md(&root, &row(&svc, &s), &e1);
    eh(start_susp(&svc, &s).await, FP, "superseded");
    set(&svc, &s, "volume_encryption=1");
    eh(start_susp(&svc, &s).await, AB, PAST);

    let (_te, svce, se, _, _, snape, _) = mk_susp(Some(&e1), &e0, Some(&e1), &node, false);
    wrun(&snape, &e0);
    set(
        &svce,
        &se,
        "volume_encryption=1,current_local_artifact_id=NULL",
    );
    eh(start_susp(&svce, &se).await, AB, PAST);
    assert!(row(&svce, &se).current_local_artifact_id.is_some());

    let (_t2, svc2, s2, _, root2, _, _) = mk_susp(None, &e0, None, &node, true);
    set(&svc2, &s2, "execution_metadata_json='{not-json'");
    let row_u = row(&svc2, &s2);
    assert!(row_u.execution_metadata.is_none() && row_u.execution_metadata_undecodable);
    seed_md(&root2, &row_u, &e0);
    eh(start_susp(&svc2, &s2).await, FP, "execution undecodable");

    let (rb_node, rej, cc, rc) = mk_node(&e0, &e1);
    let (_trb, svrb, srb, rrb) = mk_rb_svc(&rb_node, &e1, false);
    for (sb, n, ex) in [(&srb, "f-e0-snap", &e0), (&srb, "f-e1-snap", &e1)] {
        seed_snap(&rrb, sb, n, ex);
    }
    seed_snap(&rrb, "other-sbx", "f-foreign", &e1);
    let rb = |n: &'static str| rb_call(&svrb, &srb, n, true);
    let rb_err = rb("f-e0-snap").await;
    eh(rb_err.clone(), FP, "superseded");
    eh(rb_err, FP, "auto_restart=false");
    eh(rb("f-foreign").await, FP, "another sandbox");
    assert_eq!((cc.load(SEQ), rc.load(SEQ)), (0, 0));
    let after = row(&svrb, &srb);
    assert!(after.state.is_unowned(SandboxState::Started));
    assert_eq!(after.execution_metadata.as_ref(), Some(&e1));
    assert!(fs::read(rrb.join("instance/rootfs.ext4")).unwrap() == b"live-e1-disk");
    assert!(!rrb.join("snapshot").exists());
    rej.store(true, SEQ);
    eh(rb("f-e1-snap").await, FP, "revoked");
    rej.store(false, SEQ);
    assert_eq!(cc.load(SEQ), 0);
    eh(rb("f-e1-snap").await, AB, STOP);
    assert_eq!(cc.load(SEQ), 1);
    let out = tempfile::tempdir().unwrap();
    let rbd = "rollback destination";
    for (enc, n, ex, auto, sym, c, msg) in [
        (true, "f-e0", &e0, true, false, AB, STOP),
        (true, "f-e1", &e1, true, false, AB, STOP),
        (false, "f-e0", &e0, false, false, AB, STOP),
        (false, "f-e1-snap", &e1, true, true, FP, rbd),
        (true, "f-e1-snap", &e1, true, true, FP, rbd),
    ] {
        let (_ti, svci, si, ri) = mk_rb_svc(&rb_node, &e1, enc);
        seed_snap(&ri, &si, n, ex);
        if sym {
            symlink(out.path(), ri.join("snapshot")).unwrap();
        }
        eh(rb_call(&svci, &si, n, auto).await, c, msg);
    }
    assert_eq!(cc.load(SEQ), 4);
}

#[tokio::test]
async fn warm_start_and_source_node_remote_recovery_fences() {
    let (e0, _) = environments();
    let cat = CompiledEnvironment::for_architecture(Arch::X86_64).unwrap();
    let mut reqs = cat[1..]
        .iter()
        .map(|c| c.definition().execution_requirements().unwrap());
    let e1_disk = reqs
        .find(|c| bind_disk_execution(Some(c), e0.clone()).is_ok())
        .unwrap();
    let (node, ..) = mk_node(&e0, &e1_disk);
    let mk_warm = |b: &Ex, n: &Node| {
        let (t, s, i) = mk_svc(SandboxState::Stopped, Some(b), Some(n));
        let r = s.cache_root().join(&i);
        let (sn, dk, p, rw) = (
            r.join("snapshot"),
            r.join("instance"),
            Pin::new(),
            row(&s, &i),
        );
        fs::create_dir_all(&sn).unwrap();
        fs::create_dir_all(&dk).unwrap();
        wf(&dk, "rootfs.ext4", b"disk");
        seed_md(&r, &rw, b);
        wf(&sn, "vmstate", b"vm");
        let dp = dk.to_string_lossy();
        let art = s.local_artifacts();
        art.publish_stopped(&i, rw.node_execution_id, p, &dp)
            .unwrap();
        (t, s, i, sn, p)
    };
    let (_t, svc, id, snap, dpin) = mk_warm(&e1_disk, &node);
    wrun(&snap, &e0);
    eh(warm(&svc, &id).await, FP, "memory is missing");
    assert_eq!(row(&svc, &id).current_local_artifact_id, Some(dpin));
    wf(&snap, "memory", &[0u8; 64]);
    assert_eq!(warm(&svc, &id).await.code(), FP);
    let r = row(&svc, &id);
    assert!(r.state.is_unowned(SandboxState::Stopped) && r.current_local_artifact_id == Some(dpin));
    wrun(&snap, &e1_disk);
    wmeta(&snap, &id, &e1_disk, Some(Pin::new()));
    eh(warm(&svc, &id).await, AB, PAST);
    assert!(!row(&svc, &id).state.is_unowned(SandboxState::Stopped));

    let this_node = test_node_id().to_string();
    let mk_sreq = |sid: &str| {
        let mut q = sreq(sid, Some("suspend"), false);
        q.suspend_restore_source_node = Some(this_node.clone());
        q.suspend_restore_storage_uri = Some(URI.into());
        q
    };

    let (_tu, svcu, uid, _, _, usnap, up0) = mk_susp(Some(&e0), &e0, Some(&e0), &node, false);
    let ureq = mk_sreq(&uid);
    wmeta(&usnap, "other-sbx", &e0, Some(up0));
    eh(rst(&svcu, &ureq, None).await, FP, "another sandbox");
    assert!(row(&svcu, &uid).current_local_artifact_id.is_none());
    wmeta(&usnap, &uid, &e0, Some(up0));
    eh(rst(&svcu, &ureq, None).await, AB, PAST);
    assert_eq!(row(&svcu, &uid).current_local_artifact_id, Some(up0));
    let uc = svcu.cache_root();
    ckpt_meta(&row(&svcu, &uid), uc).await.unwrap();

    let (_tc2, svcc2, cid2, _, croot2, csnap2, cp0) =
        mk_susp(Some(&e0), &e0, Some(&e0), &node, true);
    let db2 = svcc2.db_conn().unwrap();
    let app = |o| assert!(matches!(o, db::StateWriteOutcome::Applied { .. }));
    app(db::stop_suspended_for_auto_lifecycle(&db2, &cid2).unwrap());
    app(db::restage_for_warm_start(&db2, &cid2).unwrap());
    let (other_sbx, other_pin) = (SandboxId::new().to_string(), Pin::new());
    db::fixture::insert_test_sandbox(&db2, &other_sbx, SandboxState::Suspended);
    drop(db2);
    assert!(row(&svcc2, &cid2).current_local_artifact_id.is_none());
    adopt(&svcc2, &other_sbx, other_pin, &croot2.join("other-path"));
    wmeta(&csnap2, &cid2, &e0, Some(other_pin));
    let q2 = mk_sreq(&cid2);
    eh(rst(&svcc2, &q2, None).await, FP, "owned by another entry");
    wmeta(&csnap2, &cid2, &e0, Some(cp0));
    eh(rst(&svcc2, &q2, None).await, AB, PAST);
    assert!(row(&svcc2, &cid2).current_local_artifact_id.is_none());
    let c2 = svcc2.cache_root();
    ckpt_meta(&row(&svcc2, &cid2), c2).await.unwrap();

    let (_tr, svcr, sid, rrow, rroot, rsnap, p0) =
        mk_susp(Some(&e1_disk), &e0, Some(&e0), &node, true);
    let sreq = mk_sreq(&sid);
    eh(rst(&svcr, &sreq, None).await, FP, "superseded");
    fs::remove_file(rsnap.join("vmstate")).unwrap();
    eh(warm(&svcr, &sid).await, FP, "pinned suspend checkpoint");
    assert!(rsnap.join("snapshot.json").exists());
    wf(&rsnap, "vmstate", b"vm");

    let mut gp = e0.guest();
    gp.architecture = [Arch::Aarch64, Arch::X86_64][(gp.architecture != Arch::X86_64) as usize];
    let bad = Ex::new(e0.runtime().clone(), gp, e0.state_format().cloned(), vec![]).unwrap();
    wmeta(&rsnap, &sid, &bad, Some(p0));
    eh(rst(&svcr, &sreq, Some(URI)).await, FP, "runtime or guest");

    // Remote-staged restore keeps main's runtime.json-first behavior so an existing E1
    // runtime.json is retained rather than overwritten with unbound E0.
    assert!(rroot.join("instance/rootfs.ext4").exists());
    let mk_prep = |d: &Path, p, meta| RestorePrepared {
        snapshot_dir: d.to_path_buf(),
        storage_uri: URI.into(),
        local_artifact_id: Some(p),
        artifact_kind: Some(ArtifactKind::Full),
        meta,
    };
    let put_scope = |s: &Svc, rw: &SandboxRow, r: &Path| {
        let tid = TransferScopeId::new();
        let sc = RestoreTransferScopeRow {
            transfer_scope_id: tid,
            execution_generation: None,
            activation_attempt_id: None,
            staging_dir: r.join("stage").to_string_lossy().into_owned(),
        };
        assert!(db::begin_in_place_restore(&s.db_conn().unwrap(), rw, None, &sc).unwrap());
        tid
    };
    wrun(&rsnap, &e1_disk);
    let (u_e0, p_rem) = (unb(&e0), Pin::new());
    let meta = fmeta(&sid, Some(&u_e0), Some(p_rem));
    wj(&rsnap, "snapshot.json", &meta);
    let scope_id = put_scope(&svcr, &rrow, &rroot);
    let prep = mk_prep(&rsnap, p_rem, meta);
    fin_rst(&svcr, &rrow, scope_id, None, prep).await.unwrap();
    let rr = row(&svcr, &sid);
    assert!(!svcr.checkpoint_replacement_pending(&sid).unwrap());
    assert!(
        rr.current_local_artifact_id == Some(p_rem)
            && rr.execution_metadata.as_ref() == Some(&e1_disk)
    );
    eh(rst(&svcr, &sreq, None).await, FP, "superseded");
    eh(rst(&svcr, &sreq, Some(URI)).await, FP, "superseded");
    assert_eq!(row(&svcr, &sid).execution_metadata.as_ref(), Some(&e1_disk));
    // A compatible remote-staged unbound producer is admitted and retains the saved binding.
    let u_e1 = unb(&e1_disk);
    let mut meta_ok = fmeta(&sid, Some(&u_e1), Some(p_rem));
    meta_ok.local_artifact_id = Some(p_rem);
    wj(&rsnap, "snapshot.json", &meta_ok);
    eh(rst(&svcr, &sreq, Some(URI)).await, AB, PAST);
    assert_eq!(row(&svcr, &sid).execution_metadata.as_ref(), Some(&e1_disk));

    // Counter-based resolver (Ok on 1st call, Unavailable on 2nd) for warm restage and pin adoption.
    let (cnt, f1) = (Counter::default(), Arc::new(AtomicBool::new(false)));
    let (d0, e0c) = (cat[0].definition().clone(), e0.clone());
    let (c2, f1c) = (cnt.clone(), f1.clone());
    let nm1 = base_nm()
        .unary("ResolveExecutionEnvironment", move |_: ResolveReq| {
            if f1c.load(SEQ) || c2.fetch_add(1, SEQ) > 0 {
                Err(St::unavailable("transient-resolve"))
            } else {
                Ok(rresp(&d0, &e0c, Sel::Restore))
            }
        })
        .serve();
    let (_tw, svw, wid, wsnap, wdpin) = mk_warm(&e0, &nm1);
    wf(&wsnap, "memory", &[0u8; 64]);
    wrun(&wsnap, &u_e0);
    wmeta(&wsnap, &wid, &u_e0, None);
    let arm = |fail| {
        f1.store(fail, SEQ);
        cnt.store(0, SEQ);
    };
    arm(true);
    assert_eq!(warm(&svw, &wid).await.code(), UN);
    let wr0 = row(&svw, &wid);
    assert!(
        wr0.state.is_unowned(SandboxState::Stopped) && wr0.current_local_artifact_id == Some(wdpin)
    );
    arm(false);
    eh(warm(&svw, &wid).await, AB, PAST);
    assert!(cnt.load(SEQ) == 1 && !row(&svw, &wid).state.is_unowned(SandboxState::Stopped));

    let (_ta, sva, aid, _, _, asnap, apin) = mk_susp(Some(&e0), &u_e0, Some(&e0), &nm1, false);
    wmeta(&asnap, &aid, &u_e0, Some(apin));
    let areq = mk_sreq(&aid);
    arm(true);
    assert_eq!(rst(&sva, &areq, None).await.code(), UN);
    assert!(row(&sva, &aid).current_local_artifact_id.is_none());
    arm(false);
    eh(rst(&sva, &areq, None).await, AB, PAST);
    assert!(cnt.load(SEQ) == 1 && row(&sva, &aid).current_local_artifact_id == Some(apin));

    // Unbound legacy row with no disk metadata.json stays unbound across finish_in_place_restore.
    let legacy = Ex::initial_firecracker(e0.guest().architecture, vec![]);
    for bind in [None, Some(&legacy)] {
        let (_tc, svcc, cid, crow, croot, csnap, _) = mk_susp(bind, &e0, None, &node, true);
        let (pl, sid_l) = (Pin::new(), put_scope(&svcc, &crow, &croot));
        let ml = fmeta(&cid, Some(&e0), Some(pl));
        wj(&csnap, "snapshot.json", &ml);
        fin_rst(&svcc, &crow, sid_l, None, mk_prep(&csnap, pl, ml))
            .await
            .unwrap();
        assert_eq!(row(&svcc, &cid).execution_metadata.as_ref(), bind);
        eh(rst(&svcc, &mk_sreq(&cid), Some(URI)).await, AB, PAST);
    }
    let (_tn, svcn, nid, ..) = mk_susp(None, &e0, None, &node, true);
    eh(start_susp(&svcn, &nid).await, AB, PAST);
}

#[tokio::test]
async fn mixed_version_fallback_and_current_node_refusal() {
    let (e0, e1) = environments();
    let (same_prod, other_prod) = (unb(&e0), unb(&e1));
    // Older nodes that do not expose ResolveExecutionEnvironment (Unimplemented) or return a
    // legacy/unsupported empty selection (accepted_selection == 0 -> Ok(None)) remain admitted
    // only for identical-runtime unbound producers under a bound saved environment.
    let (mode, allocs) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let (m, al) = (mode.clone(), allocs.clone());
    let node = base_nm()
        .unary(
            "ResolveExecutionEnvironment",
            move |_: ResolveReq| match m.load(SEQ) {
                0 => Err(St::unimplemented("old node")),
                1 => Ok(ResolveResp::default()),
                2 => Err(St::not_found("unknown")),
                3 => Err(St::failed_precondition("revoked")),
                4 => Err(St::unavailable("transient")),
                _ => Err(St::deadline_exceeded("timeout")),
            },
        )
        .unary("Allocate", move |_: np::AllocateRequest| {
            al.fetch_add(1, SEQ);
            Err::<np::AllocateResponse, _>(St::aborted(PAST))
        })
        .serve();
    let (_t, svc, id, _, _, sn, pin) = mk_susp(Some(&e0), &same_prod, Some(&e0), &node, true);
    wrun(&sn, &same_prod);
    let r = row(&svc, &id);
    let mut cl = connect_node(&node.connector()).await.unwrap();
    for allow in [0, 1] {
        mode.store(allow, SEQ);
        ref_exec(&mut cl, &r, &same_prod, None).await.unwrap();
        eh(
            ref_exec(&mut cl, &r, &other_prod, None).await.unwrap_err(),
            FP,
            "superseded",
        );
    }
    // Current nodes returning NotFound/FailedPrecondition refuse; transient errors propagate retryably.
    for deny in [2, 3] {
        mode.store(deny, SEQ);
        eh(
            ref_exec(&mut cl, &r, &same_prod, None).await.unwrap_err(),
            FP,
            "superseded",
        );
    }
    for (tr, code) in [(4, UN), (5, tonic::Code::DeadlineExceeded)] {
        mode.store(tr, SEQ);
        assert_eq!(start_susp(&svc, &id).await.code(), code);
        let cur = row(&svc, &id);
        assert!(cur.state.is_unowned(SandboxState::Suspended) && allocs.load(SEQ) == 0);
        assert!(
            cur.execution_metadata.as_ref() == Some(&e0)
                && cur.current_local_artifact_id == Some(pin)
        );
    }
    mode.store(0, SEQ);
    eh(start_susp(&svc, &id).await, AB, PAST);
    assert_eq!(allocs.load(SEQ), 1);
}

fn write_replica_provenance(dir: &Path, sid: SandboxId, base_uri: &str) {
    let (base_path, query) = base_uri
        .split_once('?')
        .expect("base_uri must include query");
    for (local_name, art) in [
        ("snapshot.json", Art::Metadata),
        ("vmstate", Art::VmState),
        ("memory", Art::Memory),
    ] {
        let len = fs::metadata(dir.join(local_name)).unwrap().len();
        let prov = verified_replica_provenance_path(local_name);
        let pname = prov.file_name().unwrap().to_str().unwrap();
        let val = serde_json::json!({
            "version": VERIFIED_REPLICA_PROVENANCE_VERSION,
            "raw": false,
            "snapshot_artifact": art,
            "subject_id": SubjectId::Sandbox(sid).to_string(),
            "object_size": len,
            "local_size": len,
            "s3_uri": format!("{base_path}/{}?{query}", art.file_name()),
        });
        wj(dir, pname, &val);
    }
}

async fn verified_start(
    svc: &Svc,
    id: &str,
    uri: Option<&str>,
    source_node: Option<&str>,
    target: EnvironmentReference,
    pin: Pin,
) -> St {
    let mut req = sreq(id, Some("suspend"), false);
    req.suspend_restore_storage_uri = uri.map(ToOwned::to_owned);
    req.suspend_restore_source_node = source_node.map(ToOwned::to_owned);
    Box::pin(svc.start_sandbox_with_upgrade_authority(
        req,
        false,
        act::IdentityFreeDirectActivationAuthority::LocalProducer,
        StartAdmission {
            verified_target_checkpoint: Some((target, pin)),
            ..Default::default()
        },
    ))
    .await
    .unwrap_err()
}

#[tokio::test]
async fn verified_replica_provenance_and_local_codec_fifo_safety() {
    let (e0, e1) = environments();
    let e1e = e1.environment();
    let (root, rsid, aid) = (tempfile::tempdir().unwrap(), SandboxId::new(), Pin::new());
    let rdir = root.path().join(rsid.to_string()).join("snapshot");
    fs::create_dir_all(&rdir).unwrap();
    let rm = fmeta(&rsid.to_string(), Some(&e1), Some(aid));
    wrun(&rdir, &e0);
    wj(&rdir, "snapshot.json", &rm);
    wf(&rdir, "vmstate", b"v");
    wf(&rdir, "memory", b"m");
    let base_uri = format!("s3://bucket/suspend_snapshots/{rsid}?region=us-east-1");
    write_replica_provenance(&rdir, rsid, &base_uri);

    let mut rr = row_of(Some(&e1));
    (
        rr.id,
        rr.current_local_artifact_id,
        rr.current_local_artifact_origin,
    ) = (rsid.to_string(), Some(aid), Some(ArtifactOrigin::Suspend));
    let rp = [rr.id.as_str(), "snapshot"];
    let opts = Opts::for_suspend_sandbox(&rr, false);
    assert_eq!(
        read_ckpt_with_opts(root.path(), &rp, &opts, false)
            .unwrap()
            .0
            .into_execution()
            .environment(),
        e1e
    );
    let upg = ckpt_meta(&rr, root.path()).await.unwrap();
    assert_eq!(upg.into_execution().environment(), e1e);
    let st = inspect_verified_local_checkpoint(root.path(), &rr, aid)
        .await
        .unwrap();
    assert!(st.matches_row_shape && st.has_remote_provenance);
    assert_eq!(
        st.verified_remote_source,
        pplx_space_artifact_model::ExactStorageUri::parse(&base_uri).ok()
    );
    let wrong_uri = format!("s3://bucket/suspend_snapshots/{rsid}/other?region=us-east-1");
    assert_ne!(
        st.verified_remote_source,
        pplx_space_artifact_model::ExactStorageUri::parse(&wrong_uri).ok()
    );

    // A FIFO `snapshot.json` must not block the async worker during codec lookup.
    let (_t, svc, id) = mk_svc(SandboxState::Stopped, Some(&e1), None);
    let snap = svc.cache_root().join(&id).join("snapshot");
    fs::create_dir_all(&snap).unwrap();
    nix::unistd::mkfifo(&snap.join("snapshot.json"), nix::sys::stat::Mode::S_IRWXU).unwrap();
    let codec = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        read_local_sidecar_codec(svc.cache_root(), &id),
    )
    .await
    .expect("codec lookup must not block on FIFO");
    assert_eq!(codec, crate::metrics::snapshot::CODEC_FULL);
}

#[tokio::test]
async fn already_on_target_restore_fence_directional_and_pin_contracts() {
    let cat = CompiledEnvironment::cached_for_architecture(Arch::X86_64).unwrap();
    let (e0_entry, e1_entry) = cat
        .iter()
        .find_map(|f| {
            f.upgrade_targets().iter().find_map(|t| {
                let to = cat.iter().find(|e| e.definition().reference() == *t)?;
                (f.runtime_ordering_key() < to.runtime_ordering_key()).then_some((f, to))
            })
        })
        .expect("compiled catalog must contain a forward certified upgrade edge");
    let (e0, e1) = (
        e0_entry.definition().execution_requirements().unwrap(),
        e1_entry.definition().execution_requirements().unwrap(),
    );
    let (e0_ref, e1_ref) = (e0.environment().unwrap(), e1.environment().unwrap());
    let (d0, e0_2, d1, e1_2) = (
        e0_entry.definition().clone(),
        e0.clone(),
        e1_entry.definition().clone(),
        e1.clone(),
    );
    let e0_s = e0_ref.to_string();
    let node = base_nm()
        .unary("ResolveExecutionEnvironment", move |req: ResolveReq| {
            let (d, e) = if req_env(&req) == Some(e0_s.as_str()) {
                (&d0, &e0_2)
            } else {
                (&d1, &e1_2)
            };
            Ok(rresp(d, e, Sel::Restore))
        })
        .serve();
    let (_t, svc, s, mut r, root, snap, pin) = mk_susp(Some(&e0), &e1, Some(&e0), &node, false);
    wrun(&snap, &e1);
    r.current_local_artifact_id = Some(pin);
    let md = fs::read(root.join("metadata.json")).unwrap();

    async fn launch(
        svc: &Svc,
        sbx: &SandboxRow,
        vtc: Option<(EnvironmentReference, Pin)>,
        remote_staged: bool,
    ) -> St {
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
                remote_snapshot_staged: remote_staged,
                verified_target_checkpoint: vtc,
                ..Default::default()
            },
            expected_node_execution: None,
        })
        .await
        .unwrap_err()
    }

    eh(launch(&svc, &r, None, false).await, FP, "superseded");
    eh(
        launch(&svc, &r, Some((e1_ref, Pin::new())), false).await,
        FP,
        "does not match the checkpoint it pins",
    );
    let mut r_wrong_pin = r.clone();
    r_wrong_pin.current_local_artifact_id = Some(Pin::new());
    eh(
        launch(&svc, &r_wrong_pin, Some((e1_ref, pin)), false).await,
        FP,
        "artifact pin",
    );
    eh(launch(&svc, &r, Some((e1_ref, pin)), false).await, AB, PAST);

    // Same environment reference with a differing pinned kernel digest must still be refused.
    let mut comps = e1.components().to_vec();
    comps[0].digest = Some(format!("sha256:{}", "c".repeat(64)).parse().unwrap());
    let custom_e1 = Ex::new(
        e1.runtime().clone(),
        e1.guest(),
        e1.state_format().cloned(),
        comps,
    )
    .unwrap()
    .with_environment(e1_ref);
    let mut r_custom_e1 = r.clone();
    r_custom_e1.execution_metadata = Some(custom_e1.clone());
    seed_md(&root, &r_custom_e1, &custom_e1);
    assert!(matches!(
        super::super::residual_saved_binding_admits_target_checkpoint(&r_custom_e1, e1_ref, &e1),
        Err(Refusal::FinalOn(..))
    ));
    eh(
        launch(&svc, &r_custom_e1, Some((e1_ref, pin)), false).await,
        FP,
        "incompatible execution components",
    );
    wf(&root, "metadata.json", &md);

    // Reverse downgrade (`saved = E1`, pinned `E0` checkpoint, `target = E0`) must be refused.
    let _ = seed_ckpt(&svc, &s, pin, &e0);
    wrun(&snap, &e0);
    let mut r_e1 = r.clone();
    r_e1.execution_metadata = Some(e1.clone());
    assert!(matches!(
        super::super::residual_saved_binding_admits_target_checkpoint(&r_e1, e0_ref, &e0),
        Err(Refusal::FinalOn(..))
    ));
    eh(
        launch(&svc, &r_e1, Some((e0_ref, pin)), false).await,
        FP,
        "certified upgrade edge",
    );
    eh(launch(&svc, &r_e1, None, false).await, FP, "superseded");

    // Unparseable saved execution metadata is refused on both `verified_target_checkpoint`
    // and ordinary checkpoint checks once `execution_metadata_undecodable` is flagged.
    let (_t2, svc2, _s2, mut r_u, root2, _, pin2) = mk_susp(None, &e0, None, &node, false);
    r_u.current_local_artifact_id = Some(pin2);
    r_u.execution_metadata_undecodable = true;
    seed_md(&root2, &r_u, &e0);
    eh(
        launch(&svc2, &r_u, Some((e0_ref, pin2)), false).await,
        FP,
        "execution undecodable",
    );
    eh(
        launch(&svc2, &r_u, None, false).await,
        FP,
        "execution undecodable",
    );
    eh(
        launch(&svc2, &r_u, None, true).await,
        FP,
        "execution undecodable",
    );
}

#[tokio::test]
async fn remote_staged_superseded_restore_refuses_before_persisting_and_keeps_binding() {
    let (e0, e1) = environments();
    let cat = CompiledEnvironment::cached_for_architecture(e0.guest().architecture).unwrap();
    let (d0, d1) = (cat[0].definition().clone(), cat[1].definition().clone());
    let (s0, s1) = (
        e0.environment().unwrap().to_string(),
        e1.environment().unwrap().to_string(),
    );
    let allocs = Counter::default();
    let al = allocs.clone();
    let (e0c, e1c) = (e0.clone(), e1.clone());
    let node = base_nm()
        .unary(
            "ResolveExecutionEnvironment",
            move |req: ResolveReq| match req_env(&req) {
                Some(e) if e == s0 => Ok(rresp(&d0, &e0c, Sel::Restore)),
                Some(e) if e == s1 => Ok(rresp(&d1, &e1c, Sel::Restore)),
                _ => Err(St::failed_precondition("revoked")),
            },
        )
        .unary("Allocate", move |_: np::AllocateRequest| {
            al.fetch_add(1, SEQ);
            Err::<np::AllocateResponse, _>(St::aborted(PAST))
        })
        .serve();

    // Both a bound older producer (E0) and an unbound older producer (unb(E0)) staged
    // remotely onto a sandbox with saved binding E1 must refuse before Allocate and
    // before persisting consumer metadata, leaving the saved binding unchanged.
    for prod in [e0.clone(), unb(&e0)] {
        let (_t, svc, id, _, _, snap, pin) = mk_susp(Some(&e1), &prod, Some(&e1), &node, true);
        wrun(&snap, &prod);
        let q = sreq(&id, Some("suspend"), false);
        eh(rst(&svc, &q, Some(URI)).await, FP, "superseded");
        let after = row(&svc, &id);
        assert!(after.state.is_unowned(SandboxState::Suspended));
        assert_eq!(after.current_local_artifact_id, Some(pin));
        assert_eq!(after.execution_metadata.as_ref(), Some(&e1));
        assert_eq!(allocs.load(SEQ), 0);
    }

    // A compatible remote-staged unbound E1 producer passes to Allocate and keeps E1.
    let u_e1 = unb(&e1);
    let (_t, svc, id, _, _, snap, _) = mk_susp(Some(&e1), &u_e1, Some(&e1), &node, true);
    wrun(&snap, &u_e1);
    let q = sreq(&id, Some("suspend"), false);
    eh(rst(&svc, &q, Some(URI)).await, AB, PAST);
    assert_eq!(allocs.load(SEQ), 1);
    assert_eq!(row(&svc, &id).execution_metadata.as_ref(), Some(&e1));
}

#[tokio::test]
async fn verified_target_checkpoint_refuses_remote_staging_and_enforces_uri_identity() {
    let (_e0, e1_exec) = environments();
    let e1_ref = e1_exec.environment().unwrap();
    let (_tmp, svc, s) = mk_svc(SandboxState::Suspended, None, None);
    let sid: SandboxId = s.parse().unwrap();
    let pin = Pin::new();
    let (root, snap) = seed_ckpt(&svc, &s, pin, &e1_exec);
    let orig = fs::read(snap.join("snapshot.json")).unwrap();
    adopt(&svc, &s, pin, &snap);
    let r = row(&svc, &s);
    assert_eq!(r.current_local_artifact_id, Some(pin));
    seed_md(&root, &r, &e1_exec);
    let ruri = format!("s3://space-test/suspend_snapshots/{s}/staged?region=us-east-1");
    let other_uri = format!("s3://space-test/suspend_snapshots/{s}/other?region=us-east-1");
    let (tm, ok) = ("cannot connect to node-manager", tonic::Code::Internal);
    let assert_untouched = || {
        assert_eq!(fs::read(snap.join("snapshot.json")).unwrap(), orig);
        let after = row(&svc, &s);
        assert!(
            after.current_local_artifact_id == Some(pin)
                && after.state.is_unowned(SandboxState::Suspended)
        );
    };

    // Without verified replica provenance, local-only start succeeds, whereas
    // any explicit remote storage URI MUST be refused rather than silently
    // substituting the local checkpoint.
    eh(
        verified_start(&svc, &s, None, None, e1_ref, pin).await,
        ok,
        tm,
    );
    assert_untouched();
    for src in [Some("other-node"), None] {
        eh(
            verified_start(&svc, &s, Some(&ruri), src, e1_ref, pin).await,
            FP,
            "verified remote replica provenance",
        );
        assert_untouched();
    }

    // With verified replica provenance for `ruri`, `ruri` is admitted, while
    // a different URI or wrong pin is still refused before touching disk/pin.
    write_replica_provenance(&snap, sid, &ruri);
    for src in [Some("other-node"), None] {
        eh(
            verified_start(&svc, &s, Some(&ruri), src, e1_ref, pin).await,
            ok,
            tm,
        );
        assert_untouched();
        eh2(
            verified_start(&svc, &s, Some(&other_uri), src, e1_ref, pin).await,
            FP,
            "verified remote replica provenance",
            "verify the backup URI",
        );
        assert_untouched();
        eh2(
            verified_start(&svc, &s, Some(&ruri), src, e1_ref, Pin::new()).await,
            FP,
            "local artifact pin drifted",
            "re-evaluate",
        );
        assert_untouched();
    }

    // Missing plaintext rootfs or vmstate (even with encrypted files in instance/) refuses.
    fs::remove_file(root.join("instance/rootfs.ext4")).unwrap();
    for (u, src) in [(Some(ruri.as_str()), Some("other-node")), (None, None)] {
        eh2(
            verified_start(&svc, &s, u, src, e1_ref, pin).await,
            FP,
            "local plaintext rootfs unusable",
            "intact backup instead of cold-starting",
        );
        assert_untouched();
    }
    wf(&root.join("instance"), "rootfs.ext4", b"x");
    fs::remove_file(snap.join("vmstate")).unwrap();
    for a in crate::snapshot_upload::encrypted_vm_artifacts() {
        wf(&root.join("instance"), a.local_name, b"luks");
    }
    for (u, src, cause, step) in [
        (
            Some(ruri.as_str()),
            Some("other-node"),
            "verified remote replica provenance",
            "verify the backup URI",
        ),
        (
            None,
            None,
            "local suspend checkpoint files",
            "confirmed backup",
        ),
    ] {
        eh2(
            verified_start(&svc, &s, u, src, e1_ref, pin).await,
            FP,
            cause,
            step,
        );
        assert_untouched();
    }

    // Absent sandbox refuses without inserting a row.
    let absent = SandboxId::new().to_string();
    eh(
        verified_start(&svc, &absent, Some(&ruri), Some("other-node"), e1_ref, pin).await,
        FP,
        "decided target",
    );
    assert!(matches!(svc.lookup_sandbox(&absent), Err(st) if st.code() == tonic::Code::NotFound));
}

#[tokio::test]
async fn retried_remote_direct_wake_and_pre_allocate_failure_does_not_strand() {
    let cat = CompiledEnvironment::cached_for_architecture(Arch::X86_64).unwrap();
    let e1_entry = cat
        .iter()
        .rfind(|e| {
            e.definition()
                .execution_requirements()
                .ok()
                .is_some_and(|x| x.runtime().kind == RuntimeKind::Firecracker)
        })
        .expect("catalog must have a Firecracker environment");
    let e1_exec = e1_entry.definition().execution_requirements().unwrap();
    let e1_ref = e1_exec.environment().unwrap();
    let (e1_def, e1_exec2) = (e1_entry.definition().clone(), e1_exec.clone());

    let fail_allocate = Arc::new(AtomicBool::new(true));
    let fa = Arc::clone(&fail_allocate);
    let node = base_nm()
        .unary("ResolveExecutionEnvironment", move |_: ResolveReq| {
            Ok(rresp(&e1_def, &e1_exec2, Sel::Restore))
        })
        .unary("Allocate", move |_: np::AllocateRequest| {
            if fa.load(SEQ) {
                Err(St::resource_exhausted("sentinel-no-slot"))
            } else {
                Ok(np::AllocateResponse {
                    sandbox_uid: 10001,
                    ..Default::default()
                })
            }
        })
        .unary("PrepareSandbox", |_: np::PrepareSandboxRequest| {
            Err::<np::PrepareSandboxResponse, _>(St::aborted("sentinel-prepare-failed"))
        })
        .unary("Release", |_: np::ReleaseRequest| {
            Ok(np::ReleaseResponse {})
        })
        .unary("CleanupSandbox", |_: np::CleanupSandboxRequest| {
            Ok(np::CleanupSandboxResponse::default())
        })
        .serve();

    let (_tmp, svc, s) = mk_svc(SandboxState::Restoring, None, Some(&node));
    let sid: SandboxId = s.parse().unwrap();
    let pin = Pin::new();
    let (root, snap) = seed_ckpt(&svc, &s, pin, &e1_exec);
    let orig = fs::read(snap.join("snapshot.json")).unwrap();
    db::publish_restored_suspended_artifact(
        &svc.db.lock().unwrap(),
        &s,
        pin,
        &snap.to_string_lossy(),
    )
    .unwrap();
    let ruri = format!("s3://space-test/suspend_snapshots/{s}/staged?region=us-east-1");
    let other_uri = format!("s3://space-test/suspend_snapshots/{s}/different?region=us-east-1");
    write_replica_provenance(&snap, sid, &ruri);
    let r = row(&svc, &s);
    assert!(
        r.state.is_unowned(SandboxState::Suspended)
            && r.current_local_artifact_id == Some(pin)
            && r.execution_metadata.is_none()
    );
    seed_md(&root, &r, &e1_exec);

    let this_node = test_node_id().to_string();
    let other_node = format!("other-node-{}", uuid::Uuid::now_v7());
    let op_id = crate::db::RuntimeUpgradeOperationId::from_uuid(uuid::Uuid::now_v7()).to_string();
    let mut stage_req = sreq(&s, Some("suspend"), false);
    stage_req.suspend_restore_storage_uri = Some(ruri.clone());
    stage_req.suspend_restore_source_node = Some(other_node.clone());
    Box::pin(svc.stage_missing_checkpoint(stage_req))
        .await
        .unwrap();

    let next_gen = std::sync::atomic::AtomicU64::new(1);
    let wake_err = |uri: &str, src: Option<&str>, cp: Option<Pin>| {
        let g = next_gen.fetch_add(1, SEQ);
        let req = internal_request(crate::proto::WakeRequest {
            sandbox_id: s.clone(),
            blocking: true,
            start_context: Some(crate::proto::WakeStartContext {
                route_identity: Some(crate::proto::SpaceApiRouteIdentity {
                    sandbox_id: Some(s.clone()),
                    route_generation: Some(g),
                    current_node_id: Some(this_node.clone()),
                    substrate_kind: crate::proto::SandboxSubstrateKind::Direct as i32,
                    execution_generation: Some(g as i64),
                    ..Default::default()
                }),
                suspend_restore_storage_uri: Some(uri.to_owned()),
                suspend_restore_source_node: src.map(ToOwned::to_owned),
                ..Default::default()
            }),
            runtime_upgrade: Some(crate::proto::WakeRuntimeUpgrade {
                operation_id: op_id.clone(),
                target_environment: e1_ref.to_string(),
                authorization: Some(crate::proto::RuntimeUpgradeAuthorization {
                    authorization_id: "auth-1".into(),
                    reason: "test".into(),
                    memory_loss: true,
                }),
                checkpoint_local_artifact_id: cp.map(|id| id.to_string()),
            }),
            ..Default::default()
        });
        let (svc, s, snap, orig) = (&svc, &s, &snap, &orig);
        async move {
            let err = Box::pin(svc.wake(req)).await.unwrap_err();
            assert_eq!(fs::read(snap.join("snapshot.json")).unwrap(), *orig);
            assert_eq!(row(svc, s).current_local_artifact_id, Some(pin));
            err
        }
    };

    // Wrong URI or wrong/missing pin is refused before reaching Allocate.
    eh(
        wake_err(&other_uri, Some(&other_node), Some(pin)).await,
        FP,
        "decided target",
    );
    for wp in [Some(Pin::new()), None] {
        assert_eq!(wake_err(&ruri, Some(&other_node), wp).await.code(), FP);
    }

    async fn wait_suspended(svc: &Svc, id: &str) -> SandboxRow {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let r = row(svc, id);
                if r.state.is_unowned(SandboxState::Suspended) {
                    return r;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("activation cleanup must return sandbox to Suspended")
    }

    // Pre-Prepare Allocate failure leaves `execution_metadata` NULL so the
    // subsequent identical remote Wake is NOT falsely stranded as disk-consumed.
    for src in [Some(other_node.as_str()), None] {
        eh(
            wake_err(&ruri, src, Some(pin)).await,
            tonic::Code::ResourceExhausted,
            "sentinel-no-slot",
        );
        let after_alloc = wait_suspended(&svc, &s).await;
        assert!(
            after_alloc.execution_metadata.is_none(),
            "Allocate failure must not commit execution_metadata or strand retries: {:?}",
            after_alloc.execution_metadata,
        );
    }
    crate::db::test_fixtures::other_release::failure_reason(
        &svc.db.lock().unwrap(),
        &s,
        "cross-node restore artifact staging failed: transient s3 error",
    );
    eh(
        wake_err(&ruri, Some(&other_node), Some(pin)).await,
        tonic::Code::ResourceExhausted,
        "sentinel-no-slot",
    );
    let _ = wait_suspended(&svc, &s).await;

    // Once Allocate succeeds and execution reaches PrepareSandbox, the consumer
    // is committed right before Prepare; a Prepare failure leaves `execution_metadata`
    // populated so ANY retry against this remotely staged checkpoint refuses reuse
    // (including retries that omit the storage URI or source node, keyed by durable
    // `.volmgr-replica.json` provenance rather than caller hints).
    fail_allocate.store(false, SEQ);
    eh(
        wake_err(&ruri, Some(&other_node), Some(pin)).await,
        tonic::Code::Internal,
        "sentinel-prepare-failed",
    );
    let after_prepare = wait_suspended(&svc, &s).await;
    assert!(
        after_prepare.current_local_artifact_id == Some(pin)
            && after_prepare.execution_metadata.is_some(),
        "Prepare failure must retain committed execution_metadata"
    );
    for src in [Some(other_node.as_str()), None] {
        eh(
            wake_err(&ruri, src, Some(pin)).await,
            FP,
            "prior activation attempt",
        );
    }
    eh2(
        verified_start(&svc, &s, None, None, e1_ref, pin).await,
        FP,
        "prior activation attempt",
        "do not delete local state",
    );
    // Partial provenance loss (deleting `.snapshot.json.volmgr-replica.json` while
    // payload markers remain) must still classify the checkpoint as remote-staged
    // and refuse reuse on no-hints retries and mismatched fallback URIs.
    let snap_marker =
        pplx_space_volmgr_client::verified_replica_provenance_path(snap.join("snapshot.json"));
    fs::remove_file(&snap_marker).unwrap();
    eh(
        verified_start(&svc, &s, None, None, e1_ref, pin).await,
        FP,
        "prior activation attempt",
    );
    assert_eq!(row(&svc, &s).current_local_artifact_id, Some(pin));
}

#[tokio::test]
async fn verified_target_source_local_downgrade_shape_and_early_undecodable_fences() {
    let (e0, e1) = environments();
    let e1_ref = e1.environment().unwrap();
    let cat = CompiledEnvironment::cached_for_architecture(Arch::X86_64).unwrap();
    let e1_def = cat
        .iter()
        .find(|e| e.definition().reference() == e1_ref)
        .unwrap()
        .definition()
        .clone();
    // Synthesize a distinct consumer environment with the SAME state format and
    // boot artifacts as `e1` (so `select_restore_with_client` accepts it) but a
    // different EnvironmentReference, ensuring `start_from_checkpoint`'s own
    // `requested_execution.environment() == Some(target)` guard is exercised.
    let mut alt_spec = e1_def.descriptor().spec().clone();
    let RuntimeBinding::ManagedRelease(rel) = &mut alt_spec.runtime;
    rel.digest = format!("sha256:{}", "d".repeat(64)).parse().unwrap();
    let alt_def = Def::new(EnvironmentDescriptor::try_from(alt_spec).unwrap());
    let alt_exec = alt_def.execution_requirements().unwrap();
    assert_ne!(alt_exec.environment(), Some(e1_ref));

    async fn wait_susp(svc: &Svc, id: &str) {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if row(svc, id).state.is_unowned(SandboxState::Suspended) {
                    return;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("activation cleanup must return sandbox to Suspended");
    }

    // 1. Source-local checkpoint on SourceNode WITH a fallback backup URI and
    // retained `execution_metadata = Some(e1)` (no `.volmgr-replica.json`) must
    // be admitted past the verified-target gate instead of misclassified as a
    // consumed remote disk.
    let allocs = Arc::new(AtomicUsize::new(0));
    let resolves = Arc::new(AtomicUsize::new(0));
    let downgrade = Arc::new(AtomicBool::new(false));
    let (al, rs, dg, d_alt, d1, x_alt, x1) = (
        Arc::clone(&allocs),
        Arc::clone(&resolves),
        Arc::clone(&downgrade),
        alt_def,
        e1_def,
        alt_exec,
        e1.clone(),
    );
    let node = base_nm()
        .unary("ResolveExecutionEnvironment", move |_: ResolveReq| {
            rs.fetch_add(1, SEQ);
            if dg.load(SEQ) {
                Ok(rresp(&d_alt, &x_alt, Sel::Restore))
            } else {
                Ok(rresp(&d1, &x1, Sel::Restore))
            }
        })
        .unary("Allocate", move |_: np::AllocateRequest| {
            al.fetch_add(1, SEQ);
            Err::<np::AllocateResponse, _>(St::aborted(PAST))
        })
        .unary("Release", |_: np::ReleaseRequest| {
            Ok(np::ReleaseResponse {})
        })
        .unary("CleanupSandbox", |_: np::CleanupSandboxRequest| {
            Ok(np::CleanupSandboxResponse::default())
        })
        .serve();
    let (_t, svc, s, _, root, snap, pin) = mk_susp(Some(&e1), &e1, Some(&e1), &node, true);
    let backup_uri = format!("s3://space-test/suspend_snapshots/{s}/backup?region=us-east-1");
    let mut src_req = sreq(&s, Some("suspend"), false);
    src_req.suspend_restore_storage_uri = Some(backup_uri);
    eh(
        svc.restore_suspended_for_test(&src_req, None, Some((e1_ref, pin)))
            .await
            .unwrap_err(),
        AB,
        PAST,
    );
    wait_susp(&svc, &s).await;
    assert_eq!(allocs.load(SEQ), 1);
    assert_eq!(resolves.load(SEQ), 1);

    // 2. If node-manager returns a different consumer environment for a
    // verified-target (`e1`) checkpoint, `start_from_checkpoint` refuses before
    // Allocate and leaves the sandbox binding unchanged.
    downgrade.store(true, SEQ);
    eh(
        svc.restore_suspended_for_test(&src_req, None, Some((e1_ref, pin)))
            .await
            .unwrap_err(),
        FP,
        "decided target",
    );
    assert_eq!(resolves.load(SEQ), 2);
    assert_eq!(allocs.load(SEQ), 1);
    assert_eq!(row(&svc, &s).execution_metadata.as_ref(), Some(&e1));
    downgrade.store(false, SEQ);

    // 3. Non-regular plaintext `instance/rootfs.ext4` (directory) is refused
    // before Allocate.
    let rootfs = root.join("instance/rootfs.ext4");
    fs::remove_file(&rootfs).unwrap();
    fs::create_dir(&rootfs).unwrap();
    eh(
        verified_start(&svc, &s, None, None, e1_ref, pin).await,
        FP,
        "local plaintext rootfs unusable",
    );
    assert_eq!(allocs.load(SEQ), 1);
    fs::remove_dir(&rootfs).unwrap();
    wf(&root.join("instance"), "rootfs.ext4", b"disk");

    // 4. Encrypted row with plaintext `snapshot.json`, malformed manifest, or
    // mismatched encrypted template digest is refused before Allocate with
    // recovery guidance even when `instance/*.luks` exist.
    const HASH_B: &str = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    set(&svc, &s, "volume_encryption=1");
    wf(&root.join("instance"), "cow.luks", b"cow");
    wf(&root.join("instance"), "snapshot.luks", b"snap");
    eh(
        verified_start(&svc, &s, None, None, e1_ref, pin).await,
        FP,
        "shape, encryption, or template",
    );
    wf(&snap, "snapshot.json", b"{corrupt");
    let bm = verified_start(&svc, &s, None, None, e1_ref, pin).await;
    eh2(bm.clone(), FP, "parse snapshot.json", "confirmed backup");
    eh2(bm, FP, &e1_ref.to_string(), &pin.to_string());
    let gone = root.with_extension("gone");
    fs::rename(&root, &gone).unwrap();
    eh2(
        verified_start(&svc, &s, None, None, e1_ref, pin).await,
        UN,
        "verify checkpoint provenance",
        "check local filesystem access and retry",
    );
    fs::rename(&gone, &root).unwrap();
    let mut enc_meta = fmeta(&s, Some(&e1), Some(pin));
    enc_meta.encrypted = true;
    enc_meta.source.content_hash = Some(HASH_B.into());
    wj(&snap, "snapshot.json", &enc_meta);
    eh(
        verified_start(&svc, &s, None, None, e1_ref, pin).await,
        FP,
        "shape, encryption, or template",
    );
    assert_eq!(allocs.load(SEQ), 1);
    enc_meta.source.content_hash = Some(HASH_A.into());
    wj(&snap, "snapshot.json", &enc_meta);
    eh(
        verified_start(&svc, &s, None, None, e1_ref, pin).await,
        AB,
        PAST,
    );
    wait_susp(&svc, &s).await;
    assert_eq!(allocs.load(SEQ), 2);

    // 5. Undecodable `execution_metadata_json` refuses early before mutation on
    // encrypted ordinary restore, encrypted rollback (before stopping VM), and
    // warm-start (before touching snapshot files), with actionable guidance.
    set(&svc, &s, "execution_metadata_json='{corrupt'");
    eh2(
        start_susp(&svc, &s).await,
        FP,
        "execution undecodable",
        "repair or restore compatible metadata",
    );
    assert_eq!(allocs.load(SEQ), 2);

    let (rb_node, _, cc, _) = mk_node(&e0, &e1);
    let (_trb, svrb, srb, rrb) = mk_rb_svc(&rb_node, &e1, true);
    seed_snap(&rrb, &srb, "f-enc", &e1);
    set(&svrb, &srb, "execution_metadata_json='{corrupt'");
    eh2(
        rb_call(&svrb, &srb, "f-enc", true).await,
        FP,
        "execution undecodable",
        "auto_restart=false",
    );
    assert_eq!(cc.load(SEQ), 0);

    let (_tw, svw, sw) = mk_svc(SandboxState::Stopped, Some(&e1), None);
    let wroot = svw.cache_root().join(&sw);
    let (wsnap, winst, wdpin) = (wroot.join("snapshot"), wroot.join("instance"), Pin::new());
    fs::create_dir_all(&wsnap).unwrap();
    fs::create_dir_all(&winst).unwrap();
    wf(&winst, "rootfs.ext4", b"disk");
    wf(&wsnap, "snapshot.json", b"keep-me");
    let (wnex, wdp) = (row(&svw, &sw).node_execution_id, winst.to_string_lossy());
    svw.local_artifacts()
        .publish_stopped(&sw, wnex, wdpin, &wdp)
        .unwrap();
    set(&svw, &sw, "execution_metadata_json='{corrupt'");
    eh(
        warm(&svw, &sw).await,
        FP,
        "repair or restore compatible metadata",
    );
    assert_eq!(fs::read(wsnap.join("snapshot.json")).unwrap(), b"keep-me");
    assert_eq!(row(&svw, &sw).current_local_artifact_id, Some(wdpin));
}

#[test]
fn local_suspend_snapshot_materialized_rejects_mixed_encrypted_dirs_symlinks_and_hardlinks() {
    use crate::service::start::restore_staging::local_suspend_snapshot_materialized_for_encryption as chk;
    let tmp = tempfile::tempdir().unwrap();
    let sid = "sbx-enc-check";
    let (snap, inst) = (
        tmp.path().join(sid).join("snapshot"),
        tmp.path().join(sid).join("instance"),
    );
    fs::create_dir_all(&snap).unwrap();
    fs::create_dir_all(&inst).unwrap();
    let c = |enc| chk(tmp.path(), sid, enc);
    wf(&inst, "cow.luks", b"cow");
    wf(&inst, "snapshot.luks", b"snap");
    assert!(c(true) && !c(false));
    wf(&inst, "snapshot.luks", b"");
    assert!(!c(true));
    wf(&inst, "snapshot.luks", b"snap");
    wf(&snap, "cow.luks", b"partial-cow");
    assert!(!c(true));
    wf(&snap, "snapshot.luks", b"");
    assert!(!c(true));
    wf(&snap, "snapshot.luks", b"staged-snap");
    assert!(c(true));
    wf(&snap, "vmstate", b"v");
    wf(&snap, "memory", b"");
    assert!(!c(false));
    wf(&snap, "memory", b"m");
    assert!(c(false));
    #[cfg(unix)]
    {
        let alias = tmp.path().join("memory-hardlink");
        fs::hard_link(snap.join("memory"), &alias).unwrap();
        assert!(!c(false));
        fs::remove_file(&alias).unwrap();
        assert!(c(false));
        let real = tmp.path().join("real-vmstate");
        wf(tmp.path(), "real-vmstate", b"v");
        fs::remove_file(snap.join("vmstate")).unwrap();
        symlink(&real, snap.join("vmstate")).unwrap();
        assert!(!c(false));
    }
    fs::remove_dir_all(&snap).unwrap();
    fs::write(&snap, b"not-a-dir").unwrap();
    assert!(!c(true));
}
