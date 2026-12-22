//! Reader-only tests for superseded-checkpoint fencing and mixed-version Restore selection.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::{fs, path::Path, sync::Arc};

use pplx_space_execution_common::environment::EnvironmentDefinition;
use pplx_space_execution_spec::*;
use pplx_space_node_mgr_client::{
    environment_selection::SelectedEnvironment,
    proto::{resolve_execution_environment_request::Compatible, *},
};
use pplx_space_node_runtime_core::catalog::CompiledEnvironment;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::{ArtifactKind, ArtifactOrigin, LocalArtifactId};
use tonic::Code;

use super::{
    CheckpointSidecarOptions as Opts, PriorRestoreSelection as Prior, tests::environments, *,
};
use crate::auto_lifecycle_delete_receipts::RouteIdentityProvenance::Unfenced;
use crate::db::{self, SandboxRow};
use crate::node_manager_transport::NodeManagerConnector;
use crate::node_manager_transport::fake::{FakeNodeManager, ServedNodeManager};
use crate::proto::{RollbackRequest, StartRequest};
use crate::service::activation_support::{
    IdentityFreeDirectActivationAuthority::LocalProducer, internal_request,
};
use crate::service::create::StartFromCheckpointLaunch;
use crate::service::environment_selection::select_restore_with_client;
use crate::service::start::{StartAdmission, restore_staging::prepare_suspend_restore_dir};
use crate::service::{
    SandboxManagerService, SandboxManagerServiceOptions, tail_support::connect_node,
};
use crate::snapshot_restore::RestoreError;
use crate::snapshot_restore::tests::{SCOPED_RECEIVE, ScopedReceive};
use crate::snapshot_upload::{SNAPSHOT_METADATA_VERSION as V2, SnapshotMeta};
use crate::state::SandboxState;

const FP: Code = Code::FailedPrecondition;
const AB: Code = Code::Aborted;
const SEQ: Ordering = Ordering::SeqCst;
const HASH_A: &str = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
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
fn fp<T>(r: Result<T, tonic::Status>) {
    assert_eq!(r.err().unwrap().code(), FP);
}
fn err_has(e: tonic::Status, c: Code, s: &str) {
    assert!(e.code() == c && e.message().contains(s), "{e}");
}
fn exec_sql(svc: &SandboxManagerService, sql: &str, p: &[&str]) {
    let db = svc.db.lock().unwrap();
    match p {
        [a] => db.execute(sql, [a]).unwrap(),
        [a, b] => db.execute(sql, [a, b]).unwrap(),
        _ => unreachable!(),
    };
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
fn full_meta(
    sid: &str,
    ex: Option<&ExecutionMetadata>,
    pin: Option<LocalArtifactId>,
) -> SnapshotMeta {
    let mut m = sm(V2, ex.map(sem));
    (m.sandbox_id, m.local_artifact_id) = (sid.to_owned(), pin);
    (m.artifact_kind, m.artifact_origin) =
        (Some(ArtifactKind::Full), Some(ArtifactOrigin::Suspend));
    m
}
fn seed_ckpt(
    svc: &SandboxManagerService,
    s: &str,
    pin: LocalArtifactId,
    ex: &ExecutionMetadata,
) -> (std::path::PathBuf, std::path::PathBuf) {
    let (root, snap) = (
        svc.cache_root().join(s),
        svc.cache_root().join(s).join("snapshot"),
    );
    fs::create_dir_all(root.join("instance")).unwrap();
    w(&root.join("instance"), "rootfs.ext4", b"x");
    fs::create_dir_all(&snap).unwrap();
    w(&snap, "vmstate", b"vm");
    w(&snap, "memory", &[0u8; 4096]);
    wj(&snap, "snapshot.json", &full_meta(s, Some(ex), Some(pin)));
    (root, snap)
}
fn seed_md(root: &Path, row: &SandboxRow, ex: &ExecutionMetadata) {
    let mut r = row.clone();
    (r.template_hash, r.pool_template) = (Some(HASH_A.into()), Some("seed".into()));
    let md =
        crate::service::tail_support::sandbox_artifact_metadata_json(&r, ex.clone(), None, None)
            .unwrap();
    w(root, "metadata.json", md.as_bytes());
}
fn bind_seed(row: &mut SandboxRow, pin: LocalArtifactId) {
    (
        row.template_hash,
        row.pool_template,
        row.current_local_artifact_id,
    ) = (Some(HASH_A.into()), Some("seed".into()), Some(pin));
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
fn req_env(req: &ResolveExecutionEnvironmentRequest) -> Option<&str> {
    match &req.compatible {
        Some(Compatible::RestoreSource(s)) => s.environment.as_deref(),
        _ => req.reference.as_deref(),
    }
}
fn resolve_resp(
    d: &EnvironmentDefinition,
    e: &ExecutionMetadata,
    sel: ExecutionEnvironmentSelection,
) -> ResolveExecutionEnvironmentResponse {
    ResolveExecutionEnvironmentResponse {
        definition: Some(d.into()),
        execution: Some(e.into()),
        accepted_selection: sel as i32,
    }
}
fn row_of(b: Option<&ExecutionMetadata>) -> SandboxRow {
    let (t, svc, s) = mk_svc(SandboxState::Suspended, b, None);
    let _ = t;
    svc.lookup_sandbox(&s).unwrap()
}
fn mk_cat_node(
    e0: &ExecutionMetadata,
    e1: &ExecutionMetadata,
    rej_e1: Arc<AtomicBool>,
    cc: Arc<AtomicUsize>,
    rc: Arc<AtomicUsize>,
) -> ServedNodeManager {
    use ExecutionEnvironmentSelection as Sel;
    let cat = CompiledEnvironment::cached_for_architecture(e0.guest().architecture).unwrap();
    let (d0, d1) = (cat[0].definition().clone(), cat[1].definition().clone());
    let (s0, s1) = (
        e0.environment().unwrap().to_string(),
        e1.environment().unwrap().to_string(),
    );
    let (e0, e1) = (e0.clone(), e1.clone());
    FakeNodeManager::default()
        .unary("GetNetworkPoolStatus", |_: NetworkPoolStatusRequest| {
            Ok(NetworkPoolStatusResponse {
                sandbox_cgroup_memory_mib: 4096,
                sandbox_memory_headroom_mib: 256,
                sandbox_guest_memory_max_mib: 3840,
                ..Default::default()
            })
        })
        .unary(
            "ResolveExecutionEnvironment",
            move |req: ResolveExecutionEnvironmentRequest| match req_env(&req) {
                Some(e) if e == s0 => Ok(resolve_resp(&d0, &e0, Sel::Restore)),
                Some(e) if e == s1 && !rej_e1.load(SEQ) => Ok(resolve_resp(&d1, &e1, Sel::Restore)),
                _ => Err(tonic::Status::failed_precondition("revoked")),
            },
        )
        .unary("Allocate", |_: AllocateRequest| {
            Err::<AllocateResponse, _>(tonic::Status::aborted("sentinel-past-fence"))
        })
        .unary("CleanupSandbox", move |_: CleanupSandboxRequest| {
            cc.fetch_add(1, SEQ);
            Err::<CleanupSandboxResponse, _>(tonic::Status::aborted("sentinel-stop"))
        })
        .unary(
            "RollbackBtrfsSnapshot",
            move |_: RollbackBtrfsSnapshotRequest| {
                rc.fetch_add(1, SEQ);
                Err::<RollbackBtrfsSnapshotResponse, _>(tonic::Status::aborted("sentinel-btrfs"))
            },
        )
        .serve()
}

#[tokio::test]
async fn sidecar_decoding_symlink_and_provenance() {
    let (e0, e1) = environments();
    let rs = |r: &Path, s: &[&str], o| {
        read_checkpoint_execution_and_memory_with_options(r, s, &o, false)
    };
    let sc = |rem, rt: &ExecutionMetadata, sn: &[u8]| {
        let d = tempfile::tempdir().unwrap();
        wj(d.path(), "runtime.json", &sem(rt));
        w(d.path(), "snapshot.json", sn);
        rs(d.path(), &[], Opts::for_suspend_sandbox(&row_of(None), rem))
            .map(|m| m.into_execution().environment())
    };
    let (v2_1, v2_0, v1) = (
        jb(&sm(V2, Some(sem(&e1)))),
        jb(&sm(V2, Some(sem(&e0)))),
        jb(&sm(1, None)),
    );
    assert_eq!(sc(false, &e1, &v2_1).unwrap(), e1.environment());
    sc(false, &e1, &v2_0).unwrap_err();
    assert_eq!(sc(true, &e0, &v2_1).unwrap(), e1.environment());
    assert_eq!(sc(true, &e1, &v1).unwrap(), None);

    let (root, rsid) = (tempfile::tempdir().unwrap(), SandboxId::new());
    let rdir = root.path().join(rsid.to_string()).join("snapshot");
    fs::create_dir_all(&rdir).unwrap();
    std::os::unix::fs::symlink(&rdir, root.path().join("link")).unwrap();
    async fn rce(root: &Path, seg: &str) -> Code {
        read_checkpoint_snapshot_execution("s", root, &[seg], Opts::default(), false)
            .await
            .unwrap_err()
            .code()
    }
    assert_eq!(rce(root.path(), "link").await, FP);
    assert_eq!(rce(root.path(), "missing").await, Code::Unavailable);
    fs::create_dir_all(root.path().join("nonreg/runtime.json")).unwrap();
    fs::create_dir_all(root.path().join("socksidecar")).unwrap();
    let _sock =
        std::os::unix::net::UnixListener::bind(root.path().join("socksidecar/runtime.json"))
            .unwrap();
    for seg in ["nonreg", "socksidecar"] {
        assert!(matches!(
            rs(&root.path().join(seg), &[], Opts::default()),
            Err(SidecarErr::Invalid(_))
        ));
        assert_eq!(rce(root.path(), seg).await, FP);
    }
}

#[tokio::test]
async fn supersession_node_selection_and_v_prefixed_legacy_symmetry() {
    use ExecutionEnvironmentSelection as Sel;
    let (e0, e1) = environments();
    let cat = CompiledEnvironment::for_architecture(e0.guest().architecture).unwrap();
    let e0_d = CompiledEnvironment::of_execution(&cat, &e0)
        .unwrap()
        .definition();
    let [(p_d, p), (x_d, x), (cb_d, cb)] = ["a", "9", "1"].map(|rc| clone_def(e0_d, rc));
    let resolves = Arc::new(AtomicUsize::new(0));
    let [p_ref, cb_ref, x_ref] = [&p_d, &cb_d, &x_d].map(|d| d.reference().to_string());
    let (rc, pd2, p2, cd2, c2) = (
        resolves.clone(),
        p_d.clone(),
        p.clone(),
        cb_d.clone(),
        cb.clone(),
    );
    let node = FakeNodeManager::default()
        .unary(
            "ResolveExecutionEnvironment",
            move |req: ResolveExecutionEnvironmentRequest| {
                rc.fetch_add(1, SEQ);
                match req_env(&req) {
                    Some(e) if e == p_ref => Ok(resolve_resp(&pd2, &p2, Sel::Restore)),
                    Some(e) if e == cb_ref => Ok(resolve_resp(&cd2, &c2, Sel::ColdBoot)),
                    Some(e) if e == x_ref => Err(tonic::Status::failed_precondition("revoked")),
                    _ => Err(tonic::Status::not_found("unknown")),
                }
            },
        )
        .serve();
    let conn = node.connector();
    let [r0, r1, rp, ru] = [Some(&e0), Some(&e1), Some(&p), None].map(row_of);
    let d = tempfile::tempdir().unwrap();
    wj(d.path(), "runtime.json", &sem(&e0));
    let chk = |r, b| {
        refuse_superseded_checkpoint_with_node(&conn, r, (d.path(), &[]), Opts::default(), b)
    };
    chk(&r0, true).await.unwrap();
    fp(chk(&r1, true).await);
    chk(&r1, false).await.unwrap();
    chk(&ru, true).await.unwrap();

    let mut v1_v9 = sm(1, None);
    v1_v9.source.runtime_version = Some(e0.runtime().version.clone());
    v1_v9.source.state_format_version = Some("v9.0.0".parse().unwrap());
    let v9 = resolve_snapshot_meta_execution(&v1_v9, e0.guest().architecture).unwrap();
    for (a, b, exp) in [
        (v9.execution(), &e0, true),
        (&e0, v9.execution(), true),
        (&e1, v9.execution(), false),
        (v9.execution(), &e1, false),
    ] {
        assert_eq!(local_restore_compatibility(a, b), Some(exp));
    }
    for (a, b) in [(sem(&e0), v9.clone()), (v9, sem(&e0))] {
        assert_eq!(
            reconcile_sidecar_pair(d.path(), a, b)
                .unwrap()
                .into_execution()
                .environment(),
            e0.environment()
        );
    }

    let mut cl = connect_node(&conn).await.unwrap();
    let before = resolves.load(SEQ);
    let sel = SelectedEnvironment {
        definition: p_d,
        execution: p,
    };
    refuse_superseded_execution_with_client(&mut cl, &rp, &e0, Prior::Selected(&sel))
        .await
        .unwrap();
    assert_eq!(resolves.load(SEQ), before);
    fp(refuse_superseded_execution_with_client(&mut cl, &rp, &x, Prior::Unchecked).await);
    fp(select_restore_with_client(&mut cl, &cb).await);
}

#[tokio::test]
async fn ordinary_restore_fence_and_volume_encrypted_non_interference() {
    let (e0, e1) = environments();
    let d_u = || Arc::new(AtomicUsize::new(0));
    let node = mk_cat_node(&e0, &e1, Arc::new(AtomicBool::new(false)), d_u(), d_u());
    let (_t, svc, s) = mk_svc(SandboxState::Suspended, Some(&e0), Some(node.connector()));
    let pin = LocalArtifactId::new();
    let (root, snap) = seed_ckpt(&svc, &s, pin, &e1);
    wj(&snap, "runtime.json", &sem(&e1));
    let mut row = svc.lookup_sandbox(&s).unwrap();
    bind_seed(&mut row, pin);
    seed_md(&root, &row, &e0);

    async fn launch(svc: &SandboxManagerService, sandbox: &SandboxRow) -> tonic::Status {
        svc.start_from_checkpoint(StartFromCheckpointLaunch {
            vcpu: None,
            activation_auto_lifecycle: None,
            operation_activation_attempt_id: None,
            sandbox,
            blocking: false,
            netns_path: None,
            target_state: SandboxState::Started,
            execution_generation: None,
            space_api_route_identity: Default::default(),
            route_identity_provenance: Unfenced,
            open_activation_claim_eligible: false,
            restored_snapshot: Default::default(),
            expected_node_execution: None,
        })
        .await
        .unwrap_err()
    }

    err_has(launch(&svc, &row).await, FP, "superseded");
    let _ = seed_ckpt(&svc, &s, pin, &e0);
    wj(&snap, "runtime.json", &sem(&e0));
    let mut row_e1 = row.clone();
    row_e1.execution_metadata = Some(e1.clone());
    seed_md(&root, &row_e1, &e1);
    err_has(launch(&svc, &row_e1).await, FP, "superseded");

    let mut row_enc = row_e1.clone();
    row_enc.volume_encryption = true;
    err_has(launch(&svc, &row_enc).await, AB, "sentinel-past-fence");
    let (_te, svce, se) = mk_svc(SandboxState::Suspended, Some(&e1), Some(node.connector()));
    let (roote, snape) = seed_ckpt(&svce, &se, LocalArtifactId::new(), &e0);
    wj(&snape, "runtime.json", &sem(&e0));
    let enc_sql = "UPDATE sandboxes SET volume_encryption = 1, current_local_artifact_id = NULL, template_hash = ?2, pool_template = 'seed' WHERE id = ?1";
    exec_sql(&svce, enc_sql, &[&se, HASH_A]);
    seed_md(&roote, &svce.lookup_sandbox(&se).unwrap(), &e1);
    let req = StartRequest {
        sandbox_id: se.clone(),
        checkpoint: Some("suspend".into()),
        ..Default::default()
    };
    let serr = Box::pin(svce.start_sandbox_with_upgrade_authority(
        req,
        false,
        LocalProducer,
        StartAdmission::default(),
    ))
    .await
    .unwrap_err();
    err_has(serr, AB, "sentinel-past-fence");
    assert!(
        svce.lookup_sandbox(&se)
            .unwrap()
            .current_local_artifact_id
            .is_some()
    );

    let (_t2, svc2, s2) = mk_svc(SandboxState::Suspended, None, Some(node.connector()));
    exec_sql(
        &svc2,
        "UPDATE sandboxes SET execution_metadata_json = '{not-json' WHERE id = ?1",
        &[&s2],
    );
    let pin2 = LocalArtifactId::new();
    let (root2, _) = seed_ckpt(&svc2, &s2, pin2, &e0);
    let mut row_u = svc2.lookup_sandbox(&s2).unwrap();
    assert!(row_u.execution_metadata.is_none());
    bind_seed(&mut row_u, pin2);
    seed_md(&root2, &row_u, &e0);
    err_has(launch(&svc2, &row_u).await, AB, "sentinel-past-fence");
}

#[tokio::test]
async fn full_snapshot_rollback_refuses_superseded_before_stop_or_disk_rewrite() {
    let (e0, e1) = environments();
    let rej = Arc::new(AtomicBool::new(false));
    let (cc, rc) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let node = mk_cat_node(&e0, &e1, rej.clone(), cc.clone(), rc.clone());
    let seed_snap = |root: &Path, name: &str, exec: &ExecutionMetadata| {
        let dir = root.join("snapshots").join(name);
        fs::create_dir_all(&dir).unwrap();
        w(&dir, "rootfs.ext4", b"snap-rootfs");
        w(&dir, "vmstate", b"v");
        w(&dir, "memory", &[0u8; 4096]);
        wj(&dir, "runtime.json", &sem(exec));
        wj(&dir, "snapshot.json", &full_meta("", Some(exec), None));
    };
    async fn rb(
        svc: &SandboxManagerService,
        sid: &str,
        name: &str,
        auto_restart: bool,
    ) -> tonic::Status {
        let r = RollbackRequest {
            sandbox_id: sid.into(),
            snapshot_name: name.into(),
            auto_restart,
            ..Default::default()
        };
        svc.rollback(internal_request(r)).await.unwrap_err()
    }
    let mk_rb = |enc: bool| {
        let (t, svc, s) = mk_svc(SandboxState::Started, Some(&e1), Some(node.connector()));
        let owner = &pplx_space_accounts::ROOT_SANDBOX_OWNER;
        db::update_user(&svc.db.lock().unwrap(), &s, owner).unwrap();
        if enc {
            exec_sql(
                &svc,
                "UPDATE sandboxes SET volume_encryption = 1 WHERE id = ?1",
                &[&s],
            );
        }
        let root = svc.cache_root().join(&s);
        fs::create_dir_all(root.join("instance")).unwrap();
        w(&root.join("instance"), "rootfs.ext4", b"live-e1-disk");
        (t, svc, s, root)
    };

    let (_t, svc, s, root) = mk_rb(false);
    seed_snap(&root, "f-e0-snap", &e0);
    seed_snap(&root, "f-e1-snap", &e1);
    err_has(rb(&svc, &s, "f-e0-snap", true).await, FP, "superseded");
    assert_eq!((cc.load(SEQ), rc.load(SEQ)), (0, 0));
    let after = svc.lookup_sandbox(&s).unwrap();
    assert!(after.state.is_unowned(SandboxState::Started));
    assert_eq!(after.execution_metadata, Some(e1.clone()));
    assert_eq!(
        fs::read(root.join("instance/rootfs.ext4")).unwrap(),
        b"live-e1-disk"
    );
    assert!(!root.join("snapshot").exists());

    rej.store(true, SEQ);
    err_has(rb(&svc, &s, "f-e1-snap", true).await, FP, "revoked");
    rej.store(false, SEQ);
    assert_eq!(cc.load(SEQ), 0);
    err_has(rb(&svc, &s, "f-e1-snap", true).await, AB, "sentinel-stop");
    assert_eq!(cc.load(SEQ), 1);

    for (name, exec) in [("f-e0-snap", &e0), ("f-e1-snap", &e1)] {
        let (_te, svce, se, roote) = mk_rb(true);
        seed_snap(&roote, name, exec);
        err_has(rb(&svce, &se, name, true).await, AB, "sentinel-stop");
    }
    let (_t2, svc2, s2, root2) = mk_rb(false);
    seed_snap(&root2, "f-e0-snap", &e0);
    err_has(
        rb(&svc2, &s2, "f-e0-snap", false).await,
        AB,
        "sentinel-stop",
    );
    assert_eq!(cc.load(SEQ), 4);

    for enc in [false, true] {
        let (_ts, svcs, ss, roots) = mk_rb(enc);
        seed_snap(&roots, "f-e1-snap", &e1);
        let outside = tempfile::tempdir().unwrap();
        std::os::unix::fs::symlink(outside.path(), roots.join("snapshot")).unwrap();
        err_has(
            rb(&svcs, &ss, "f-e1-snap", true).await,
            FP,
            "rollback destination",
        );
    }
    assert_eq!(cc.load(SEQ), 4);
}

#[tokio::test]
async fn pin_check_precedes_execution_resolution_for_v2_without_execution() {
    let (e0, e1) = environments();
    let (dir, sid) = (tempfile::tempdir().unwrap(), SandboxId::new().to_string());
    let (other, actual, expected) = (
        SandboxId::new().to_string(),
        LocalArtifactId::new(),
        LocalArtifactId::new(),
    );
    let meta = full_meta(&sid, None, Some(actual));
    let raw = serde_json::json!({
        "version": 2, "sandbox_id": sid, "local_artifact_id": actual.to_string(),
        "artifact_kind": "full", "artifact_origin": "suspend", "source": { "runtime": "firecracker" },
        "execution": { "schema_version": 99, "missing_state_format": true }
    });
    let read = |s: &str, p: LocalArtifactId| {
        let mut o = Opts::for_suspend_sandbox(&row_of(None), false);
        (o.allow_absent_dir, o.expected_pin) = (true, Some((s.to_owned(), p)));
        read_checkpoint_execution_and_memory_with_options(dir.path(), &[], &o, false)
    };
    for bytes in [jb(&meta), jb(&raw)] {
        w(dir.path(), "snapshot.json", &bytes);
        for (s, p) in [(sid.as_str(), expected), (other.as_str(), actual)] {
            assert!(matches!(read(s, p), Err(SidecarErr::WrongPin(_))));
        }
        assert!(matches!(read(&sid, actual), Err(SidecarErr::Invalid(_))));
    }
    for (enc, pin_in_meta) in [(false, None), (true, Some(expected))] {
        let id = SandboxId::new().to_string();
        let snap = dir.path().join(&id).join("snapshot");
        fs::create_dir_all(&snap).unwrap();
        wj(&snap, "runtime.json", &sem(&e0));
        wj(
            &snap,
            "snapshot.json",
            &full_meta(&id, Some(&e1), pin_in_meta),
        );
        let mut row = row_of(Some(&e0));
        (row.id, row.volume_encryption, row.current_local_artifact_id) = (id, enc, Some(expected));
        let res = checkpoint_execution_metadata_for_sandbox(&row, dir.path()).await;
        if enc {
            assert_eq!(res.unwrap().execution(), &e0);
        } else {
            assert!(matches!(res, Err(Refusal::Retry(s)) if s.code() == FP));
        }
    }
}

#[tokio::test]
async fn warm_start_and_source_node_remote_preflight_fence_before_mutation() {
    let (e0, e1) = environments();
    let (_t, svc, id) = mk_svc(SandboxState::Stopped, Some(&e1), None);
    let root = svc.cache_root().join(&id);
    let (snap, disk) = (root.join("snapshot"), root.join("instance"));
    fs::create_dir_all(&snap).unwrap();
    fs::create_dir_all(&disk).unwrap();
    let dpin = LocalArtifactId::new();
    let ex = svc.lookup_sandbox(&id).unwrap().node_execution_id;
    w(&disk, "rootfs.ext4", b"e1-disk");
    svc.local_artifacts()
        .publish_stopped(&id, ex, dpin, &disk.to_string_lossy())
        .unwrap();
    w(&snap, "vmstate", b"vm");
    w(&snap, "memory", &[0u8; 64]);
    wj(&snap, "runtime.json", &sem(&e0));
    let req = StartRequest {
        sandbox_id: id.clone(),
        from_warm: true,
        ..Default::default()
    };
    assert_eq!(svc.start_sandbox(req, false).await.unwrap_err().code(), FP);
    let row = svc.lookup_sandbox(&id).unwrap();
    assert!(row.state.is_unowned(SandboxState::Stopped));
    assert_eq!(row.current_local_artifact_id, Some(dpin));

    // Source-node remote recovery refuses a superseded backup before staging/pin.
    let (_tr, svcr, sid) = mk_svc(SandboxState::Suspended, Some(&e1), None);
    let pin = LocalArtifactId::new();
    let rroot = svcr.cache_root().join(&sid);
    fs::create_dir_all(rroot.join("instance")).unwrap();
    w(&rroot.join("instance"), "rootfs.ext4", b"retained-rootfs");
    let pin_sql = "UPDATE sandboxes SET current_local_artifact_id = ?1, current_local_artifact_kind = 'full', current_local_artifact_origin = 'suspend' WHERE id = ?2";
    exec_sql(&svcr, pin_sql, &[&pin.to_string(), &sid]);
    let rrow = svcr.lookup_sandbox(&sid).unwrap();
    let dl = tempfile::tempdir().unwrap();
    fs::create_dir_all(dl.path().join("snapshot")).unwrap();
    wj(
        &dl.path().join("snapshot"),
        "snapshot.json",
        &full_meta(&sid, Some(&e0), None),
    );
    let xfer = ScopedReceive {
        canonical: rroot.clone(),
        download: dl.path().to_path_buf(),
    };
    let uri = Some("s3://snapshots/suspend/superseded?region=us-east-1".into());
    let fut = prepare_suspend_restore_dir(&svcr, &rrow, sid.clone(), uri, None, None, None, true);
    let rerr = SCOPED_RECEIVE.scope(xfer, fut).await.unwrap_err();
    assert!(matches!(rerr, RestoreError::AdmissionRejected(s)
        if s.code() == FP && s.message().contains("superseded")));
    assert!(
        db::restore_transfer_scope(&svcr.db_conn().unwrap(), &sid)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        fs::read(rroot.join("instance/rootfs.ext4")).unwrap(),
        b"retained-rootfs"
    );
    assert_eq!(
        svcr.lookup_sandbox(&sid).unwrap().current_local_artifact_id,
        Some(pin)
    );
    let m1 = full_meta(&sid, Some(&e1), None);
    refuse_superseded_snapshot_meta_with_node(&svcr.node_manager, &rrow, &m1)
        .await
        .unwrap();
}
