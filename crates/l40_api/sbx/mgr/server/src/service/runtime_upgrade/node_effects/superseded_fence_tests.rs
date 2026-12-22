//! Reader-only tests for superseded-checkpoint fencing and mixed-version Restore selection.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::{fs, path::Path, sync::Arc};

use pplx_space_artifact_model::SnapshotArtifact as Art;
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
use crate::service::{
    SandboxManagerService, SandboxManagerServiceOptions,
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
fn assert_err(err: tonic::Status, code: Code, needle: &str) {
    assert_eq!(err.code(), code, "{err}");
    assert!(err.message().contains(needle), "{err}");
}
fn seed_local_checkpoint(
    svc: &SandboxManagerService,
    s: &str,
    pin: LocalArtifactId,
    exec: &ExecutionMetadata,
) -> (std::path::PathBuf, std::path::PathBuf, Vec<u8>) {
    let (root, snap) = (
        svc.cache_root().join(s),
        svc.cache_root().join(s).join("snapshot"),
    );
    fs::create_dir_all(root.join("instance")).unwrap();
    w(&root.join("instance"), "rootfs.ext4", b"x");
    fs::create_dir_all(&snap).unwrap();
    w(&snap, "vmstate", b"vmstate-bytes");
    w(&snap, "memory", &[0u8; 4096]);
    let mut meta = sm(V2, Some(sem(exec)));
    (meta.sandbox_id, meta.local_artifact_id) = (s.to_owned(), Some(pin));
    (meta.artifact_kind, meta.artifact_origin) =
        (Some(ArtifactKind::Full), Some(ArtifactOrigin::Suspend));
    let bytes = jb(&meta);
    w(&snap, "snapshot.json", &bytes);
    (root, snap, bytes)
}
fn write_seed_metadata(root: &Path, row: &SandboxRow, exec: &ExecutionMetadata) {
    let mut r = row.clone();
    (r.template_hash, r.pool_template) = (
        Some(format!("sha256:{}", "a".repeat(64))),
        Some("seed".into()),
    );
    let md =
        crate::service::tail_support::sandbox_artifact_metadata_json(&r, exec.clone(), None, None)
            .unwrap();
    w(root, "metadata.json", md.as_bytes());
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
    let (_t, svc, s) = mk_svc(SandboxState::Suspended, b, None);
    svc.lookup_sandbox(&s).unwrap()
}

#[tokio::test]
async fn sidecar_decoding_symlink_and_provenance() {
    let (e0, e1) = environments();
    let e1e = e1.environment();
    let rs = |r: &Path, s: &[&str], o| {
        read_checkpoint_execution_and_memory_with_options(r, s, &o, false)
    };
    let sc = |rem, rt: &ExecutionMetadata, sn: &[u8]| {
        let d = tempfile::tempdir().unwrap();
        wj(d.path(), "runtime.json", &sem(rt));
        w(d.path(), "snapshot.json", sn);
        rs(d.path(), &[], Opts::for_suspend_sandbox(&row_of(None), rem)).map(env)
    };
    let (v2_1, v2_0, v1) = (
        jb(&sm(V2, Some(sem(&e1)))),
        jb(&sm(V2, Some(sem(&e0)))),
        jb(&sm(1, None)),
    );
    assert_eq!(sc(false, &e1, &v2_1).unwrap(), e1e);
    sc(false, &e1, &v2_0).unwrap_err();
    assert_eq!(sc(true, &e0, &v2_1).unwrap(), e1e);
    assert_eq!(sc(true, &e1, &v1).unwrap(), None);

    let (root, rsid, aid) = (
        tempfile::tempdir().unwrap(),
        SandboxId::new(),
        LocalArtifactId::new(),
    );
    let rdir = root.path().join(rsid.to_string()).join("snapshot");
    fs::create_dir_all(&rdir).unwrap();
    std::os::unix::fs::symlink(&rdir, root.path().join("link")).unwrap();
    assert_eq!(
        read_checkpoint_snapshot_execution("s", root.path(), &["link"], Opts::default(), false)
            .await
            .unwrap_err()
            .code(),
        FP
    );
    assert_eq!(
        read_checkpoint_snapshot_execution("s", root.path(), &["missing"], Opts::default(), false)
            .await
            .unwrap_err()
            .code(),
        Code::Unavailable
    );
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
        assert_eq!(
            read_checkpoint_snapshot_execution("s", root.path(), &[seg], Opts::default(), false)
                .await
                .unwrap_err()
                .code(),
            FP
        );
    }

    let mut rm = sm(V2, Some(sem(&e1)));
    (rm.sandbox_id, rm.local_artifact_id) = (rsid.to_string(), Some(aid));
    (rm.artifact_kind, rm.artifact_origin) =
        (Some(ArtifactKind::Full), Some(ArtifactOrigin::Suspend));
    let sbytes = jb(&rm);
    let len = sbytes.len() as u64;
    wj(&rdir, "runtime.json", &sem(&e0));
    w(&rdir, "snapshot.json", &sbytes);
    w(&rdir, "vmstate", b"v");
    w(&rdir, "memory", b"m");
    let wpv = |n, art: Art, sz| {
        let p = verified_replica_provenance_path(n);
        let pn = p.file_name().unwrap().to_str().unwrap();
        let v = serde_json::json!({
            "version": VERIFIED_REPLICA_PROVENANCE_VERSION, "raw": false, "snapshot_artifact": art,
            "subject_id": SubjectId::Sandbox(rsid).to_string(), "object_size": sz, "local_size": sz,
            "s3_uri": format!("s3://bucket/suspend_snapshots/{rsid}/{}?region=us-east-1", art.file_name()),
        });
        wj(&rdir, pn, &v);
    };
    let mut rr = row_of(Some(&e1));
    (
        rr.id,
        rr.current_local_artifact_id,
        rr.current_local_artifact_origin,
    ) = (rsid.to_string(), Some(aid), Some(ArtifactOrigin::Suspend));
    let rp = [rr.id.as_str(), "snapshot"];
    wpv("snapshot.json", Art::Metadata, len);
    wpv("vmstate", Art::VmState, 1);
    wpv("memory", Art::Memory, 1);
    let opts = Opts::for_suspend_sandbox(&rr, false);
    assert_eq!(env(rs(root.path(), &rp, opts).unwrap()), e1e);
    let upg = checkpoint_execution_metadata_for_sandbox(&rr, root.path())
        .await
        .unwrap();
    assert_eq!(env(upg), e1e);
}

#[tokio::test]
async fn supersession_node_selection_and_v_prefixed_legacy_symmetry() {
    let (e0, e1) = environments();
    let e0e = e0.environment();
    let cat = CompiledEnvironment::for_architecture(e0.guest().architecture).unwrap();
    let e0_d = CompiledEnvironment::of_execution(&cat, &e0)
        .unwrap()
        .definition();
    let [(p_d, p), (x_d, x), (cb_d, cb)] = ["a", "9", "1"].map(|rc| clone_def(e0_d, rc));
    let resolves = Arc::new(AtomicUsize::new(0));
    let rc = resolves.clone();
    let [p_ref, cb_ref, x_ref] = [&p_d, &cb_d, &x_d].map(|d| d.reference().to_string());
    let (p_d2, p2, cb_d2, cb2) = (p_d.clone(), p.clone(), cb_d.clone(), cb.clone());
    let node = FakeNodeManager::default()
        .unary(
            "ResolveExecutionEnvironment",
            move |req: ResolveExecutionEnvironmentRequest| {
                rc.fetch_add(1, Ordering::SeqCst);
                match req_env(&req) {
                    Some(e) if e == p_ref => Ok(resolve_resp(
                        &p_d2,
                        &p2,
                        ExecutionEnvironmentSelection::Restore,
                    )),
                    Some(e) if e == cb_ref => Ok(resolve_resp(
                        &cb_d2,
                        &cb2,
                        ExecutionEnvironmentSelection::ColdBoot,
                    )),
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
    // Missing/unparseable saved execution metadata is ignored on ordinary restore/adoption (matching main).
    chk(&ru, true).await.unwrap();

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
    let sel = SelectedEnvironment {
        definition: p_d,
        execution: p,
    };
    refuse_superseded_execution_with_client(&mut cl, &rp, &e0, Prior::Selected(&sel))
        .await
        .unwrap();
    assert_eq!(resolves.load(Ordering::SeqCst), before);
    fp(refuse_superseded_execution_with_client(&mut cl, &rp, &x, Prior::Unchecked).await);
    fp(select_restore_with_client(&mut cl, &cb).await);
}

#[tokio::test]
async fn ordinary_restore_fence_and_volume_encrypted_non_interference() {
    let (e0, e1) = environments();
    let cat = CompiledEnvironment::cached_for_architecture(e0.guest().architecture).unwrap();
    let (e0_d, e1_d) = (cat[0].definition().clone(), cat[1].definition().clone());
    let (e0_s, e0_2, e1_2) = (
        e0.environment().unwrap().to_string(),
        e0.clone(),
        e1.clone(),
    );
    let node = FakeNodeManager::default()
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
            move |req: ResolveExecutionEnvironmentRequest| {
                let (d, e) = if req_env(&req) == Some(e0_s.as_str()) {
                    (&e0_d, &e0_2)
                } else {
                    (&e1_d, &e1_2)
                };
                Ok(resolve_resp(d, e, ExecutionEnvironmentSelection::Restore))
            },
        )
        .unary("Allocate", |_: AllocateRequest| {
            Err::<AllocateResponse, _>(tonic::Status::aborted("sentinel-past-supersession-fence"))
        })
        .serve();
    let (_t, svc, s) = mk_svc(SandboxState::Suspended, Some(&e0), Some(node.connector()));
    let pin = LocalArtifactId::new();
    let (root, snap, _) = seed_local_checkpoint(&svc, &s, pin, &e1);
    wj(&snap, "runtime.json", &sem(&e1));
    let mut row = svc.lookup_sandbox(&s).unwrap();
    (
        row.template_hash,
        row.pool_template,
        row.current_local_artifact_id,
    ) = (
        Some(format!("sha256:{}", "a".repeat(64))),
        Some("seed".into()),
        Some(pin),
    );
    write_seed_metadata(&root, &row, &e0);

    async fn launch(svc: &SandboxManagerService, sbx: &SandboxRow) -> tonic::Status {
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
            restored_snapshot: crate::service::create_support::RestoredSnapshotProvenance::default(
            ),
            expected_node_execution: None,
        })
        .await
        .unwrap_err()
    }

    // Plaintext ordinary restore refuses superseded checkpoints in both directions.
    assert_err(launch(&svc, &row).await, FP, "superseded");
    let (_, _, _) = seed_local_checkpoint(&svc, &s, pin, &e0);
    wj(&snap, "runtime.json", &sem(&e0));
    let mut row_e1 = row.clone();
    row_e1.execution_metadata = Some(e1.clone());
    write_seed_metadata(&root, &row_e1, &e1);
    assert_err(launch(&svc, &row_e1).await, FP, "superseded");

    // Volume-encrypted rows skip the new checkpoint sidecar and supersession checks
    // in both `create.rs` and `start.rs` adoption so encrypted rollback restarts
    // behave identically to main and cannot be stranded by a late refusal.
    let mut row_enc = row_e1.clone();
    row_enc.volume_encryption = true;
    assert_err(
        launch(&svc, &row_enc).await,
        Code::Aborted,
        "sentinel-past-supersession-fence",
    );
    let (_te, svce, se) = mk_svc(SandboxState::Suspended, Some(&e1), Some(node.connector()));
    let (roote, snape, _) = seed_local_checkpoint(&svce, &se, LocalArtifactId::new(), &e0);
    wj(&snape, "runtime.json", &sem(&e0));
    svce.db
        .lock()
        .unwrap()
        .execute(
            "UPDATE sandboxes SET volume_encryption = 1, current_local_artifact_id = NULL, \
             template_hash = ?2, pool_template = 'seed' WHERE id = ?1",
            [&se, &format!("sha256:{}", "a".repeat(64))],
        )
        .unwrap();
    let row_e_db = svce.lookup_sandbox(&se).unwrap();
    write_seed_metadata(&roote, &row_e_db, &e1);
    let start_err = Box::pin(svce.start_sandbox_with_upgrade_authority(
        crate::proto::StartRequest {
            sandbox_id: se.clone(),
            checkpoint: Some("suspend".to_owned()),
            ..Default::default()
        },
        false,
        crate::service::activation_support::IdentityFreeDirectActivationAuthority::LocalProducer,
        crate::service::start::StartAdmission::default(),
    ))
    .await
    .unwrap_err();
    // Adoption and `start_from_checkpoint` both skip supersession for volume-encrypted
    // rows, adopting the checkpoint and reaching the `Allocate` sentinel.
    assert_err(start_err, Code::Aborted, "sentinel-past-supersession-fence");
    assert!(
        svce.lookup_sandbox(&se)
            .unwrap()
            .current_local_artifact_id
            .is_some()
    );

    // Unparseable saved execution metadata is ignored on ordinary local restore (matching main).
    let (_t2, svc2, s2) = mk_svc(SandboxState::Suspended, None, Some(node.connector()));
    svc2.db
        .lock()
        .unwrap()
        .execute(
            "UPDATE sandboxes SET execution_metadata_json = '{not-json' WHERE id = ?1",
            [&s2],
        )
        .unwrap();
    let pin2 = LocalArtifactId::new();
    let (root2, _, _) = seed_local_checkpoint(&svc2, &s2, pin2, &e0);
    let mut row_u = svc2.lookup_sandbox(&s2).unwrap();
    assert!(row_u.execution_metadata.is_none());
    (
        row_u.template_hash,
        row_u.pool_template,
        row_u.current_local_artifact_id,
    ) = (
        Some(format!("sha256:{}", "a".repeat(64))),
        Some("seed".into()),
        Some(pin2),
    );
    write_seed_metadata(&root2, &row_u, &e0);
    assert_err(
        launch(&svc2, &row_u).await,
        Code::Aborted,
        "sentinel-past-supersession-fence",
    );
}

#[tokio::test]
async fn full_snapshot_rollback_refuses_superseded_before_stop_or_disk_rewrite() {
    use crate::proto::RollbackRequest;
    use std::sync::atomic::AtomicBool;
    let (e0, e1) = environments();
    let cat = CompiledEnvironment::cached_for_architecture(e0.guest().architecture).unwrap();
    let (e0_d, e1_d) = (cat[0].definition().clone(), cat[1].definition().clone());
    let (e0_s, e1_s) = (
        e0.environment().unwrap().to_string(),
        e1.environment().unwrap().to_string(),
    );
    let (e0_2, e1_2) = (e0.clone(), e1.clone());
    let (reject_e1, cleanups, rollbacks) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicUsize::new(0)),
        Arc::new(AtomicUsize::new(0)),
    );
    let (rej, cc, rc) = (reject_e1.clone(), cleanups.clone(), rollbacks.clone());
    let node = FakeNodeManager::default()
        .unary(
            "ResolveExecutionEnvironment",
            move |req: ResolveExecutionEnvironmentRequest| {
                let r = ExecutionEnvironmentSelection::Restore;
                match req_env(&req) {
                    Some(e) if e == e0_s => Ok(resolve_resp(&e0_d, &e0_2, r)),
                    Some(e) if e == e1_s && !rej.load(Ordering::SeqCst) => {
                        Ok(resolve_resp(&e1_d, &e1_2, r))
                    }
                    _ => Err(tonic::Status::failed_precondition("revoked")),
                }
            },
        )
        .unary("CleanupSandbox", move |_: CleanupSandboxRequest| {
            cc.fetch_add(1, Ordering::SeqCst);
            Err::<CleanupSandboxResponse, _>(tonic::Status::aborted("sentinel-stop"))
        })
        .unary(
            "RollbackBtrfsSnapshot",
            move |_: RollbackBtrfsSnapshotRequest| {
                rc.fetch_add(1, Ordering::SeqCst);
                Err::<RollbackBtrfsSnapshotResponse, _>(tonic::Status::aborted("sentinel-btrfs"))
            },
        )
        .serve();
    let seed_snap = |root: &Path, name: &str, exec: &ExecutionMetadata| {
        let dir = root.join("snapshots").join(name);
        fs::create_dir_all(&dir).unwrap();
        w(&dir, "rootfs.ext4", b"snap-rootfs");
        w(&dir, "vmstate", b"v");
        w(&dir, "memory", &[0u8; 4096]);
        wj(&dir, "runtime.json", &sem(exec));
        let mut m = sm(V2, Some(sem(exec)));
        m.artifact_kind = Some(ArtifactKind::Full);
        wj(&dir, "snapshot.json", &m);
    };
    async fn rb(
        svc: &SandboxManagerService,
        sid: &str,
        name: &str,
        auto_restart: bool,
    ) -> tonic::Status {
        let req = crate::service::activation_support::internal_request(RollbackRequest {
            sandbox_id: sid.to_owned(),
            snapshot_name: name.to_owned(),
            auto_restart,
            ..Default::default()
        });
        svc.rollback(req).await.unwrap_err()
    }
    let set_enc = |svc: &SandboxManagerService, sid: &str, v: i32| {
        let q = format!("UPDATE sandboxes SET volume_encryption = {v} WHERE id = ?1");
        svc.db.lock().unwrap().execute(&q, [sid]).unwrap();
    };

    let (_t, svc, s) = mk_svc(SandboxState::Started, Some(&e1), Some(node.connector()));
    db::update_user(
        &svc.db.lock().unwrap(),
        &s,
        &pplx_space_accounts::ROOT_SANDBOX_OWNER,
    )
    .unwrap();
    let root = svc.cache_root().join(&s);
    fs::create_dir_all(root.join("instance")).unwrap();
    w(&root.join("instance"), "rootfs.ext4", b"live-e1-disk");
    seed_snap(&root, "f-e0-snap", &e0);
    seed_snap(&root, "f-e1-snap", &e1);

    // Superseded cross-upgrade rollback refused before stop/disk rewrite/state mutation.
    assert_err(rb(&svc, &s, "f-e0-snap", true).await, FP, "superseded");
    assert_eq!(
        (
            cleanups.load(Ordering::SeqCst),
            rollbacks.load(Ordering::SeqCst)
        ),
        (0, 0)
    );
    let after = svc.lookup_sandbox(&s).unwrap();
    assert!(
        after.state.is_unowned(SandboxState::Started)
            && after.execution_metadata == Some(e1.clone())
    );
    assert_eq!(
        fs::read(root.join("instance/rootfs.ext4")).unwrap(),
        b"live-e1-disk"
    );
    assert!(!root.join("snapshot").exists());

    // Revoked-consumer plaintext full rollbacks are also refused before stop.
    reject_e1.store(true, Ordering::SeqCst);
    assert_err(rb(&svc, &s, "f-e1-snap", true).await, FP, "revoked");
    reject_e1.store(false, Ordering::SeqCst);
    assert_eq!(cleanups.load(Ordering::SeqCst), 0);

    // Compatible same-runtime rollback passes pre-stop checks and enters VM stop.
    assert_err(
        rb(&svc, &s, "f-e1-snap", true).await,
        Code::Aborted,
        "sentinel-stop",
    );
    assert_eq!(cleanups.load(Ordering::SeqCst), 1);

    // Volume-encrypted full rollbacks skip the new pre-stop fence and proceed
    // directly into VM stop (matching main), even for a mismatched sidecar.
    for snap_name in ["f-e0-snap", "f-e1-snap"] {
        let (_te, svce, se) = mk_svc(SandboxState::Started, Some(&e1), Some(node.connector()));
        db::update_user(
            &svce.db.lock().unwrap(),
            &se,
            &pplx_space_accounts::ROOT_SANDBOX_OWNER,
        )
        .unwrap();
        set_enc(&svce, &se, 1);
        let roote = svce.cache_root().join(&se);
        fs::create_dir_all(roote.join("instance")).unwrap();
        w(&roote.join("instance"), "rootfs.ext4", b"live-e1-disk");
        seed_snap(
            &roote,
            snap_name,
            if snap_name == "f-e0-snap" { &e0 } else { &e1 },
        );
        assert_err(
            rb(&svce, &se, snap_name, true).await,
            Code::Aborted,
            "sentinel-stop",
        );
    }
    assert_eq!(cleanups.load(Ordering::SeqCst), 3);

    // Non-restarting rollback (`auto_restart = false`) skips memory-checkpoint pre-check.
    let (_t2, svc2, s2) = mk_svc(SandboxState::Started, Some(&e1), Some(node.connector()));
    db::update_user(
        &svc2.db.lock().unwrap(),
        &s2,
        &pplx_space_accounts::ROOT_SANDBOX_OWNER,
    )
    .unwrap();
    let root2 = svc2.cache_root().join(&s2);
    fs::create_dir_all(root2.join("instance")).unwrap();
    w(&root2.join("instance"), "rootfs.ext4", b"live-e1-disk");
    seed_snap(&root2, "f-e0-snap", &e0);
    assert_err(
        rb(&svc2, &s2, "f-e0-snap", false).await,
        Code::Aborted,
        "sentinel-stop",
    );
    assert_eq!(cleanups.load(Ordering::SeqCst), 4);
}

#[tokio::test]
async fn pin_check_precedes_execution_resolution_for_v2_without_execution() {
    let (dir, sid, other_sid) = (
        tempfile::tempdir().unwrap(),
        SandboxId::new().to_string(),
        SandboxId::new().to_string(),
    );
    let (actual_pin, expected_pin) = (LocalArtifactId::new(), LocalArtifactId::new());
    let mut meta = sm(V2, None);
    (meta.sandbox_id, meta.local_artifact_id) = (sid.clone(), Some(actual_pin));
    (meta.artifact_kind, meta.artifact_origin) =
        (Some(ArtifactKind::Full), Some(ArtifactOrigin::Suspend));
    wj(dir.path(), "snapshot.json", &meta);

    let read = |s: &str, p: LocalArtifactId| {
        let mut o = Opts::for_suspend_sandbox(&row_of(None), false);
        o.allow_absent_dir = true;
        o.retry_pin = Some((s.to_owned(), Some(p), Some(ArtifactOrigin::Suspend)));
        read_checkpoint_execution_and_memory_with_options(dir.path(), &[], &o, false)
    };
    // Wrong pin/identity returns retryable `WrongPin`; matching pin stays final `Invalid`.
    for (s, p) in [
        (sid.as_str(), expected_pin),
        (other_sid.as_str(), actual_pin),
    ] {
        assert!(matches!(read(s, p), Err(SidecarErr::WrongPin(_))));
    }
    assert!(matches!(
        read(sid.as_str(), actual_pin),
        Err(SidecarErr::Invalid(_))
    ));

    // Mixed-version / undecodable `execution` object with a mismatched pin must
    // still classify as retryable `WrongPin` rather than final `Invalid`.
    let raw = serde_json::json!({
        "version": 2,
        "sandbox_id": sid,
        "local_artifact_id": actual_pin.to_string(),
        "artifact_kind": "full",
        "artifact_origin": "suspend",
        "source": { "runtime": "firecracker" },
        "execution": { "schema_version": 99, "missing_state_format": true }
    });
    wj(dir.path(), "snapshot.json", &raw);
    for (s, p) in [
        (sid.as_str(), expected_pin),
        (other_sid.as_str(), actual_pin),
    ] {
        assert!(matches!(read(s, p), Err(SidecarErr::WrongPin(_))));
    }
    assert!(matches!(
        read(sid.as_str(), actual_pin),
        Err(SidecarErr::Invalid(_))
    ));
}

#[tokio::test]
async fn hardened_local_codec_ignores_fifo_and_warm_start_fences_before_restage() {
    let (e0, e1) = environments();
    let (_t, svc, id) = mk_svc(SandboxState::Stopped, Some(&e1), None);
    let snap = svc.cache_root().join(&id).join("snapshot");
    fs::create_dir_all(&snap).unwrap();

    // A FIFO `snapshot.json` must not block the async worker during codec lookup.
    nix::unistd::mkfifo(&snap.join("snapshot.json"), nix::sys::stat::Mode::S_IRWXU).unwrap();
    let codec = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        read_local_sidecar_codec(svc.cache_root(), &id),
    )
    .await
    .expect("codec lookup must not block on FIFO");
    assert_eq!(codec, crate::metrics::snapshot::CODEC_FULL);
    fs::remove_file(snap.join("snapshot.json")).unwrap();

    // Stopped sandbox with a disk pin and a retained superseded checkpoint:
    // warm Start must refuse BEFORE `write_warm_start_restaged` mutates the row.
    let disk_pin = LocalArtifactId::new();
    let execution = svc.lookup_sandbox(&id).unwrap().node_execution_id;
    let disk_dir = svc.cache_root().join(&id).join("instance");
    fs::create_dir_all(&disk_dir).unwrap();
    w(&disk_dir, "rootfs.ext4", b"e1-disk");
    svc.local_artifacts()
        .publish_stopped(&id, execution, disk_pin, &disk_dir.to_string_lossy())
        .unwrap();
    w(&snap, "vmstate", b"vm");
    w(&snap, "memory", &[0u8; 64]);
    wj(&snap, "runtime.json", &sem(&e0));

    let err = svc
        .start_sandbox(
            crate::proto::StartRequest {
                sandbox_id: id.clone(),
                from_warm: true,
                ..Default::default()
            },
            false,
        )
        .await
        .expect_err("superseded retained checkpoint must be refused before restaging");
    assert_eq!(err.code(), Code::FailedPrecondition, "{err}");
    let row = svc.lookup_sandbox(&id).unwrap();
    assert!(row.state.is_unowned(SandboxState::Stopped));
    assert_eq!(row.current_local_artifact_id, Some(disk_pin));
}

#[tokio::test]
async fn rollback_destination_symlink_rejected_pre_stop_and_remote_meta_fenced() {
    use crate::snapshot_restore::{
        RestoreError,
        tests::{SCOPED_RECEIVE, ScopedReceive},
    };
    let (e0, e1) = environments();
    let cleanups = Arc::new(AtomicUsize::new(0));
    let cc = Arc::clone(&cleanups);
    let node = FakeNodeManager::default()
        .unary("CleanupSandbox", move |_: CleanupSandboxRequest| {
            cc.fetch_add(1, Ordering::SeqCst);
            Err::<CleanupSandboxResponse, _>(tonic::Status::aborted("sentinel-stop"))
        })
        .serve();

    // Verify both plaintext and volume-encrypted full rollbacks reject a
    // symlinked destination `<id>/snapshot` pre-stop, after source rootfs
    // validation has already passed.
    for encrypted in [false, true] {
        let (_t, svc, id) = mk_svc(SandboxState::Started, Some(&e1), Some(node.connector()));
        db::update_user(
            &svc.db.lock().unwrap(),
            &id,
            &pplx_space_accounts::ROOT_SANDBOX_OWNER,
        )
        .unwrap();
        if encrypted {
            svc.db
                .lock()
                .unwrap()
                .execute(
                    "UPDATE sandboxes SET volume_encryption = 1 WHERE id = ?1",
                    [&id],
                )
                .unwrap();
        }
        let root = svc.cache_root().join(&id);
        let src_snap = root.join("snapshots").join("f-e1-snap");
        fs::create_dir_all(&src_snap).unwrap();
        w(&src_snap, "rootfs.ext4", &[0u8; 64]);
        w(&src_snap, "vmstate", b"vm");
        w(&src_snap, "memory", &[0u8; 64]);
        wj(&src_snap, "runtime.json", &sem(&e1));

        let outside = tempfile::tempdir().unwrap();
        std::os::unix::fs::symlink(outside.path(), root.join("snapshot")).unwrap();
        let err = svc
            .rollback(crate::service::activation_support::internal_request(
                crate::proto::RollbackRequest {
                    sandbox_id: id.clone(),
                    snapshot_name: "f-e1-snap".into(),
                    auto_restart: true,
                    ..Default::default()
                },
            ))
            .await
            .expect_err("symlinked destination snapshot dir must fail pre-stop");
        assert_eq!(err.code(), Code::FailedPrecondition, "{err}");
        assert!(
            err.message().contains("rollback destination"),
            "expected rollback destination diagnostic, got: {err}"
        );
        assert_eq!(cleanups.load(Ordering::SeqCst), 0);
    }

    // End-to-end pre-stage remote metadata fence: refusing a superseded E0
    // remote checkpoint in `prepare_suspend_restore_dir` must NOT persist an
    // `in_place_restore` SQLite scope and must preserve retained rootfs & pin.
    let (_t, svc, id) = mk_svc(SandboxState::Suspended, Some(&e1), None);
    let pin = pplx_space_snapshot_model::LocalArtifactId::new();
    let root = svc.cache_root().join(&id);
    fs::create_dir_all(root.join("instance")).unwrap();
    w(&root.join("instance"), "rootfs.ext4", b"retained-rootfs");
    svc.db
        .lock()
        .unwrap()
        .execute(
            "UPDATE sandboxes SET current_local_artifact_id = ?1, \
             current_local_artifact_kind = 'full', current_local_artifact_origin = 'suspend' \
             WHERE id = ?2",
            [pin.to_string().as_str(), id.as_str()],
        )
        .unwrap();
    let row = svc.lookup_sandbox(&id).unwrap();
    let download = tempfile::tempdir().unwrap();
    fs::create_dir_all(download.path().join("snapshot")).unwrap();
    let mut meta_e0 = sm(V2, Some(sem(&e0)));
    meta_e0.sandbox_id = id.clone();
    meta_e0.artifact_kind = Some(ArtifactKind::Full);
    wj(&download.path().join("snapshot"), "snapshot.json", &meta_e0);

    let transfer = ScopedReceive {
        canonical: root.clone(),
        download: download.path().to_path_buf(),
    };
    let uri = "s3://snapshots/suspend/superseded?region=us-east-1".to_string();
    let err = SCOPED_RECEIVE
        .scope(
            transfer,
            crate::service::start::restore_staging::prepare_suspend_restore_dir(
                &svc,
                &row,
                id.clone(),
                Some(uri),
                None,
                None,
                None,
                true,
            ),
        )
        .await
        .expect_err("superseded remote checkpoint must be refused before staging");
    match err {
        RestoreError::AdmissionRejected(status) => {
            assert_eq!(status.code(), Code::FailedPrecondition, "{status}");
        }
        other => panic!("expected AdmissionRejected, got {other:?}"),
    }
    assert!(
        crate::db::restore_transfer_scope(&svc.db_conn().unwrap(), &id)
            .unwrap()
            .is_none(),
        "remote preflight refusal must not leave a stale in_place_restore scope"
    );
    assert_eq!(
        fs::read(root.join("instance/rootfs.ext4")).unwrap(),
        b"retained-rootfs"
    );
    assert_eq!(
        svc.lookup_sandbox(&id).unwrap().current_local_artifact_id,
        Some(pin)
    );

    // Matching remote metadata is admitted by the remote fence helper.
    let mut meta_e1 = sm(V2, Some(sem(&e1)));
    meta_e1.sandbox_id = id.clone();
    meta_e1.artifact_kind = Some(ArtifactKind::Full);
    refuse_superseded_snapshot_meta_with_node(&svc.node_manager, &row, &meta_e1)
        .await
        .expect("matching remote meta must be admitted");
}

#[tokio::test]
async fn pinned_upgrade_legacy_missing_artifact_id_is_retryable_and_encrypted_uses_runtime_json() {
    let (e0, e1) = environments();
    let root = tempfile::tempdir().unwrap();
    let pin = pplx_space_snapshot_model::LocalArtifactId::new();

    // Legacy `snapshot.json` missing `local_artifact_id` under a pinned upgrade
    // must be classified as retryable `WrongPin`, never final `Invalid`, even
    // when `runtime.json` disagrees.
    let sid = SandboxId::new().to_string();
    let snap = root.path().join(&sid).join("snapshot");
    fs::create_dir_all(&snap).unwrap();
    wj(&snap, "runtime.json", &sem(&e1));
    let mut legacy_meta = sm(V2, Some(sem(&e0)));
    legacy_meta.sandbox_id = sid.clone();
    legacy_meta.local_artifact_id = None;
    wj(&snap, "snapshot.json", &legacy_meta);
    let mut row = row_of(Some(&e0));
    row.id = sid.clone();
    row.current_local_artifact_id = Some(pin);
    match checkpoint_execution_metadata_for_sandbox(&row, root.path()).await {
        Err(Refusal::Retry(status)) => assert_eq!(status.code(), Code::FailedPrecondition),
        other => panic!("expected retryable WrongPin refusal, got {other:?}"),
    }

    // Volume-encrypted upgrade inspection reads `runtime.json` consistently
    // with `start_from_checkpoint`, ignoring conflicting `snapshot.json`.
    let esid = SandboxId::new().to_string();
    let esnap = root.path().join(&esid).join("snapshot");
    fs::create_dir_all(&esnap).unwrap();
    wj(&esnap, "runtime.json", &sem(&e0));
    let mut meta_e1 = sm(V2, Some(sem(&e1)));
    meta_e1.sandbox_id = esid.clone();
    meta_e1.local_artifact_id = Some(pin);
    wj(&esnap, "snapshot.json", &meta_e1);
    let mut erow = row_of(Some(&e0));
    erow.id = esid.clone();
    erow.volume_encryption = true;
    erow.current_local_artifact_id = Some(pin);
    let resolved = checkpoint_execution_metadata_for_sandbox(&erow, root.path())
        .await
        .expect("encrypted inspection must read runtime.json");
    assert_eq!(resolved.execution(), &e0);
}
