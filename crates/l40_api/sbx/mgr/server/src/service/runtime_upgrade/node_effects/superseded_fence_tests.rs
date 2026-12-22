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
async fn verified_start(
    svc: &SandboxManagerService,
    id: &str,
    uri: Option<&str>,
    source_node: Option<&str>,
    target: EnvironmentReference,
    pin: LocalArtifactId,
) -> tonic::Status {
    Box::pin(svc.start_sandbox_with_upgrade_authority(
        crate::proto::StartRequest {
            sandbox_id: id.to_owned(),
            checkpoint: Some("suspend".to_owned()),
            suspend_restore_storage_uri: uri.map(ToOwned::to_owned),
            suspend_restore_source_node: source_node.map(ToOwned::to_owned),
            ..Default::default()
        },
        false,
        crate::service::activation_support::IdentityFreeDirectActivationAuthority::LocalProducer,
        crate::service::start::StartAdmission {
            verified_target_checkpoint: Some((target, pin)),
            ..Default::default()
        },
    ))
    .await
    .unwrap_err()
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
async fn sidecar_decoding_symlink_provenance_and_required_pin() {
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
    let mut opts = Opts::for_suspend_sandbox(&rr, false);
    opts.required_pin = Some((rr.id.clone(), aid));
    assert_eq!(env(rs(root.path(), &rp, opts.clone()).unwrap()), e1e);
    opts.required_pin = Some((rr.id.clone(), LocalArtifactId::new()));
    assert!(matches!(
        rs(root.path(), &rp, opts),
        Err(SidecarErr::WrongPin(_))
    ));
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
    let mut ru_bad = ru;
    ru_bad.execution_metadata_undecodable = true;
    // Ordinary non-upgrade restore/adoption ignores unparseable saved execution metadata (matching main).
    chk(&ru_bad, true).await.unwrap();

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
async fn already_on_target_restore_fence_directional_and_pin_contracts() {
    let cat =
        CompiledEnvironment::cached_for_architecture(pplx_space_cpu_arch::Arch::X86_64).unwrap();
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
    let (e0_d2, e0_2, e1_d2, e1_2) = (
        e0_entry.definition().clone(),
        e0.clone(),
        e1_entry.definition().clone(),
        e1.clone(),
    );
    let e0_s = e0_ref.to_string();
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
                    (&e0_d2, &e0_2)
                } else {
                    (&e1_d2, &e1_2)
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
    let md = fs::read(root.join("metadata.json")).unwrap();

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

    assert_err(launch(&svc, &row, None).await, FP, "superseded");
    assert_err(
        launch(&svc, &row, Some((e1_ref, LocalArtifactId::new()))).await,
        FP,
        "required suspend artifact pin",
    );
    assert_err(
        launch(&svc, &row, Some((e1_ref, pin))).await,
        Code::Aborted,
        "sentinel-past-supersession-fence",
    );

    // Same environment reference with a differing pinned kernel digest must still be refused.
    let mut comps = e1.components().to_vec();
    comps[0].digest = Some(format!("sha256:{}", "c".repeat(64)).parse().unwrap());
    let custom_e1 = ExecutionMetadata::new(
        e1.runtime().clone(),
        e1.guest(),
        e1.state_format().cloned(),
        comps,
    )
    .unwrap()
    .with_environment(e1_ref);
    let mut row_custom_e1 = row.clone();
    row_custom_e1.execution_metadata = Some(custom_e1.clone());
    write_seed_metadata(&root, &row_custom_e1, &custom_e1);
    assert!(matches!(
        super::super::residual_saved_binding_admits_target_checkpoint(&row_custom_e1, e1_ref, &e1),
        Err(Refusal::FinalOn(..))
    ));
    assert_err(
        launch(&svc, &row_custom_e1, Some((e1_ref, pin))).await,
        FP,
        "incompatible execution components",
    );
    w(&root, "metadata.json", &md);

    // Reverse downgrade (`saved = E1`, pinned `E0` checkpoint, `target = E0`) must be refused.
    let (_, _, _) = seed_local_checkpoint(&svc, &s, pin, &e0);
    wj(&snap, "runtime.json", &sem(&e0));
    let mut row_e1 = row.clone();
    row_e1.execution_metadata = Some(e1.clone());
    assert!(matches!(
        super::super::residual_saved_binding_admits_target_checkpoint(&row_e1, e0_ref, &e0),
        Err(Refusal::FinalOn(..))
    ));
    assert_err(
        launch(&svc, &row_e1, Some((e0_ref, pin))).await,
        FP,
        "certified upgrade edge",
    );
    assert_err(launch(&svc, &row_e1, None).await, FP, "superseded");

    // Unparseable saved execution metadata is ignored on ordinary local restore (matching main),
    // while `AlreadyOnTarget` / `verified_target_checkpoint == Some` still refuses it.
    let (_t2, svc2, s2) = mk_svc(SandboxState::Suspended, None, Some(node.connector()));
    let pin2 = LocalArtifactId::new();
    let (root2, _, _) = seed_local_checkpoint(&svc2, &s2, pin2, &e0);
    let mut row_u = svc2.lookup_sandbox(&s2).unwrap();
    (
        row_u.template_hash,
        row_u.pool_template,
        row_u.current_local_artifact_id,
        row_u.execution_metadata,
        row_u.execution_metadata_undecodable,
    ) = (
        Some(format!("sha256:{}", "a".repeat(64))),
        Some("seed".into()),
        Some(pin2),
        None,
        true,
    );
    write_seed_metadata(&root2, &row_u, &e0);
    assert_err(
        launch(&svc2, &row_u, Some((e0_ref, pin2))).await,
        FP,
        "execution undecodable",
    );
    assert_err(
        launch(&svc2, &row_u, None).await,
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

    // Volume-encrypted and revoked-consumer full rollbacks are also refused before stop.
    set_enc(&svc, &s, 1);
    assert_err(
        rb(&svc, &s, "f-e1-snap", true).await,
        FP,
        "volume-encrypted",
    );
    set_enc(&svc, &s, 0);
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
    assert_eq!(cleanups.load(Ordering::SeqCst), 2);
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

    let read = |req: Option<(&str, LocalArtifactId)>, retry: Option<(&str, LocalArtifactId)>| {
        let mut o = Opts::for_suspend_sandbox(&row_of(None), false);
        o.required_pin = req.map(|(s, p)| (s.to_owned(), p));
        if let Some((s, p)) = retry {
            o.allow_absent_dir = true;
            o.retry_pin = Some((s.to_owned(), Some(p), Some(ArtifactOrigin::Suspend)));
        }
        read_checkpoint_execution_and_memory_with_options(dir.path(), &[], &o, false)
    };
    // Wrong pin/identity returns retryable `WrongPin`; matching pin stays final `Invalid`.
    for (req, retry) in [
        (Some((sid.as_str(), expected_pin)), None),
        (Some((other_sid.as_str(), actual_pin)), None),
        (None, Some((sid.as_str(), expected_pin))),
    ] {
        assert!(matches!(read(req, retry), Err(SidecarErr::WrongPin(_))));
    }
    for (req, retry) in [
        (Some((sid.as_str(), actual_pin)), None),
        (None, Some((sid.as_str(), actual_pin))),
    ] {
        assert!(matches!(read(req, retry), Err(SidecarErr::Invalid(_))));
    }
}

#[tokio::test]
async fn verified_target_checkpoint_refuses_remote_staging_before_touching_checkpoint_or_pin() {
    let (_e0, e1_exec) = environments();
    let e1_ref = e1_exec.environment().unwrap();
    let (_tmp, svc, s) = mk_svc(SandboxState::Suspended, None, None);
    let pin = LocalArtifactId::new();
    let (root, snap, orig) = seed_local_checkpoint(&svc, &s, pin, &e1_exec);
    svc.local_artifacts
        .adopt_suspended(&s, pin, &snap.to_string_lossy())
        .unwrap();
    let row = svc.lookup_sandbox(&s).unwrap();
    assert_eq!(row.current_local_artifact_id, Some(pin));
    write_seed_metadata(&root, &row, &e1_exec);
    let ruri = format!("s3://space-test/suspend_snapshots/{s}/other?region=us-east-1");
    let all_hints = [
        (Some(ruri.as_str()), Some("other-node")),
        (Some(ruri.as_str()), None),
        (None, None),
    ];
    let two_hints = [(Some(ruri.as_str()), Some("other-node")), (None, None)];
    let check_all =
        async |hints: &[(Option<&str>, Option<&str>)], p: LocalArtifactId, c: Code, msg: &str| {
            for &(u, src) in hints {
                assert_err(verified_start(&svc, &s, u, src, e1_ref, p).await, c, msg);
                assert_eq!(fs::read(snap.join("snapshot.json")).unwrap(), orig);
                let after = svc.lookup_sandbox(&s).unwrap();
                assert!(
                    after.current_local_artifact_id == Some(pin)
                        && after.state.is_unowned(SandboxState::Suspended)
                );
            }
        };

    let (tm, ok) = ("GetTemplate", Code::Internal);
    check_all(&all_hints, LocalArtifactId::new(), FP, "decided target").await;
    check_all(&all_hints, pin, ok, tm).await;
    fs::remove_file(root.join("instance/rootfs.ext4")).unwrap();
    check_all(&two_hints, pin, FP, "cannot stage").await;
    w(&root.join("instance"), "rootfs.ext4", b"x");
    fs::remove_file(snap.join("vmstate")).unwrap();
    for a in crate::snapshot_upload::encrypted_vm_artifacts() {
        w(&root.join("instance"), a.local_name, b"luks");
    }
    check_all(&two_hints, pin, FP, "cannot stage").await;

    let absent = SandboxId::new().to_string();
    assert_err(
        verified_start(&svc, &absent, Some(&ruri), Some("other-node"), e1_ref, pin).await,
        FP,
        "decided target",
    );
    assert!(matches!(svc.lookup_sandbox(&absent), Err(st) if st.code() == Code::NotFound));
}

#[tokio::test]
async fn retried_remote_direct_wake_after_interrupted_staging_restores_locally() {
    let (_e0, e1_exec) = environments();
    let e1_ref = e1_exec.environment().unwrap();
    let (_tmp, svc, s) = mk_svc(SandboxState::Restoring, None, None);
    let pin = LocalArtifactId::new();
    let (root, snap, orig) = seed_local_checkpoint(&svc, &s, pin, &e1_exec);
    db::publish_restored_suspended_artifact(
        &svc.db.lock().unwrap(),
        &s,
        pin,
        &snap.to_string_lossy(),
    )
    .unwrap();
    let row = svc.lookup_sandbox(&s).unwrap();
    assert!(
        row.state.is_unowned(SandboxState::Suspended) && row.current_local_artifact_id == Some(pin)
    );
    write_seed_metadata(&root, &row, &e1_exec);

    let ruri = format!("s3://space-test/suspend_snapshots/{s}/staged?region=us-east-1");
    let this_node = crate::service::test_options::test_node_id().to_string();
    let other_node = format!("other-node-{}", uuid::Uuid::now_v7());
    let op_id = crate::db::RuntimeUpgradeOperationId::from_uuid(uuid::Uuid::now_v7()).to_string();
    Box::pin(svc.stage_missing_checkpoint(crate::proto::StartRequest {
        sandbox_id: s.clone(),
        checkpoint: Some("suspend".into()),
        suspend_restore_storage_uri: Some(ruri.clone()),
        suspend_restore_source_node: Some(other_node.clone()),
        ..Default::default()
    }))
    .await
    .unwrap();

    let wake_err = |src: Option<&str>, cp: Option<LocalArtifactId>| {
        let req = crate::service::activation_support::internal_request(crate::proto::WakeRequest {
            sandbox_id: s.clone(),
            blocking: true,
            start_context: Some(crate::proto::WakeStartContext {
                route_identity: Some(crate::proto::SpaceApiRouteIdentity {
                    sandbox_id: Some(s.clone()),
                    route_generation: Some(1),
                    current_node_id: Some(this_node.clone()),
                    substrate_kind: crate::proto::SandboxSubstrateKind::Direct as i32,
                    execution_generation: Some(1),
                    ..Default::default()
                }),
                suspend_restore_storage_uri: Some(ruri.clone()),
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
            assert_eq!(
                svc.lookup_sandbox(s).unwrap().current_local_artifact_id,
                Some(pin)
            );
            err
        }
    };

    let (tm, ok) = ("GetTemplate", Code::Internal);
    assert!(svc.lookup_sandbox(&s).unwrap().node_execution_id.is_some());
    for src in [Some(other_node.as_str()), None] {
        assert_err(wake_err(src, Some(pin)).await, ok, tm);
    }
    crate::db::test_fixtures::other_release::failure_reason(
        &svc.db.lock().unwrap(),
        &s,
        "cross-node restore artifact staging failed: transient s3 error",
    );
    assert_err(wake_err(Some(&other_node), Some(pin)).await, ok, tm);
    for wp in [Some(LocalArtifactId::new()), None] {
        assert_eq!(wake_err(Some(&other_node), wp).await.code(), FP);
    }
    {
        let db = svc.db.lock().unwrap();
        let ms = db::CleanupCompletion::MarkSuspended;
        db::upsert_sandbox_execution_metadata(&db, &s, &e1_exec).unwrap();
        db::mark_cleanup_required(&db, &s, true, ms, "restore readiness failed").unwrap();
        db::complete_row_intent_cleanup(&db, &s, ms, None).unwrap();
    }
    let rb = svc.lookup_sandbox(&s).unwrap();
    assert!(
        rb.state.is_unowned(SandboxState::Suspended)
            && rb.current_local_artifact_id == Some(pin)
            && rb.failure_reason.is_none()
            && rb.execution_metadata.is_some()
    );
    for src in [Some(other_node.as_str()), None] {
        assert_err(wake_err(src, Some(pin)).await, FP, "cannot stage");
    }
    assert_err(
        verified_start(&svc, &s, None, None, e1_ref, pin).await,
        ok,
        tm,
    );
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
    w(&inst, "cow.luks", b"cow");
    w(&inst, "snapshot.luks", b"snap");
    assert!(c(true) && !c(false));
    w(&inst, "snapshot.luks", b"");
    assert!(!c(true));
    w(&inst, "snapshot.luks", b"snap");
    w(&snap, "cow.luks", b"partial-cow");
    assert!(!c(true));
    w(&snap, "snapshot.luks", b"");
    assert!(!c(true));
    w(&snap, "snapshot.luks", b"staged-snap");
    assert!(c(true));
    w(&snap, "vmstate", b"v");
    w(&snap, "memory", b"");
    assert!(!c(false));
    w(&snap, "memory", b"m");
    assert!(c(false));
    #[cfg(unix)]
    {
        let alias = tmp.path().join("memory-hardlink");
        fs::hard_link(snap.join("memory"), &alias).unwrap();
        assert!(!c(false));
        fs::remove_file(&alias).unwrap();
        assert!(c(false));
        let real = tmp.path().join("real-vmstate");
        w(tmp.path(), "real-vmstate", b"v");
        fs::remove_file(snap.join("vmstate")).unwrap();
        std::os::unix::fs::symlink(&real, snap.join("vmstate")).unwrap();
        assert!(!c(false));
    }
    fs::remove_dir_all(&snap).unwrap();
    fs::write(&snap, b"not-a-dir").unwrap();
    assert!(!c(true));
}
