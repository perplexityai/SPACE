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
                    Some(e) if e == p_ref => {
                        resp(&p_d2, &p2, ExecutionEnvironmentSelection::Restore)
                    }
                    Some(e) if e == cb_ref => {
                        resp(&cb_d2, &cb2, ExecutionEnvironmentSelection::ColdBoot)
                    }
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
    fp(chk(&ru_bad, true).await);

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
        .find_map(|from| {
            from.upgrade_targets().iter().find_map(|target_ref| {
                let to = cat
                    .iter()
                    .find(|entry| entry.definition().reference() == *target_ref)?;
                (from.runtime_ordering_key() < to.runtime_ordering_key()).then_some((from, to))
            })
        })
        .expect("compiled catalog must contain a forward certified upgrade edge");
    let (e0, e1) = (
        e0_entry.definition().execution_requirements().unwrap(),
        e1_entry.definition().execution_requirements().unwrap(),
    );
    let (e0_ref, e1_ref) = (e0.environment().unwrap(), e1.environment().unwrap());
    let (e0_d, e1_d) = (e0_entry.definition().clone(), e1_entry.definition().clone());
    let (e0_d2, e0_2, e1_d2, e1_2) = (e0_d, e0.clone(), e1_d, e1.clone());
    let e0_s = e0_ref.to_string();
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
            move |req: ResolveExecutionEnvironmentRequest| {
                let env = match &req.compatible {
                    Some(Compatible::RestoreSource(s)) => s.environment.as_deref(),
                    _ => req.reference.as_deref(),
                };
                let (d, e) = if env == Some(e0_s.as_str()) {
                    (&e0_d2, &e0_2)
                } else {
                    (&e1_d2, &e1_2)
                };
                Ok(ResolveExecutionEnvironmentResponse {
                    definition: Some(d.into()),
                    execution: Some(e.into()),
                    accepted_selection: ExecutionEnvironmentSelection::Restore as i32,
                })
            },
        )
        .unary("Allocate", |_: AllocateRequest| {
            Err::<AllocateResponse, _>(tonic::Status::aborted("sentinel-past-supersession-fence"))
        })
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
    (meta.sandbox_id, meta.local_artifact_id) = (s.clone(), Some(pin));
    (meta.artifact_kind, meta.artifact_origin) =
        (Some(ArtifactKind::Full), Some(ArtifactOrigin::Suspend));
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
        err_wrong_pin
            .message()
            .contains("required suspend artifact pin"),
        "{err_wrong_pin}"
    );
    let err_verified = launch(&svc, &row, Some((e1_ref, pin))).await;
    assert_eq!(err_verified.code(), Code::Aborted, "{err_verified}");
    assert!(
        err_verified
            .message()
            .contains("sentinel-past-supersession-fence"),
        "{err_verified}"
    );

    // Same environment reference with a differing pinned kernel digest must still be refused.
    let mut custom_e1_components = e1.components().to_vec();
    custom_e1_components[0].digest = Some(format!("sha256:{}", "c".repeat(64)).parse().unwrap());
    let custom_e1 = ExecutionMetadata::new(
        e1.runtime().clone(),
        e1.guest(),
        e1.state_format().cloned(),
        custom_e1_components,
    )
    .unwrap()
    .with_environment(e1_ref);
    let mut row_custom_e1 = row.clone();
    row_custom_e1.execution_metadata = Some(custom_e1.clone());
    let custom_md = crate::service::tail_support::sandbox_artifact_metadata_json(
        &row_custom_e1,
        custom_e1,
        None,
        None,
    )
    .unwrap();
    w(&root, "metadata.json", custom_md.as_bytes());
    assert!(matches!(
        super::super::residual_saved_binding_admits_target_checkpoint(&row_custom_e1, e1_ref, &e1),
        Err(Refusal::FinalOn(..))
    ));
    let err_kernel_mismatch = launch(&svc, &row_custom_e1, Some((e1_ref, pin))).await;
    assert_eq!(err_kernel_mismatch.code(), FP, "{err_kernel_mismatch}");
    assert!(
        err_kernel_mismatch
            .message()
            .contains("incompatible execution components"),
        "{err_kernel_mismatch}"
    );
    w(&root, "metadata.json", md.as_bytes());

    // Reverse downgrade (`saved = E1`, pinned `E0` checkpoint, `target = E0`) must be refused.
    wj(&snap, "runtime.json", &sem(&e0));
    meta.execution = Some(sem(&e0));
    wj(&snap, "snapshot.json", &meta);
    let mut row_e1 = row.clone();
    row_e1.execution_metadata = Some(e1.clone());
    assert!(matches!(
        super::super::residual_saved_binding_admits_target_checkpoint(&row_e1, e0_ref, &e0),
        Err(Refusal::FinalOn(..))
    ));
    let err_downgrade = launch(&svc, &row_e1, Some((e0_ref, pin))).await;
    assert_eq!(err_downgrade.code(), FP, "{err_downgrade}");
    assert!(
        err_downgrade.message().contains("certified upgrade edge"),
        "{err_downgrade}"
    );
}
