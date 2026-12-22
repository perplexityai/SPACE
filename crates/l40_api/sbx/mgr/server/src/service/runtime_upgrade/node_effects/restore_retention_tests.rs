//! Reader-only restore-upgrade retention tests.

use std::collections::HashSet;
use std::fs;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, atomic::AtomicUsize, atomic::Ordering::SeqCst};

use pplx_space_node_mgr_client::proto::{CleanupSandboxRequest, CleanupSandboxResponse};
use pplx_space_sandbox_model::{
    SandboxActivationAttemptId as AttemptId, SandboxId, SandboxQuarantineReasonCode as ReasonCode,
};
use pplx_space_sbx_mgr_client::{
    self as client, RESTORE_UPGRADE_RETAINED_BACKUP as MARKER,
    is_retained_filesystem_only_copy_status as is_retained,
};
use pplx_space_snapshot_model::LocalArtifactId;
use tokio_stream::{StreamExt as _, wrappers::UnixListenerStream};
use tonic::{Code, Status};

use crate::db::{
    self, QuarantinedEvictionClaim, SUSPEND_CAPTURE_UNRESOLVED,
    SUSPEND_PUBLISH_FAILED_NO_ARTIFACT_RUNTIME_GONE as LEGACY_PUBLISH,
    SandboxEraseSafety as EraseSafety,
};
use crate::node_manager_transport::fake::{FakeNodeManager, ServedNodeManager};
use crate::proto::{DeleteRequest, StateRequest, sandbox_manager_server::SandboxManagerServer};
use crate::service::activation_support::internal_request;
use crate::service::cleanup::CleanupAdmissionError;
use crate::service::eviction::{
    EvictionClaim, RESTORE_UPGRADE_BACKUP_PREFIX as PREFIX, SnapshotDrainHold,
    inspect_eviction_snapshots, is_pre_claim_eviction_inspection_error,
    is_unrecorded_user_snapshot,
};
use crate::service::{SandboxManagerService, SandboxManagerServiceOptions};
use crate::state::SandboxState;

const DISK: &[u8] = b"e0-plaintext-rootfs-contents-v0";

fn del_req(id: &str, blocking: bool, reason: Option<&str>) -> DeleteRequest {
    DeleteRequest {
        sandbox_id: id.into(),
        blocking,
        discard_retained_filesystem_reason: reason.map(str::to_string),
        ..Default::default()
    }
}

struct H {
    _tmp: tempfile::TempDir,
    cache: PathBuf,
    _node: ServedNodeManager,
    cleanups: Arc<Mutex<Vec<CleanupSandboxRequest>>>,
    svc: SandboxManagerService,
    id: String,
    artifact: LocalArtifactId,
}

impl H {
    fn new() -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let (cache, conn) = (tmp.path().join("cache"), db::test_conn());
        let (id, artifact) = (SandboxId::new().to_string(), LocalArtifactId::new());
        db::fixture::insert_test_sandbox(&conn, &id, SandboxState::Suspended);
        let snap = cache.join(&id).join("snapshot");
        fs::create_dir_all(&snap).unwrap();
        db::adopt_suspended_local_artifact(&conn, &id, artifact, &snap.to_string_lossy()).unwrap();
        let cleanups = Arc::new(Mutex::new(Vec::new()));
        let rec = Arc::clone(&cleanups);
        let node = FakeNodeManager::default()
            .unary("CleanupSandbox", move |req: CleanupSandboxRequest| {
                rec.lock().unwrap().push(req);
                Ok(CleanupSandboxResponse::default())
            })
            .serve();
        let mut opts = SandboxManagerServiceOptions::for_test_in(tmp.path());
        opts.node_manager = node.connector();
        opts.create_cache_dir = Some(cache.clone());
        opts.sandbox_runtime_live = Arc::new(|_| false);
        let svc = SandboxManagerService::new_with_options(conn, opts);
        Self {
            _tmp: tmp,
            cache,
            _node: node,
            cleanups,
            svc,
            id,
            artifact,
        }
    }

    fn snaps(&self) -> PathBuf {
        self.cache.join(&self.id).join("snapshots")
    }

    fn backup(&self, attempt: AttemptId) -> (String, PathBuf) {
        let name = format!("{PREFIX}{attempt}");
        let dir = self.snaps().join(&name);
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("rootfs.ext4"), DISK).unwrap();
        (name, dir)
    }

    fn seed(&self, state: &str, reason: Option<&str>) {
        let q = "UPDATE sandboxes SET state=?1, cleanup_state=NULL, failure_reason=?2 WHERE id=?3";
        self.svc
            .db_conn()
            .unwrap()
            .execute(q, (state, reason, &self.id))
            .unwrap();
    }

    async fn del(&self, reason: Option<&str>) -> Result<(), Status> {
        self.svc
            .delete(internal_request(del_req(&self.id, true, reason)))
            .await
            .map(|_| ())
    }

    async fn evict_err(&self, claim: EvictionClaim, u: Option<&str>) -> Status {
        self.svc
            .evict_local_sandbox(&self.id, claim, u)
            .await
            .unwrap_err()
    }
}

#[test]
fn restore_upgrade_old_vs_new_reader_and_quarantine_reason() {
    let ret = EraseSafety::RetainedFilesystemOnlyCopy;
    let old = |s: SandboxState, r: Option<&str>| {
        let dead = matches!(s, SandboxState::Quarantined | SandboxState::Failed);
        let leg = matches!(r, Some(LEGACY_PUBLISH | SUSPEND_CAPTURE_UNRESOLVED));
        if dead && leg { ret } else { EraseSafety::Safe }
    };
    let new = |s, r: Option<&str>| db::sandbox_erase_safety(s, None, r);
    for s in [SandboxState::Quarantined, SandboxState::Failed] {
        for legacy in [LEGACY_PUBLISH, SUSPEND_CAPTURE_UNRESOLVED] {
            assert_eq!((old(s, Some(legacy)), new(s, Some(legacy))), (ret, ret));
        }
        for suffix in ["", ": detail", "; detail", " detail"] {
            let r = format!("{MARKER}{suffix}");
            assert_eq!(
                (old(s, Some(&r)), new(s, Some(&r))),
                (EraseSafety::Safe, ret)
            );
        }
        assert_eq!(
            new(s, Some("restore_upgrade_retained_backup_extra")),
            EraseSafety::Safe
        );
    }

    // Quarantine reason classification stays distinct from suspend-publication failure.
    let conn = db::test_conn();
    for (reason, expected) in [
        (LEGACY_PUBLISH, ReasonCode::SuspendSnapshotPublicationFailed),
        (MARKER, ReasonCode::RuntimeProbeInconsistent),
    ] {
        let (id, q) = (
            SandboxId::new().to_string(),
            db::CleanupCompletion::Quarantine,
        );
        db::fixture::insert_test_sandbox(&conn, &id, SandboxState::Suspended);
        let artifact = LocalArtifactId::new();
        db::adopt_suspended_local_artifact(&conn, &id, artifact, "/tmp/snap").unwrap();
        db::mark_cleanup_required(&conn, &id, true, q, reason).unwrap();
        db::complete_row_intent_cleanup_for_job(&conn, &id, q, None, None, None).unwrap();
        let sql = "SELECT reason_code FROM sandbox_quarantine_state WHERE sandbox_id = ?1";
        let code: String = conn.query_row(sql, [&id], |r| r.get(0)).unwrap();
        assert_eq!(code, expected.as_str());
    }
}

#[tokio::test]
async fn restore_upgrade_retention_blocks_eviction_drain_and_ordinary_delete() {
    let (h, attempt) = (H::new(), AttemptId::new());
    let sql = "UPDATE local_artifacts SET backup_completed_at='2026-12-18T12:00:00Z' WHERE local_artifact_id=?1";
    h.svc
        .db_conn()
        .unwrap()
        .execute(sql, [&h.artifact.to_string()])
        .unwrap();
    let (backup, backup_dir) = h.backup(attempt);

    // Suspended row with backup refuses eviction; ordinary Delete skips snapshots/ I/O.
    let pinned = EvictionClaim::SuspendedPinned(Some(h.artifact));
    let se = h.evict_err(pinned.clone(), None).await;
    assert!(is_retained(&se) && !se.message().contains("discard delete"));
    // Coexisting backup and unrecorded user snapshot stay observable together
    // on a suspended row (without row-level retention masking disk inspection),
    // and an unreadable user snapshot still fails closed even when a backup is present.
    let snaps = h.snaps();
    let coexisting = snaps.join("d-manual-coexisting");
    fs::create_dir_all(&coexisting).unwrap();
    let (found_backup, found_unrecorded) =
        inspect_eviction_snapshots(&snaps, Some(&HashSet::new())).unwrap();
    assert_eq!(found_backup.as_deref(), Some(backup.as_str()));
    assert_eq!(found_unrecorded, vec!["d-manual-coexisting".to_string()]);
    assert_eq!(
        h.svc.snapshot_drain_hold(&h.id).unwrap(),
        Some(SnapshotDrainHold::RetainedRestoreUpgradeBackupAndUnrecordedUserSnapshots)
    );
    let combined_evict_err = h.evict_err(pinned.clone(), None).await;
    assert!(is_retained(&combined_evict_err));
    assert!(
        crate::service::eviction::is_unrecorded_snapshot_refusal(&combined_evict_err),
        "combined eviction refusal must keep unrecorded snapshot metadata: {combined_evict_err:?}"
    );
    assert!(
        combined_evict_err.message().contains(&backup)
            && combined_evict_err.message().contains("d-manual-coexisting"),
        "combined eviction refusal must name both holds: {combined_evict_err:?}"
    );
    crate::service::grpc_spaced_process_snapshots::fail_snapshot_metadata(coexisting.clone());
    inspect_eviction_snapshots(&snaps, Some(&HashSet::new())).unwrap_err();
    assert_eq!(
        h.svc.snapshot_drain_hold(&h.id).unwrap_err().code(),
        tonic::Code::Unavailable
    );
    fs::remove_dir(&coexisting).unwrap();
    assert_eq!(
        h.svc.snapshot_drain_hold(&h.id).unwrap(),
        Some(SnapshotDrainHold::RetainedRestoreUpgradeBackup)
    );
    let sus = H::new();
    sus.backup(attempt);
    sus.del(None).await.unwrap();
    assert!(sus.svc.lookup_sandbox(&sus.id).is_err());

    // Quarantined row with marker: eviction, naming/symlink, drain hold, ordinary Delete, discard.
    h.seed("quarantined", Some(&format!("{MARKER}: cold boot failed")));
    let row = h.svc.lookup_sandbox(&h.id).unwrap();
    assert_eq!(row.erase_safety(), EraseSafety::RetainedFilesystemOnlyCopy);
    let qclaim = db::claim_quarantined_sandbox_for_eviction(&h.svc.db_conn().unwrap(), &h.id, "t");
    assert_eq!(
        qclaim.unwrap(),
        QuarantinedEvictionClaim::RetainedFilesystemOnlyCopy
    );
    let del_err = h.del(None).await.unwrap_err();
    assert_eq!(del_err.code(), Code::FailedPrecondition);
    assert!(is_retained(&del_err) && del_err.message().contains("restore-upgrade retention hold"));
    let e_q = h
        .evict_err(EvictionClaim::Quarantined, Some(&row.updated_at))
        .await;
    assert!(is_retained(&e_q) && is_retained(&h.evict_err(pinned, None).await));

    fs::create_dir_all(snaps.join("d-operation-other-internal")).unwrap();
    assert!(!is_unrecorded_user_snapshot(&snaps, &backup, &HashSet::new()).unwrap());
    assert!(
        !is_unrecorded_user_snapshot(&snaps, "d-operation-other-internal", &HashSet::new())
            .unwrap()
    );
    assert!(
        inspect_eviction_snapshots(&snaps, None)
            .unwrap()
            .0
            .is_some()
    );
    for (name, ok) in [
        (PREFIX, false),
        ("d-operation-restore-upgrade-manual", false),
        (
            "d-operation-restore-upgrade-0193D1F4-6A2B-7C3D-8E4F-000000000001",
            false,
        ),
        (
            "d-operation-restore-upgrade-019a0000-0000-7000-8000-000000000001",
            true,
        ),
    ] {
        assert_eq!(
            crate::service::eviction::is_restore_upgrade_backup_name(name),
            ok
        );
    }
    symlink(&snaps, h.cache.join("symlink-snapshots")).unwrap();
    assert!(
        inspect_eviction_snapshots(&h.cache.join("symlink-snapshots"), None)
            .unwrap()
            .0
            .is_none()
    );

    assert_eq!(fs::read(backup_dir.join("rootfs.ext4")).unwrap(), DISK);
    h.del(Some("operator verified recovery")).await.unwrap();
    assert!(h.svc.lookup_sandbox(&h.id).is_err());
    assert!(
        h.cleanups
            .lock()
            .unwrap()
            .iter()
            .any(|r| r.sandbox_id == h.id && !r.keep_filesystem)
    );

    // Retained Failed row refuses ordinary Delete and allows explicit operator discard.
    let (failed, failed_reason) = (H::new(), format!("{MARKER}: interrupted"));
    failed.seed("failed", Some(&failed_reason));
    fs::create_dir_all(failed.snaps().join("d-manual-unrecorded")).unwrap();
    assert_eq!(
        failed.svc.snapshot_drain_hold(&failed.id).unwrap(),
        Some(SnapshotDrainHold::UnrecordedUserSnapshots)
    );
    assert!(is_retained(&failed.del(None).await.unwrap_err()));
    failed.del(Some("operator-discard")).await.unwrap();
    assert!(failed.svc.lookup_sandbox(&failed.id).is_err());
    assert!(
        failed
            .cleanups
            .lock()
            .unwrap()
            .iter()
            .any(|r| r.sandbox_id == failed.id && !r.keep_filesystem)
    );

    // Suspending row emits SuspendPublicationPending and refuses discard; missing row refuses discard.
    let pending = H::new();
    fs::create_dir_all(pending.snaps().parent().unwrap()).unwrap();
    fs::write(pending.snaps(), b"not-a-dir").unwrap();
    pending.seed("suspending", None);
    assert!(client::is_suspend_publication_pending_status(
        &pending.del(None).await.unwrap_err()
    ));
    assert_eq!(
        pending.del(Some("op")).await.unwrap_err().code(),
        Code::FailedPrecondition
    );

    let orphan = H::new();
    let (_, orphan_dir) = orphan.backup(AttemptId::new());
    db::delete_sandbox(&orphan.svc.db_conn().unwrap(), &orphan.id).unwrap();
    let res = orphan
        .svc
        .admit_retained_filesystem_discard(orphan.id.parse().unwrap(), true)
        .await;
    assert!(matches!(
        res,
        Err(CleanupAdmissionError::DiscardNotApplicable { .. })
    ));
    assert_eq!(fs::read(orphan_dir.join("rootfs.ext4")).unwrap(), DISK);
    assert!(orphan.cleanups.lock().unwrap().is_empty());

    // Unreadable snapshots/ never masks a durable retention refusal, and pre-claim
    // inspection errors on non-retained rows stay distinct from claimed cleanup failures.
    let bad = H::new();
    fs::create_dir_all(bad.snaps().parent().unwrap()).unwrap();
    fs::write(bad.snaps(), b"not-a-dir").unwrap();
    bad.seed("quarantined", Some(MARKER));
    let bu = bad.svc.lookup_sandbox(&bad.id).unwrap().updated_at;
    assert!(is_retained(
        &bad.evict_err(EvictionClaim::Quarantined, Some(&bu)).await
    ));
    bad.seed("quarantined", Some("ordinary failure"));
    let bu = bad.svc.lookup_sandbox(&bad.id).unwrap().updated_at;
    let pre = bad.evict_err(EvictionClaim::Quarantined, Some(&bu)).await;
    assert!(is_pre_claim_eviction_inspection_error(&pre) && pre.metadata().is_empty());
    assert_eq!(
        bad.svc.lookup_sandbox(&bad.id).unwrap().state.lifecycle(),
        SandboxState::Quarantined
    );
}

#[tokio::test]
async fn quarantined_eviction_claim_maps_mid_flight_retention_to_typed_status() {
    let h = H::new();
    h.seed("quarantined", Some("ordinary failure"));
    let updated_at = h.svc.lookup_sandbox(&h.id).unwrap().updated_at;
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    *h.svc.auto_lifecycle.eviction_claim_barrier.lock().unwrap() = Some(Arc::clone(&barrier));
    let svc = h.svc.clone();
    let id = h.id.clone();
    let expected_updated_at = updated_at.clone();
    let eviction = tokio::spawn(async move {
        svc.evict_local_sandbox(&id, EvictionClaim::Quarantined, Some(&expected_updated_at))
            .await
    });

    // Past the initial row-retention check and snapshot scan, right before
    // `claim_quarantined_sandbox_for_eviction`.
    tokio::time::timeout(std::time::Duration::from_secs(10), barrier.wait())
        .await
        .expect("quarantined eviction reaches its claim barrier");
    h.svc
        .db_conn()
        .unwrap()
        .execute(
            "UPDATE sandboxes SET failure_reason = ?1 WHERE id = ?2",
            (MARKER, &h.id),
        )
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), barrier.wait())
        .await
        .expect("quarantined eviction resumes into claim");

    let err = tokio::time::timeout(std::time::Duration::from_secs(10), eviction)
        .await
        .expect("quarantined eviction answers")
        .unwrap()
        .expect_err("mid-flight retention must refuse quarantine claim");
    assert!(is_retained(&err), "{err}");
    assert!(err.message().contains("discard delete"), "{err}");
    assert_eq!(
        h.svc.lookup_sandbox(&h.id).unwrap().state.lifecycle(),
        SandboxState::Quarantined
    );
    assert!(h.cleanups.lock().unwrap().is_empty());
}

#[tokio::test]
async fn single_connection_discard_refuses_redial_after_server_swap() {
    use tonic::service::interceptor::InterceptedService;
    let spawn = |svc, sock: &Path, acc: Arc<AtomicUsize>| {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let inc =
            UnixListenerStream::new(tokio::net::UnixListener::bind(sock).unwrap()).map(move |c| {
                acc.fetch_add(1, SeqCst);
                c
            });
        let peer = pplx_space_uds_peer_auth::PeerIdentity::new(0, 0, None);
        let isvc = InterceptedService::new(
            SandboxManagerServer::new(svc),
            move |mut r: tonic::Request<()>| {
                r.extensions_mut().insert(peer.clone());
                Ok(r)
            },
        );
        let srv = tonic::transport::Server::builder().add_service(isvc);
        (
            tx,
            tokio::spawn(srv.serve_with_incoming_shutdown(inc, async move {
                let _ = rx.await;
            })),
        )
    };
    let (a, sockets) = (H::new(), tempfile::tempdir().unwrap());
    a.seed("quarantined", Some(MARKER));
    let sock = sockets.path().join("sbx-mgr.sock");
    let (stop_a, task_a) = spawn(a.svc.clone(), &sock, Arc::new(AtomicUsize::new(0)));
    let st = |id: &str| StateRequest {
        sandbox_ids: vec![id.into()],
    };
    let mut pinned = client::connect_single_connection_at(&sock).await.unwrap();
    let resp = pinned.state(st(&a.id)).await.unwrap();
    assert!(client::response_supports_restore_upgrade_retention(
        resp.metadata()
    ));
    let _ = stop_a.send(());
    task_a.await.unwrap().unwrap();
    let _ = fs::remove_file(&sock);
    let (b, b_acc) = (H::new(), Arc::new(AtomicUsize::new(0)));
    let (stop_b, task_b) = spawn(b.svc.clone(), &sock, Arc::clone(&b_acc));
    let err = pinned
        .delete(del_req(&a.id, false, Some("op")))
        .await
        .unwrap_err();
    assert_eq!((err.code(), b_acc.load(SeqCst)), (Code::Unavailable, 0));
    let _ = stop_b.send(());
    task_b.await.unwrap().unwrap();
}
