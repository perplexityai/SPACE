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
use crate::service::cleanup::{CleanupAdmissionError, SynchronousCleanupRequest};
use crate::service::eviction::{
    EvictionClaim, RESTORE_UPGRADE_BACKUP_PREFIX as PREFIX, SnapshotDrainHold,
    has_unretired_restore_upgrade_backup as has_backup, is_pre_claim_eviction_inspection_error,
    is_unrecorded_user_snapshot,
};
use crate::service::{SandboxManagerService, SandboxManagerServiceOptions};
use crate::state::{CleanupState, SandboxState};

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
    fail_cleanup: Arc<Mutex<Option<Status>>>,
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
        let fail_cleanup: Arc<Mutex<Option<Status>>> = Arc::new(Mutex::new(None));
        let (rec, fail) = (Arc::clone(&cleanups), Arc::clone(&fail_cleanup));
        let node = FakeNodeManager::default()
            .unary("CleanupSandbox", move |req: CleanupSandboxRequest| {
                rec.lock().unwrap().push(req);
                if let Some(status) = fail.lock().unwrap().clone() {
                    return Err(status);
                }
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
            fail_cleanup,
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
    fn exec(&self, sql: &str) {
        self.svc
            .db_conn()
            .unwrap()
            .execute(sql, [&self.id])
            .unwrap();
    }
    async fn del(&self, reason: Option<&str>) -> Result<(), Status> {
        self.svc
            .delete(internal_request(del_req(&self.id, true, reason)))
            .await
            .map(|_| ())
    }
    async fn stop(&self) -> Result<(), Status> {
        let id = self.id.parse().unwrap();
        self.svc
            .admit_selected_cleanup(
                id,
                db::CleanupCompletion::MarkStopped,
                true,
                false,
                None,
                false,
            )
            .await
            .map(|_| ())
            .map_err(CleanupAdmissionError::into_status)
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
    let conn = db::test_conn();
    for (reason, expected) in [
        (LEGACY_PUBLISH, ReasonCode::SuspendSnapshotPublicationFailed),
        (MARKER, ReasonCode::RuntimeProbeInconsistent),
    ] {
        let (id, q) = (
            SandboxId::new().to_string(),
            db::CleanupCompletion::Quarantine,
        );
        db::fixture::insert_test_sandbox(&conn, &id, SandboxState::Stopping);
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
    let sus = H::new();
    sus.backup(attempt);
    sus.del(None).await.unwrap();
    assert!(sus.svc.lookup_sandbox(&sus.id).is_err());

    // Quarantined row with marker: eviction, naming/symlink, drain hold, State header, discard.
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

    let snaps = h.snaps();
    fs::create_dir_all(snaps.join("d-operation-other-internal")).unwrap();
    assert!(!is_unrecorded_user_snapshot(&snaps, &backup, &HashSet::new()).unwrap());
    assert!(has_backup(&snaps).unwrap());
    assert_eq!(
        h.svc.snapshot_drain_hold(&h.id).unwrap(),
        Some(SnapshotDrainHold::RetainedRestoreUpgradeBackup)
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
    assert!(!has_backup(&h.cache.join("symlink-snapshots")).unwrap());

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

    // Retained Failed row refuses Stop and ordinary Delete; malformed row still decodes narrowly.
    let (failed, failed_reason) = (H::new(), format!("{MARKER}: interrupted"));
    failed.seed("failed", Some(&failed_reason));
    fs::create_dir_all(failed.snaps().join("d-manual-unrecorded")).unwrap();
    assert_eq!(
        failed.svc.snapshot_drain_hold(&failed.id).unwrap(),
        Some(SnapshotDrainHold::UnrecordedUserSnapshots)
    );
    assert!(is_retained(&failed.del(None).await.unwrap_err()));
    failed.exec("UPDATE sandboxes SET process_env_json='{\"bad\":1}', space_api_route_execution_generation=0 WHERE id=?1");
    assert!(is_retained(&failed.stop().await.unwrap_err()));
    let got = db::read::sandbox_view(&failed.svc.db_conn().unwrap(), &failed.id)
        .retained_filesystem_failure_reason()
        .unwrap();
    assert_eq!(got, Some(Some(failed_reason.clone())));
    failed.seed("failed", Some("ordinary failure"));
    failed.stop().await.unwrap();
    failed.exec("UPDATE sandboxes SET process_env_json='{}', space_api_route_execution_generation=1 WHERE id=?1");
    failed.seed("failed", Some(&failed_reason));
    failed.del(Some("operator-discard")).await.unwrap();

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

    // Pending quarantine cleanup with marker refuses Delete/Stop, rejects non-terminal discard,
    // and preserves the retention marker across failed node cleanup attempts and retry completion.
    let pend = H::new();
    let q = db::CleanupCompletion::Quarantine;
    {
        let conn = pend.svc.db_conn().unwrap();
        db::mark_cleanup_required(&conn, &pend.id, true, q, MARKER).unwrap();
        db::mark_cleanup_required(&conn, &pend.id, true, q, "startup recovery").unwrap();
    }
    let _held = Arc::clone(&pend.svc.cleanup_sem)
        .acquire_many_owned(pend.svc.cleanup_sem.available_permits() as u32)
        .await
        .unwrap();
    let prow = pend.svc.lookup_sandbox(&pend.id).unwrap();
    assert_eq!(prow.erase_safety(), EraseSafety::RetainedFilesystemOnlyCopy);
    assert!(is_retained(&pend.del(None).await.unwrap_err()));
    assert!(is_retained(&pend.stop().await.unwrap_err()));
    let disc = pend.del(Some("operator")).await.unwrap_err();
    assert_eq!(
        (disc.code(), is_retained(&disc)),
        (Code::FailedPrecondition, false)
    );
    assert_eq!(
        pend.svc
            .lookup_sandbox(&pend.id)
            .unwrap()
            .failure_reason
            .as_deref(),
        Some(MARKER)
    );
    assert!(pend.cleanups.lock().unwrap().is_empty());

    let run_q = || SynchronousCleanupRequest {
        sandbox_id: &pend.id,
        uuid8: prow.uuid8.as_str(),
        keep_filesystem: true,
        context: "test quarantine recovery",
        completion: q,
        published_artifact: None,
        immediate_kill: false,
        guest_flush: db::cleanup_jobs::GuestFlush::Unrequested,
    };
    *pend.fail_cleanup.lock().unwrap() = Some(Status::unavailable("injected node error"));
    let fail = pend
        .svc
        .execute_cleanup_attempt(run_q(), None, None)
        .await
        .unwrap_err();
    assert_eq!(fail.code(), Code::Unavailable);
    let frow = pend.svc.lookup_sandbox(&pend.id).unwrap();
    assert_eq!(frow.state.cleanup(), Some(CleanupState::Failed));
    assert_eq!(frow.failure_reason.as_deref(), Some(MARKER));
    assert_eq!(frow.erase_safety(), EraseSafety::RetainedFilesystemOnlyCopy);
    assert!(is_retained(&pend.del(None).await.unwrap_err()));
    assert!(is_retained(&pend.stop().await.unwrap_err()));
    let disc_failed = pend.del(Some("operator")).await.unwrap_err();
    assert_eq!(
        (disc_failed.code(), is_retained(&disc_failed)),
        (Code::FailedPrecondition, false)
    );
    *pend.fail_cleanup.lock().unwrap() = None;
    pend.svc
        .execute_cleanup_attempt(run_q(), None, None)
        .await
        .unwrap();
    let qrow = pend.svc.lookup_sandbox(&pend.id).unwrap();
    assert_eq!(qrow.state.lifecycle(), SandboxState::Quarantined);
    assert_eq!(qrow.failure_reason.as_deref(), Some(MARKER));
    assert!(is_retained(&pend.del(None).await.unwrap_err()));
    drop(_held);
    pend.del(Some("operator")).await.unwrap();
    assert!(pend.svc.lookup_sandbox(&pend.id).is_err());

    // Legacy intent-less cleanup_state='required' + cleanup_completion=NULL owns Quarantine.
    let legacy = H::new();
    legacy.seed("stopping", Some(MARKER));
    legacy.exec(
        "UPDATE sandboxes SET cleanup_state='required', cleanup_completion=NULL, \
         cleanup_keep_filesystem=NULL WHERE id=?1",
    );
    let lrow = legacy.svc.lookup_sandbox(&legacy.id).unwrap();
    assert_eq!(lrow.erase_safety(), EraseSafety::RetainedFilesystemOnlyCopy);
    assert!(is_retained(&legacy.del(None).await.unwrap_err()));
    assert!(is_retained(&legacy.stop().await.unwrap_err()));
    assert_eq!(
        legacy
            .svc
            .lookup_sandbox(&legacy.id)
            .unwrap()
            .failure_reason
            .as_deref(),
        Some(MARKER)
    );
    assert!(legacy.cleanups.lock().unwrap().is_empty());

    // Open BEGIN (failed transaction start) refuses unfenced Delete/Stop on marked & corrupt rows.
    let open = H::new();
    open.seed("quarantined", Some(MARKER));
    open.svc.db_conn().unwrap().execute_batch("BEGIN").unwrap();
    assert!(is_retained(&open.del(None).await.unwrap_err()));
    assert!(is_retained(&open.stop().await.unwrap_err()));
    assert_eq!(
        open.svc
            .lookup_sandbox(&open.id)
            .unwrap()
            .failure_reason
            .as_deref(),
        Some(MARKER)
    );
    open.exec("UPDATE sandboxes SET failure_reason=CAST(X'FF' AS TEXT) WHERE id=?1");
    assert_eq!(open.del(None).await.unwrap_err().code(), Code::Unavailable);
    open.svc
        .db_conn()
        .unwrap()
        .execute_batch("ROLLBACK")
        .unwrap();
    assert!(open.cleanups.lock().unwrap().is_empty());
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
