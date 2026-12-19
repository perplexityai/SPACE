//! Reader-only restore-upgrade retention tests: old-vs-new reader parity,
//! eviction/drain/delete/stop guards, orphan recovery, narrow Stop decode,
//! and single-connection CLI discard redial refusal.

use std::collections::HashSet;
use std::fs;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use pplx_space_node_mgr_client::proto::{CleanupSandboxRequest, CleanupSandboxResponse};
use pplx_space_sandbox_model::{
    ExecutionGeneration, SandboxActivationAttemptId as AttemptId,
    SandboxCleanupEpisodeId as EpisodeId, SandboxId, SandboxQuarantineReasonCode as ReasonCode,
};
use pplx_space_sbx_mgr_client::{
    self as client, RESTORE_UPGRADE_RETAINED_BACKUP as MARKER,
    is_retained_filesystem_only_copy_status as is_retained,
};
use pplx_space_snapshot_model::LocalArtifactId;
use tokio_stream::StreamExt as _;
use tokio_stream::wrappers::UnixListenerStream;
use tonic::{Code, Status};

use crate::db::{
    self, QuarantineRecoveryNoProgressReason as NoProgress, QuarantinedEvictionClaim,
    SUSPEND_CAPTURE_UNRESOLVED, SUSPEND_PUBLISH_FAILED_NO_ARTIFACT_RUNTIME_GONE as LEGACY_PUBLISH,
    SandboxEraseSafety as EraseSafety,
};
use crate::metrics::snapshot::RestoreStageErrorKind;
use crate::node_manager_transport::fake::{FakeNodeManager, ServedNodeManager};
use crate::proto::sandbox_manager_server::SandboxManagerServer;
use crate::proto::{DeleteRequest, StateRequest};
use crate::service::activation_support::internal_request;
use crate::service::cleanup::CleanupAdmissionError;
use crate::service::eviction::{
    EvictionClaim, RESTORE_UPGRADE_BACKUP_PREFIX as PREFIX, SnapshotDrainHold,
    has_unretired_restore_upgrade_backup as has_backup, is_unrecorded_user_snapshot,
};
use crate::service::recovery::quarantine_recovery_no_progress_reason as no_progress;
use crate::service::{SandboxManagerService, SandboxManagerServiceOptions};
use crate::snapshot_restore::{QuarantineRecoveryPlan, RestoreError};
use crate::state::SandboxState;

const DISK: &[u8] = b"e0-plaintext-rootfs-contents-v0";

fn intact(dir: &Path) {
    assert_eq!(fs::read(dir.join("rootfs.ext4")).unwrap(), DISK);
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
        let opts = SandboxManagerServiceOptions {
            node_manager: node.connector(),
            create_cache_dir: Some(cache.clone()),
            sandbox_runtime_live: Arc::new(|_| false),
            ..SandboxManagerServiceOptions::for_test_in(tmp.path())
        };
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

    fn row(&self) -> db::SandboxRow {
        self.svc.lookup_sandbox(&self.id).unwrap()
    }

    fn set_reason(&self, id: &str, reason: &str) {
        let c = self.svc.db_conn().unwrap();
        c.execute(
            "UPDATE sandboxes SET failure_reason = ?2 WHERE id = ?1",
            [id, reason],
        )
        .unwrap();
    }

    fn backup(&self, attempt: AttemptId) -> (String, PathBuf) {
        let name = format!("{PREFIX}{attempt}");
        let dir = self.snaps().join(&name);
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("rootfs.ext4"), DISK).unwrap();
        (name, dir)
    }

    fn mark_backed_up(&self) {
        let c = self.svc.db_conn().unwrap();
        c.execute(
            "UPDATE local_artifacts SET backup_completed_at = '2026-12-18T12:00:00Z' WHERE local_artifact_id = ?1",
            [&self.artifact.to_string()],
        ).unwrap();
    }

    fn seed(&self, state: &str, reason: Option<&str>) {
        let c = self.svc.db_conn().unwrap();
        c.execute(
            "UPDATE sandboxes SET state = ?1, cleanup_state = NULL, failure_reason = ?2 WHERE id = ?3",
            db::fixture::params![state, reason, &self.id],
        ).unwrap();
    }

    async fn del(&self, reason: Option<&str>) -> Result<(), Status> {
        let req = internal_request(DeleteRequest {
            sandbox_id: self.id.clone(),
            blocking: true,
            template_filter: None,
            discard_retained_filesystem_reason: reason.map(str::to_string),
        });
        self.svc.delete(req).await.map(|_| ())
    }

    async fn admit_stop(&self) -> Result<(), Status> {
        self.svc
            .admit_selected_cleanup(
                self.id.parse().unwrap(),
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

    async fn evict_err(&self, claim: EvictionClaim, updated_at: Option<&str>) -> Status {
        self.svc
            .evict_local_sandbox(&self.id, claim, updated_at)
            .await
            .unwrap_err()
    }
}

fn spawn_operator_uds(
    svc: SandboxManagerService,
    sock: &Path,
    accepts: Option<Arc<AtomicUsize>>,
) -> (
    tokio::sync::oneshot::Sender<()>,
    tokio::task::JoinHandle<Result<(), tonic::transport::Error>>,
) {
    let (tx, rx) = tokio::sync::oneshot::channel();
    let incoming =
        UnixListenerStream::new(tokio::net::UnixListener::bind(sock).unwrap()).map(move |conn| {
            if let Some(c) = &accepts {
                c.fetch_add(1, Ordering::SeqCst);
            }
            conn
        });
    let intercepted = tonic::service::interceptor::InterceptedService::new(
        SandboxManagerServer::new(svc),
        |mut req: tonic::Request<()>| {
            req.extensions_mut()
                .insert(pplx_space_uds_peer_auth::PeerIdentity::new(0, 0, None));
            Ok(req)
        },
    );
    let task = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(intercepted)
            .serve_with_incoming_shutdown(incoming, async move {
                let _ = rx.await;
            }),
    );
    (tx, task)
}

#[test]
fn restore_upgrade_old_vs_new_reader_and_quarantine_reason() {
    let old_reader = |s: SandboxState, r: Option<&str>| {
        if matches!(s, SandboxState::Quarantined | SandboxState::Failed)
            && matches!(r, Some(LEGACY_PUBLISH | SUSPEND_CAPTURE_UNRESOLVED))
        {
            EraseSafety::RetainedFilesystemOnlyCopy
        } else {
            EraseSafety::Safe
        }
    };
    let ret = EraseSafety::RetainedFilesystemOnlyCopy;
    let new_reader = |s, r: Option<&str>| db::sandbox_erase_safety(s, None, r);
    for s in [SandboxState::Quarantined, SandboxState::Failed] {
        for legacy in [LEGACY_PUBLISH, SUSPEND_CAPTURE_UNRESOLVED] {
            assert_eq!(old_reader(s, Some(legacy)), ret);
            assert_eq!(new_reader(s, Some(legacy)), ret);
        }
        for suffix in ["", ": detail", "; detail", " detail"] {
            let r = format!("{MARKER}{suffix}");
            assert_eq!(old_reader(s, Some(&r)), EraseSafety::Safe);
            assert_eq!(new_reader(s, Some(&r)), ret);
        }
        assert_eq!(
            new_reader(s, Some("restore_upgrade_retained_backup_extra")),
            EraseSafety::Safe
        );
    }

    let conn = db::test_conn();
    for (reason, expected) in [
        (LEGACY_PUBLISH, ReasonCode::SuspendSnapshotPublicationFailed),
        (MARKER, ReasonCode::RuntimeProbeInconsistent),
    ] {
        let id = SandboxId::new().to_string();
        db::fixture::insert_test_sandbox(&conn, &id, SandboxState::Stopping);
        db::mark_cleanup_required(&conn, &id, true, db::CleanupCompletion::Quarantine, reason)
            .unwrap();
        db::complete_row_intent_cleanup_for_job(
            &conn,
            &id,
            db::CleanupCompletion::Quarantine,
            None,
            None,
            None,
        )
        .unwrap();
        let code: String = conn
            .query_row(
                "SELECT reason_code FROM sandbox_quarantine_state WHERE sandbox_id = ?1",
                db::fixture::params![&id],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(code, expected.as_str());
    }
}

#[tokio::test]
async fn restore_upgrade_retention_blocks_eviction_drain_and_ordinary_delete() {
    let (h, attempt) = (H::new(), AttemptId::new());
    h.mark_backed_up();
    let (backup, backup_dir) = h.backup(attempt);

    // Suspended row with backup refuses eviction; ordinary Delete skips snapshots/ I/O.
    let pinned = EvictionClaim::SuspendedPinned(Some(h.artifact));
    let se = h.evict_err(pinned.clone(), None).await;
    assert!(is_retained(&se) && !se.message().contains("discard delete"));
    let sus = H::new();
    sus.backup(attempt);
    sus.del(None).await.unwrap();
    assert!(sus.svc.lookup_sandbox(&sus.id).is_err());

    // Quarantined row with marker: store + service eviction, naming/symlink checks,
    // drain hold, State capability header, ordinary Delete refusal, operator discard.
    h.seed("quarantined", Some(&format!("{MARKER}: cold boot failed")));
    assert_eq!(
        h.row().erase_safety(),
        EraseSafety::RetainedFilesystemOnlyCopy
    );
    assert_eq!(
        db::claim_quarantined_sandbox_for_eviction(&h.svc.db_conn().unwrap(), &h.id, "t").unwrap(),
        QuarantinedEvictionClaim::RetainedFilesystemOnlyCopy
    );
    let del_err = h.del(None).await.unwrap_err();
    assert_eq!(del_err.code(), Code::FailedPrecondition);
    assert!(is_retained(&del_err) && del_err.message().contains("restore-upgrade retention hold"));
    let u = h.row().updated_at;
    assert!(is_retained(
        &h.evict_err(EvictionClaim::Quarantined, Some(&u)).await
    ));
    assert!(is_retained(&h.evict_err(pinned, None).await));

    let snaps = h.snaps();
    fs::create_dir_all(snaps.join("d-operation-other-internal")).unwrap();
    assert!(!is_unrecorded_user_snapshot(&snaps, &backup, &HashSet::new()).unwrap());
    assert!(has_backup(&snaps).unwrap());
    assert_eq!(
        h.svc.snapshot_drain_hold(&h.id).unwrap(),
        Some(SnapshotDrainHold::RetainedRestoreUpgradeBackup)
    );
    for (name, entry, expected) in [
        ("b1", "d-operation-restore-upgrade-", false),
        ("b2", "d-operation-restore-upgrade-manual", false),
        (
            "b3",
            "d-operation-restore-upgrade-0193D1F4-6A2B-7C3D-8E4F-000000000001",
            false,
        ),
        (
            "g1",
            "d-operation-restore-upgrade-019a0000-0000-7000-8000-000000000001",
            true,
        ),
    ] {
        let root = h.cache.join(name);
        fs::create_dir_all(root.join(entry)).unwrap();
        assert_eq!(has_backup(&root).unwrap(), expected);
    }
    let link = h.cache.join("symlink-snapshots");
    symlink(&snaps, &link).unwrap();
    assert!(!has_backup(&link).unwrap());

    let state = h
        .svc
        .state(internal_request(StateRequest {
            sandbox_ids: vec![h.id.clone()],
        }))
        .await
        .unwrap();
    assert!(client::response_supports_restore_upgrade_retention(
        state.metadata()
    ));

    intact(&backup_dir);
    h.del(Some("operator verified recovery")).await.unwrap();
    assert!(h.svc.lookup_sandbox(&h.id).is_err());
    assert!(
        h.cleanups
            .lock()
            .unwrap()
            .iter()
            .any(|r| r.sandbox_id == h.id && !r.keep_filesystem)
    );

    // Retained Failed row refuses Stop and ordinary Delete; user snapshots stay distinct.
    let failed = H::new();
    let failed_reason = format!("{MARKER}: interrupted");
    failed.seed("failed", Some(&failed_reason));
    fs::create_dir_all(failed.snaps().join("d-manual-unrecorded")).unwrap();
    assert_eq!(
        failed.svc.snapshot_drain_hold(&failed.id).unwrap(),
        Some(SnapshotDrainHold::UnrecordedUserSnapshots)
    );
    assert!(is_retained(&failed.admit_stop().await.unwrap_err()));
    assert_eq!(
        failed.row().failure_reason.as_deref(),
        Some(failed_reason.as_str())
    );
    assert!(is_retained(&failed.del(None).await.unwrap_err()));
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
    assert!(matches!(
        orphan
            .svc
            .admit_retained_filesystem_discard(orphan.id.parse().unwrap(), true)
            .await,
        Err(CleanupAdmissionError::DiscardNotApplicable { .. })
    ));
    intact(&orphan_dir);
    assert!(orphan.cleanups.lock().unwrap().is_empty());
}

#[tokio::test]
async fn orphan_recovery_and_unreadable_snapshots_fail_closed() {
    let orphan = H::new();
    let reason = ReasonCode::OrphanedSandboxRowMissing;
    let (oid, claimed) = {
        let odb = orphan.svc.db_conn().unwrap();
        let oid = db::test_fixtures::setup_quarantine_recovery_episode(&odb, reason);
        let cand = db::scan_quarantine_recovery_candidates(&odb)
            .unwrap()
            .candidates
            .into_iter()
            .find(|c| c.sandbox_id == oid)
            .unwrap();
        let claimed = db::claim_quarantine_recovery_candidate(
            &odb,
            &cand,
            db::PlanRejectionRunEffect::Leaves,
        )
        .unwrap()
        .unwrap();
        (oid, claimed)
    };
    let plan = QuarantineRecoveryPlan {
        recovery_id: EpisodeId::new(),
        snapshot_id: pplx_space_snapshot_model::SnapshotId::new(),
        storage_uri: "s3://bucket/snapshots/orphan/vmstate?region=us-east-1".into(),
        local_artifact_id: None,
        execution_generation: ExecutionGeneration::new(7).unwrap(),
        reason_code: reason,
    };
    let (os, svc) = (oid.to_string(), &orphan.svc);
    let snaps = orphan.cache.join(&os).join("snapshots");
    svc.refuse_if_unretired_restore_upgrade_backup(oid, snaps.clone(), "reclaim")
        .await
        .unwrap();

    let backup_dir = snaps.join(format!("{PREFIX}{}", AttemptId::new()));
    fs::create_dir_all(&backup_dir).unwrap();
    fs::write(backup_dir.join("rootfs.ext4"), DISK).unwrap();
    let run = || svc.run_quarantined_orphan_restore(&claimed, &plan);
    let e1 = run().await.unwrap_err();
    assert!(matches!(
        e1,
        RestoreError::RetainedFilesystemOnlyCopy { .. }
    ));
    assert_eq!(no_progress(&e1), NoProgress::RestoreEvidenceMismatch);
    intact(&backup_dir);

    fs::remove_dir_all(&snaps).unwrap();
    fs::write(&snaps, b"not-a-dir").unwrap();
    let e2 = run().await.unwrap_err();
    assert!(matches!(
        e2,
        RestoreError::InspectRestoreUpgradeBackup { .. }
    ));
    assert_eq!(e2.stage_error_kind(), RestoreStageErrorKind::Filesystem);
    assert_eq!(no_progress(&e2), NoProgress::NodeFilesystemFailure);

    fs::remove_file(&snaps).unwrap();
    orphan.set_reason(&os, MARKER);
    assert!(matches!(
        run().await.unwrap_err(),
        RestoreError::RetainedFilesystemOnlyCopy { .. }
    ));
    assert!(orphan.cleanups.lock().unwrap().is_empty());
}

#[tokio::test]
async fn stop_admission_decodes_retention_narrowly_for_malformed_legacy_failed_row() {
    let h = H::new();
    h.seed("failed", Some("ordinary failure"));
    let sql = "UPDATE sandboxes SET process_env_json = '{\"bad\":1}', space_api_route_execution_generation = 0 WHERE id = ?1";
    h.svc.db_conn().unwrap().execute(sql, [&h.id]).unwrap();
    h.admit_stop().await.unwrap();
    h.set_reason(&h.id, MARKER);
    assert!(is_retained(&h.admit_stop().await.unwrap_err()));
}

#[tokio::test]
async fn single_connection_discard_refuses_redial_after_server_swap() {
    let (a, sockets) = (H::new(), tempfile::tempdir().unwrap());
    a.seed("quarantined", Some(MARKER));
    let sock = sockets.path().join("sbx-mgr.sock");
    let (stop_a, task_a) = spawn_operator_uds(a.svc.clone(), &sock, None);
    let st_req = |id: &str| StateRequest {
        sandbox_ids: vec![id.into()],
    };
    let discard_req = |id: &str| DeleteRequest {
        sandbox_id: id.into(),
        template_filter: None,
        blocking: false,
        discard_retained_filesystem_reason: Some("operator-discard".into()),
    };

    let mut pinned = client::connect_single_connection_at(&sock).await.unwrap();
    let state = pinned.state(st_req(&a.id)).await.unwrap();
    assert!(client::response_supports_restore_upgrade_retention(
        state.metadata()
    ));

    let _ = stop_a.send(());
    task_a.await.unwrap().unwrap();
    let _ = fs::remove_file(&sock);

    let (b, b_accepts) = (H::new(), Arc::new(AtomicUsize::new(0)));
    let (stop_b, task_b) = spawn_operator_uds(b.svc.clone(), &sock, Some(Arc::clone(&b_accepts)));
    assert_eq!(
        pinned.delete(discard_req(&a.id)).await.unwrap_err().code(),
        Code::Unavailable
    );
    assert_eq!(b_accepts.load(Ordering::SeqCst), 0);

    // Live single connection still supports legacy suspend discard end-to-end.
    b.seed("failed", Some(LEGACY_PUBLISH));
    let mut live = client::connect_single_connection_at(&sock).await.unwrap();
    assert_eq!(
        live.state(st_req(&b.id))
            .await
            .unwrap()
            .into_inner()
            .sandboxes
            .len(),
        1
    );
    let del = live.delete(discard_req(&b.id)).await.unwrap().into_inner();
    assert_eq!(del.deleted_ids, vec![b.id.clone()]);
    let _ = stop_b.send(());
    task_b.await.unwrap().unwrap();
}
