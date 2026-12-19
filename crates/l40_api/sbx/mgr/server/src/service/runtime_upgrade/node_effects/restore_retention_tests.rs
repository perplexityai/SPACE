//! Proof tests covering restore-upgrade retention, quarantine, crash recovery,
//! eviction refusal, unpersisted fallback, unreadable snapshot dirs, and
//! ordinary vs operator discard delete.

use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use pplx_space_node_mgr_client::proto::{CleanupSandboxRequest, CleanupSandboxResponse};
use pplx_space_sandbox_model::{
    ExecutionGeneration, SandboxActivationAttemptId, SandboxCleanupEpisodeId, SandboxId,
    SandboxQuarantineReasonCode, SandboxRuntimeLabel,
};
use pplx_space_sbx_mgr_client::{
    RESTORE_UPGRADE_RETAINED_BACKUP, has_retained_restore_upgrade_backup,
    is_retained_filesystem_only_copy_status, is_suspend_publication_pending_status,
    request_retained_restore_upgrade_backup_inspection, suspend_evidence_requires_retention,
};
use pplx_space_snapshot_model::LocalArtifactId;
use tonic::{Code, Status};

use crate::db::{
    self, ActivationKind, ActivationRouteAdmission, CleanupCompletion, QuarantinedEvictionClaim,
    SUSPEND_CAPTURE_UNRESOLVED, SandboxEraseSafety, SandboxRow,
};
use crate::node_manager_transport::fake::{FakeNodeManager, ServedNodeManager};
use crate::proto::{DeleteRequest, StateRequest};
use crate::service::activation_support::internal_request;
use crate::service::cleanup::{CleanupAdmission, CleanupAdmissionError, SynchronousCleanupRequest};
use crate::service::eviction::{
    EvictionClaim, RESTORE_UPGRADE_BACKUP_PREFIX, has_unretired_restore_upgrade_backup,
    is_unrecorded_user_snapshot,
};
use crate::service::recovery::CleanupRecoveryAuthority;
use crate::service::start_support::ActivationCleanupGuard;
use crate::service::{SandboxManagerService, SandboxManagerServiceOptions};
use crate::state::{SandboxState, SandboxStatus};

const DISK_BYTES: &[u8] = b"e0-plaintext-rootfs-contents-v0";

struct H {
    _tmp: tempfile::TempDir,
    cache: PathBuf,
    _node: ServedNodeManager,
    svc: SandboxManagerService,
    id: String,
    artifact: LocalArtifactId,
}

impl H {
    fn new() -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let cache = tmp.path().join("cache");
        let conn = db::test_conn();
        let id = SandboxId::new().to_string();
        db::fixture::insert_test_sandbox(&conn, &id, SandboxState::Suspended);
        let snap = cache.join(&id).join("snapshot");
        std::fs::create_dir_all(&snap).unwrap();
        let artifact = LocalArtifactId::new();
        db::adopt_suspended_local_artifact(&conn, &id, artifact, &snap.to_string_lossy()).unwrap();
        let node = FakeNodeManager::default()
            .unary("CleanupSandbox", |_: CleanupSandboxRequest| {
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
            svc,
            id,
            artifact,
        }
    }

    fn pid(&self) -> SandboxId {
        self.id.parse().unwrap()
    }

    fn snaps_dir(&self) -> PathBuf {
        self.cache.join(&self.id).join("snapshots")
    }

    fn create_backup(&self, attempt: SandboxActivationAttemptId) -> (String, PathBuf) {
        let name = format!("{RESTORE_UPGRADE_BACKUP_PREFIX}{attempt}");
        let dir = self.snaps_dir().join(&name);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("rootfs.ext4"), DISK_BYTES).unwrap();
        (name, dir)
    }

    fn corrupt_snaps_dir(&self) {
        let dir = self.snaps_dir();
        std::fs::create_dir_all(dir.parent().unwrap()).unwrap();
        std::fs::write(dir, b"not-a-directory").unwrap();
    }

    fn mark_backed_up(&self) {
        let sql = "UPDATE local_artifacts SET backup_completed_at = '2026-12-18T12:00:00Z' \
                   WHERE local_artifact_id = ?1";
        self.svc
            .db_conn()
            .unwrap()
            .execute(sql, [self.artifact.to_string()])
            .unwrap();
    }

    fn set_suspending(&self) {
        let sql = "UPDATE sandboxes SET state = 'suspending', failure_reason = NULL WHERE id = ?1";
        self.svc
            .db_conn()
            .unwrap()
            .execute(sql, [&self.id])
            .unwrap();
    }

    fn begin_act(
        &self,
        kind: ActivationKind,
        attempt: SandboxActivationAttemptId,
        armed: bool,
    ) -> SandboxCleanupEpisodeId {
        let db = self.svc.db_conn().unwrap();
        let g = Some(ExecutionGeneration::new(1).unwrap());
        let a = ActivationRouteAdmission {
            restore_upgrade: armed,
            ..Default::default()
        };
        db::begin_activation_with_route_evidence(
            &db,
            &self.id,
            SandboxState::Suspended,
            kind,
            g,
            Some(attempt),
            a,
        )
        .unwrap()
        .unwrap()
        .id
    }

    fn quarantine(
        &self,
        ep: SandboxCleanupEpisodeId,
        code: SandboxQuarantineReasonCode,
        msg: &str,
    ) {
        let db = self.svc.db_conn().unwrap();
        assert!(
            db::request_and_quarantine_cleanup_episode_for_job(&db, &self.id, ep, code, msg, None)
                .unwrap()
        );
    }

    fn complete_ep(&self, ep: SandboxCleanupEpisodeId) {
        let db = self.svc.db_conn().unwrap();
        db::complete_cleanup_episode_for_job(&db, &self.id, ep, None)
            .unwrap()
            .unwrap();
    }

    fn row(&self) -> SandboxRow {
        self.svc.lookup_sandbox(&self.id).unwrap()
    }

    async fn state_backup_hdr(&self, opt_in: bool) -> bool {
        let mut req = internal_request(StateRequest {
            sandbox_ids: vec![self.id.clone()],
        });
        if opt_in {
            request_retained_restore_upgrade_backup_inspection(&mut req);
        }
        has_retained_restore_upgrade_backup(self.svc.state(req).await.unwrap().metadata())
    }

    async fn delete(&self, reason: Option<&str>) -> Result<(), Status> {
        let req = DeleteRequest {
            sandbox_id: self.id.clone(),
            blocking: true,
            template_filter: None,
            discard_retained_filesystem_reason: reason.map(str::to_string),
        };
        self.svc.delete(internal_request(req)).await.map(|_| ())
    }

    async fn delete_err(&self, reason: Option<&str>) -> Status {
        self.delete(reason).await.unwrap_err()
    }

    async fn evict_code(&self, claim: EvictionClaim) -> Code {
        self.svc
            .evict_local_sandbox(&self.id, claim, None)
            .await
            .unwrap_err()
            .code()
    }

    async fn admit_while_tx_open(&self) -> Result<CleanupAdmission, CleanupAdmissionError> {
        self.svc.db_conn().unwrap().execute_batch("BEGIN").unwrap();
        let r = self
            .svc
            .admit_selected_cleanup(
                self.pid(),
                CleanupCompletion::DeleteRow,
                false,
                true,
                None,
                false,
            )
            .await;
        self.svc
            .db_conn()
            .unwrap()
            .execute_batch("ROLLBACK")
            .unwrap();
        r
    }

    async fn unpersisted_err(&self, adm: &CleanupAdmission, dispatched: Arc<AtomicBool>) -> Status {
        let req = SynchronousCleanupRequest {
            sandbox_id: &self.id,
            uuid8: &self.id,
            keep_filesystem: false,
            context: "unpersisted delete test",
            completion: CleanupCompletion::DeleteRow,
            published_artifact: None,
            immediate_kill: false,
            guest_flush: db::cleanup_jobs::GuestFlush::Unrequested,
        };
        self.svc
            .run_cleanup_after_persistence_failure_with_node_dispatch(req, adm, move || {
                let flag = Arc::clone(&dispatched);
                async move {
                    flag.store(true, Ordering::SeqCst);
                    Ok(())
                }
            })
            .await
            .unwrap_err()
    }
}

#[tokio::test]
async fn c2_restore_upgrade_quarantine_blocks_eviction_gc_and_ordinary_delete_until_operator_discard()
 {
    let h = H::new();
    let attempt = SandboxActivationAttemptId::new();
    h.mark_backed_up();
    let (backup, backup_dir) = h.create_backup(attempt);

    // 1. Guard arming prefixes the interruption reason with the retained-backup marker.
    let recorded = Arc::new(Mutex::new(None::<String>));
    let slot = Arc::clone(&recorded);
    let mut guard = ActivationCleanupGuard::with_interruption_reason(
        SandboxRuntimeLabel::from_sandbox_id(h.pid()),
        SandboxQuarantineReasonCode::ColdActivationInterrupted,
        "interrupted restore-upgrade",
        move |_, _, _, r| *slot.lock().unwrap() = Some(r),
    );
    guard.arm_retained_backup_reason();
    let _ = guard.failure(Status::internal("injected E1 launch failure"));
    drop(guard);
    let reason = recorded.lock().unwrap().clone().unwrap();
    assert!(
        reason.starts_with(RESTORE_UPGRADE_RETAINED_BACKUP),
        "{reason}"
    );

    // 2. Armed in Starting: ordinary Delete refuses and keeps backup intact.
    let ep = h.begin_act(ActivationKind::ColdStart, attempt, true);
    assert_eq!(h.delete_err(None).await.code(), Code::FailedPrecondition);
    assert_eq!(
        std::fs::read(backup_dir.join("rootfs.ext4")).unwrap(),
        DISK_BYTES
    );

    // 3. Suspended row with backup: opt-in State header, SQLite BEGIN failure, unpersisted
    //    fallback (+ SuspendPublicationPending precedence), eviction, ordinary delete, discard.
    let sus = H::new();
    sus.mark_backed_up();
    sus.create_backup(attempt);
    assert!(!sus.state_backup_hdr(false).await);
    assert!(sus.state_backup_hdr(true).await);
    assert!(matches!(
        sus.admit_while_tx_open().await,
        Err(CleanupAdmissionError::RetainedFilesystemOnlyCopy { .. })
    ));

    let fb = H::new();
    fb.mark_backed_up();
    let adm = fb.admit_while_tx_open().await.unwrap();
    assert!(adm.is_unpersisted_for_sandbox(fb.pid()).unwrap());
    fb.create_backup(attempt);
    let dispatched = Arc::new(AtomicBool::new(false));
    assert!(is_retained_filesystem_only_copy_status(
        &fb.unpersisted_err(&adm, Arc::clone(&dispatched)).await
    ));
    assert!(!dispatched.load(Ordering::SeqCst));
    fb.set_suspending();
    assert!(is_suspend_publication_pending_status(
        &fb.unpersisted_err(&adm, Arc::new(AtomicBool::new(false)))
            .await
    ));

    assert_eq!(
        sus.evict_code(EvictionClaim::SuspendedPinned(Some(sus.artifact)))
            .await,
        Code::FailedPrecondition
    );
    assert!(is_retained_filesystem_only_copy_status(
        &sus.delete_err(None).await
    ));
    sus.delete(Some("operator-discard-test")).await.unwrap();
    assert!(sus.svc.lookup_sandbox(&sus.id).is_err());

    // 4. Quarantined row: store + service eviction, canonical UUID/symlink/GC filtering,
    //    reason-only opt-in State header, ordinary delete refusal, and operator discard.
    h.quarantine(
        ep,
        SandboxQuarantineReasonCode::ColdActivationFirecrackerLaunchFailed,
        &reason,
    );
    assert_eq!(
        h.row().state,
        SandboxStatus::from(SandboxState::Quarantined)
    );
    assert_eq!(
        h.row().erase_safety(),
        SandboxEraseSafety::RetainedFilesystemOnlyCopy
    );
    let db_claim =
        db::claim_quarantined_sandbox_for_eviction(&h.svc.db_conn().unwrap(), &h.id, "t").unwrap();
    assert_eq!(
        db_claim,
        QuarantinedEvictionClaim::RetainedFilesystemOnlyCopy
    );
    for claim in [
        EvictionClaim::Quarantined,
        EvictionClaim::SuspendedPinned(Some(h.artifact)),
    ] {
        assert_eq!(h.evict_code(claim).await, Code::FailedPrecondition);
    }

    let snaps = h.snaps_dir();
    let empty = HashSet::new();
    assert!(is_unrecorded_user_snapshot(&snaps, &backup, &empty).unwrap());
    assert!(!is_unrecorded_user_snapshot(&snaps, "d-operation-other-internal", &empty).unwrap());
    assert!(has_unretired_restore_upgrade_backup(&snaps).unwrap());
    let bad_dir = h.cache.join("non-attempt-only");
    for bad in [
        "d-operation-restore-upgrade-",
        "d-operation-restore-upgrade-manual",
        "d-operation-restore-upgrade-0193D1F4-6A2B-7C3D-8E4F-000000000001",
    ] {
        std::fs::create_dir_all(bad_dir.join(bad)).unwrap();
    }
    assert!(!has_unretired_restore_upgrade_backup(&bad_dir).unwrap());
    let link = h.cache.join("symlink-snapshots");
    std::os::unix::fs::symlink(&snaps, &link).unwrap();
    assert!(!has_unretired_restore_upgrade_backup(&link).unwrap());

    let reason_only = H::new();
    let rep = reason_only.begin_act(ActivationKind::ColdStart, attempt, true);
    reason_only.quarantine(
        rep,
        SandboxQuarantineReasonCode::ColdActivationInterrupted,
        &reason,
    );
    assert!(reason_only.state_backup_hdr(true).await);

    let mut scan = db::snapshot_gc::ArtifactScan::default();
    let page = db::scan::local_artifacts(&h.svc.db_conn().unwrap(), &mut scan).unwrap();
    assert!(
        page.artifacts
            .iter()
            .find(|a| a.local_artifact_id == h.artifact.to_string())
            .unwrap()
            .pinned_current
    );
    assert!(crate::local_artifacts::gc_staging_id(&backup).is_none());

    assert_eq!(h.delete_err(None).await.code(), Code::FailedPrecondition);
    assert_eq!(
        std::fs::read(backup_dir.join("rootfs.ext4")).unwrap(),
        DISK_BYTES
    );
    h.delete(Some("operator verified recovery and approved discard"))
        .await
        .unwrap();
    assert!(h.svc.lookup_sandbox(&h.id).is_err());
}

#[tokio::test]
async fn c2_crash_recovery_of_interrupted_restore_upgrade_retains_backup_and_blocks_eviction() {
    let h = H::new();
    let attempt = SandboxActivationAttemptId::new();
    let (_, backup_dir) = h.create_backup(attempt);
    let ep = h.begin_act(ActivationKind::ColdStart, attempt, true);
    let targets = SandboxManagerService::recover_required_cleanup_targets(
        &h.svc.db,
        CleanupRecoveryAuthority::Startup,
    )
    .unwrap();
    assert_eq!(
        targets
            .into_iter()
            .find(|t| t.sandbox_id.to_string() == h.id)
            .unwrap()
            .cleanup_id,
        Some(ep)
    );
    h.complete_ep(ep);
    let row = h.row();
    assert_eq!(row.state, SandboxStatus::from(SandboxState::Quarantined));
    assert!(
        row.failure_reason
            .as_deref()
            .is_some_and(|r| r.starts_with(RESTORE_UPGRADE_RETAINED_BACKUP))
    );
    assert_eq!(
        row.erase_safety(),
        SandboxEraseSafety::RetainedFilesystemOnlyCopy
    );
    assert_eq!(
        h.evict_code(EvictionClaim::Quarantined).await,
        Code::FailedPrecondition
    );
    assert_eq!(
        std::fs::read(backup_dir.join("rootfs.ext4")).unwrap(),
        DISK_BYTES
    );
}

#[tokio::test]
async fn c2_restore_upgrade_unsafe_quarantine_and_restoring_completion_preserve_retention() {
    let marker = RESTORE_UPGRADE_RETAINED_BACKUP;
    let code = SandboxQuarantineReasonCode::ColdActivationInterrupted;

    let h1 = H::new();
    let ep1 = h1.begin_act(
        ActivationKind::ColdStart,
        SandboxActivationAttemptId::new(),
        true,
    );
    h1.quarantine(ep1, code, "runtime not gone");
    assert!(
        h1.row()
            .failure_reason
            .as_deref()
            .is_some_and(|r| r.starts_with(marker))
    );
    assert_eq!(
        h1.row().erase_safety(),
        SandboxEraseSafety::RetainedFilesystemOnlyCopy
    );

    let h2 = H::new();
    let ep2 = h2.begin_act(
        ActivationKind::Restore,
        SandboxActivationAttemptId::new(),
        true,
    );
    db::request_cleanup_episode(
        &h2.svc.db_conn().unwrap(),
        &h2.id,
        ep2,
        code,
        "restore-upgrade interrupted during restore",
    )
    .unwrap();
    h2.complete_ep(ep2);
    assert!(suspend_evidence_requires_retention(
        h2.row().failure_reason.as_deref()
    ));
    assert_eq!(
        h2.row().erase_safety(),
        SandboxEraseSafety::RetainedFilesystemOnlyCopy
    );

    for (armed, expect_prefix) in [(true, true), (false, false)] {
        let h = H::new();
        let ep = h.begin_act(
            ActivationKind::ColdStart,
            SandboxActivationAttemptId::new(),
            armed,
        );
        h.quarantine(ep, code, SUSPEND_CAPTURE_UNRESOLVED);
        let reason = h.row().failure_reason.unwrap();
        assert_eq!(reason.starts_with(marker), expect_prefix, "{reason}");
        assert!(reason.contains(SUSPEND_CAPTURE_UNRESOLVED), "{reason}");
    }
    for sample in [
        format!("{marker}; detail"),
        format!("{marker}: detail"),
        marker.to_string(),
    ] {
        assert!(suspend_evidence_requires_retention(Some(&sample)));
    }
}

#[tokio::test]
async fn unreadable_snapshots_dir_preserves_typed_delete_deferrals_and_blocks_discard() {
    let pending = H::new();
    pending.corrupt_snaps_dir();
    pending.set_suspending();
    assert!(is_suspend_publication_pending_status(
        &pending.delete_err(None).await
    ));
    assert_eq!(
        pending.delete_err(Some("operator-discard")).await.code(),
        Code::FailedPrecondition
    );

    let safe = H::new();
    safe.mark_backed_up();
    safe.corrupt_snaps_dir();
    assert!(is_retained_filesystem_only_copy_status(
        &safe.delete_err(None).await
    ));
    assert_eq!(
        safe.delete_err(Some("operator-discard")).await.code(),
        Code::Unavailable
    );
}
