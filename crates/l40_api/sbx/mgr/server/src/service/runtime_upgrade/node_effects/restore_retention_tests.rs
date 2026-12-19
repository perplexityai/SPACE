//! Proof tests covering restore-upgrade retention, quarantine, crash recovery,
//! eviction refusal, unpersisted fallback, unreadable snapshot dirs, and
//! ordinary vs operator discard delete.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use pplx_space_node_mgr_client::proto::{CleanupSandboxRequest, CleanupSandboxResponse};
use pplx_space_sandbox_model::{
    ExecutionGeneration, SandboxActivationAttemptId as AttemptId,
    SandboxCleanupEpisodeId as EpisodeId, SandboxId, SandboxQuarantineReasonCode as ReasonCode,
    SandboxRuntimeLabel,
};
use pplx_space_sbx_mgr_client as client;
use pplx_space_snapshot_model::LocalArtifactId;
use tonic::{Code, Status};

use crate::db::{
    self, ActivationKind, ActivationRouteAdmission, CleanupCompletion, QuarantinedEvictionClaim,
    SUSPEND_CAPTURE_UNRESOLVED, SandboxEraseSafety as EraseSafety,
};
use crate::node_manager_transport::fake::{FakeNodeManager, ServedNodeManager};
use crate::proto::{DeleteRequest, StateRequest};
use crate::service::activation_support::internal_request;
use crate::service::cleanup::{CleanupAdmission, CleanupAdmissionError, SynchronousCleanupRequest};
use crate::service::eviction::{
    EvictionClaim, RESTORE_UPGRADE_BACKUP_PREFIX, SnapshotDrainHold,
    has_unretired_restore_upgrade_backup, is_unrecorded_user_snapshot,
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
    cleanups: Arc<Mutex<Vec<CleanupSandboxRequest>>>,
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
        let cleanups = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&cleanups);
        let node = FakeNodeManager::default()
            .unary("CleanupSandbox", move |req: CleanupSandboxRequest| {
                recorded.lock().unwrap().push(req);
                Ok(CleanupSandboxResponse::default())
            })
            .serve();
        let svc = SandboxManagerService::new_with_options(
            conn,
            SandboxManagerServiceOptions {
                node_manager: node.connector(),
                create_cache_dir: Some(cache.clone()),
                sandbox_runtime_live: Arc::new(|_| false),
                ..SandboxManagerServiceOptions::for_test_in(tmp.path())
            },
        );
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
    fn pid(&self) -> SandboxId {
        self.id.parse().unwrap()
    }
    fn snaps(&self) -> PathBuf {
        self.cache.join(&self.id).join("snapshots")
    }
    fn row(&self) -> db::SandboxRow {
        self.svc.lookup_sandbox(&self.id).unwrap()
    }
    fn backup(&self, attempt: AttemptId) -> (String, PathBuf) {
        let name = format!("{RESTORE_UPGRADE_BACKUP_PREFIX}{attempt}");
        let dir = self.snaps().join(&name);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("rootfs.ext4"), DISK_BYTES).unwrap();
        (name, dir)
    }
    fn exec(&self, sql: &str, param: &str) {
        self.svc.db_conn().unwrap().execute(sql, [param]).unwrap();
    }
    fn backed_up(&self) {
        let q = "UPDATE local_artifacts SET backup_completed_at = '2026-12-18T12:00:00Z' \
                 WHERE local_artifact_id = ?1";
        self.exec(q, &self.artifact.to_string());
    }
    fn begin(&self, kind: ActivationKind, attempt: AttemptId, armed: bool) -> EpisodeId {
        let db = self.svc.db_conn().unwrap();
        let g = ExecutionGeneration::new(1).ok();
        let a = ActivationRouteAdmission {
            restore_upgrade: armed,
            ..Default::default()
        };
        let s = SandboxState::Suspended;
        db::begin_activation_with_route_evidence(&db, &self.id, s, kind, g, Some(attempt), a)
            .unwrap()
            .unwrap()
            .id
    }
    fn quarantine(&self, ep: EpisodeId, code: ReasonCode, msg: &str) {
        let db = self.svc.db_conn().unwrap();
        let ok =
            db::request_and_quarantine_cleanup_episode_for_job(&db, &self.id, ep, code, msg, None);
        assert!(ok.unwrap());
    }
    async fn state_hdr(&self, opt_in: bool) -> Result<bool, Status> {
        let mut req = internal_request(StateRequest {
            sandbox_ids: vec![self.id.clone()],
        });
        if opt_in {
            client::request_retained_restore_upgrade_backup_inspection(&mut req);
        }
        let resp = self.svc.state(req).await?;
        Ok(client::has_retained_restore_upgrade_backup(resp.metadata()))
    }
    fn assert_retained(&self) {
        let r = self.row();
        assert_eq!(r.erase_safety(), EraseSafety::RetainedFilesystemOnlyCopy);
        let p = client::RESTORE_UPGRADE_RETAINED_BACKUP;
        assert!(
            r.failure_reason
                .as_deref()
                .is_some_and(|s| s.starts_with(p))
        );
    }
    fn disk_intact(dir: &Path) {
        assert_eq!(std::fs::read(dir.join("rootfs.ext4")).unwrap(), DISK_BYTES);
    }
    async fn del_code(&self, reason: Option<&str>) -> Code {
        self.del(reason).await.unwrap_err().code()
    }
    async fn del(&self, reason: Option<&str>) -> Result<(), Status> {
        let req = DeleteRequest {
            sandbox_id: self.id.clone(),
            blocking: true,
            template_filter: None,
            discard_retained_filesystem_reason: reason.map(str::to_string),
        };
        self.svc.delete(internal_request(req)).await.map(|_| ())
    }
    fn assert_discarded(&self) {
        assert!(self.svc.lookup_sandbox(&self.id).is_err());
        let calls = self.cleanups.lock().unwrap();
        assert!(
            calls
                .iter()
                .any(|r| r.sandbox_id == self.id && !r.keep_filesystem),
            "{calls:?}"
        );
    }
    async fn evict_err(&self, claim: EvictionClaim, updated_at: Option<&str>) -> Status {
        self.svc
            .evict_local_sandbox(&self.id, claim, updated_at)
            .await
            .unwrap_err()
    }
    async fn admit_open_tx(
        &self,
        discard: bool,
    ) -> Result<CleanupAdmission, CleanupAdmissionError> {
        self.svc.db_conn().unwrap().execute_batch("BEGIN").unwrap();
        let c = CleanupCompletion::DeleteRow;
        let r = if discard {
            self.svc
                .admit_retained_filesystem_discard(self.pid(), true)
                .await
        } else {
            self.svc
                .admit_selected_cleanup(self.pid(), c, false, true, None, false)
                .await
        };
        self.svc
            .db_conn()
            .unwrap()
            .execute_batch("ROLLBACK")
            .unwrap();
        r
    }
    async fn unpersisted_err(&self, adm: &CleanupAdmission, flag: Arc<AtomicBool>) -> Status {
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
        let disp = move || async move {
            flag.store(true, Ordering::SeqCst);
            Ok(())
        };
        self.svc
            .run_cleanup_after_persistence_failure_with_node_dispatch(req, adm, disp)
            .await
            .unwrap_err()
    }
}

#[tokio::test]
async fn c2_restore_upgrade_retention_blocks_eviction_gc_and_ordinary_delete() {
    let (h, attempt) = (H::new(), AttemptId::new());
    h.backed_up();
    let (backup, backup_dir) = h.backup(attempt);

    // 1. Guard arming prefixes interruption reason with retained-backup marker.
    let recorded = Arc::new(Mutex::new(None::<String>));
    let slot = Arc::clone(&recorded);
    let mut guard = ActivationCleanupGuard::with_interruption_reason(
        SandboxRuntimeLabel::from_sandbox_id(h.pid()),
        ReasonCode::ColdActivationInterrupted,
        "interrupted restore-upgrade",
        move |_, _, _, r| *slot.lock().unwrap() = Some(r),
    );
    guard.arm_retained_backup_reason();
    let _ = guard.failure(Status::internal("injected E1 launch failure"));
    drop(guard);
    let reason = recorded.lock().unwrap().clone().unwrap();
    assert!(
        reason.starts_with(client::RESTORE_UPGRADE_RETAINED_BACKUP),
        "{reason}"
    );

    // 2. Armed in Starting: isolated armed row (no backup) refuses ordinary Delete with episode
    //    diagnostic and rejects discard; armed row with backup also keeps backup intact.
    let fp = Code::FailedPrecondition;
    let armed = H::new();
    let _ = armed.begin(ActivationKind::ColdStart, attempt, true);
    let armed_del = armed.del(None).await.unwrap_err();
    assert!(client::is_retained_filesystem_only_copy_status(&armed_del));
    assert!(
        armed_del
            .message()
            .contains("active restore-upgrade retention episode"),
        "{armed_del}"
    );
    let armed_disc = armed.del(Some("operator-discard")).await.unwrap_err();
    assert_eq!(armed_disc.code(), fp);
    assert!(
        armed_disc
            .message()
            .contains("restore-upgrade retention episode owns"),
        "{armed_disc}"
    );
    let ep = h.begin(ActivationKind::ColdStart, attempt, true);
    assert!(client::is_retained_filesystem_only_copy_status(
        &h.del(None).await.unwrap_err()
    ));
    H::disk_intact(&backup_dir);

    // 3. Suspended row with backup: opt-in State header, BEGIN failure (ordinary + discard),
    //    unpersisted fallback (+ SuspendPublicationPending precedence), eviction, delete, discard.
    let sus = H::new();
    sus.backed_up();
    sus.backup(attempt);
    assert!(!sus.state_hdr(false).await.unwrap() && sus.state_hdr(true).await.unwrap());
    assert!(matches!(
        sus.admit_open_tx(false).await,
        Err(CleanupAdmissionError::RetainedFilesystemOnlyCopy { .. })
    ));

    let fb = H::new();
    fb.backed_up();
    // Discard must never fall back to unpersisted cleanup on BEGIN failure, even with no backup.
    assert!(matches!(
        fb.admit_open_tx(true).await,
        Err(CleanupAdmissionError::Status(s)) if s.code() == Code::Unavailable
    ));
    let adm = fb.admit_open_tx(false).await.unwrap();
    assert!(adm.is_unpersisted_for_sandbox(fb.pid()).unwrap());
    fb.backup(attempt);
    let ran = Arc::new(AtomicBool::new(false));
    let err = fb.unpersisted_err(&adm, Arc::clone(&ran)).await;
    assert!(client::is_retained_filesystem_only_copy_status(&err) && !ran.load(Ordering::SeqCst));
    let set_sus = "UPDATE sandboxes SET state = 'suspending', failure_reason = NULL WHERE id = ?1";
    fb.exec(set_sus, &fb.id);
    let err = fb
        .unpersisted_err(&adm, Arc::new(AtomicBool::new(false)))
        .await;
    assert!(client::is_suspend_publication_pending_status(&err));

    let pin = EvictionClaim::SuspendedPinned(Some(sus.artifact));
    assert!(client::is_retained_filesystem_only_copy_status(
        &sus.evict_err(pin, None).await
    ));
    let sus_del = sus.del(None).await.unwrap_err();
    assert!(client::is_retained_filesystem_only_copy_status(&sus_del));
    assert!(
        sus_del
            .message()
            .contains("unretired restore-upgrade backup"),
        "{sus_del}"
    );
    sus.del(Some("operator-discard-test")).await.unwrap();
    sus.assert_discarded();

    // 4. Quarantined row: store + service eviction (row-only and with backup), UUID/symlink/GC, discard.
    h.quarantine(
        ep,
        ReasonCode::ColdActivationFirecrackerLaunchFailed,
        &reason,
    );
    assert_eq!(
        h.row().state,
        SandboxStatus::from(SandboxState::Quarantined)
    );
    h.assert_retained();
    let db = h.svc.db_conn().unwrap();
    let claim = db::claim_quarantined_sandbox_for_eviction(&db, &h.id, "t").unwrap();
    let page = db::scan::local_artifacts(&db, &mut Default::default()).unwrap();
    drop(db);
    assert_eq!(claim, QuarantinedEvictionClaim::RetainedFilesystemOnlyCopy);
    let h_updated = h.row().updated_at;
    assert!(client::is_retained_filesystem_only_copy_status(
        &h.evict_err(EvictionClaim::Quarantined, Some(&h_updated))
            .await
    ));
    assert!(client::is_retained_filesystem_only_copy_status(
        &h.evict_err(EvictionClaim::SuspendedPinned(Some(h.artifact)), None)
            .await
    ));

    let (snaps, empty) = (h.snaps(), HashSet::new());
    std::fs::create_dir_all(snaps.join("d-operation-other-internal")).unwrap();
    // Restore-upgrade backups are internal and must stay distinct from user
    // snapshots while still holding node drain under their own reason.
    assert!(!is_unrecorded_user_snapshot(&snaps, &backup, &empty).unwrap());
    assert!(!is_unrecorded_user_snapshot(&snaps, "d-operation-other-internal", &empty).unwrap());
    assert!(has_unretired_restore_upgrade_backup(&snaps).unwrap());
    assert_eq!(
        h.svc.snapshot_drain_hold(&h.id).unwrap(),
        Some(SnapshotDrainHold::RetainedRestoreUpgradeBackup)
    );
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

    let ro = H::new();
    let rep = ro.begin(ActivationKind::ColdStart, attempt, true);
    ro.quarantine(rep, ReasonCode::ColdActivationInterrupted, &reason);
    assert!(ro.state_hdr(true).await.unwrap());
    assert_eq!(ro.svc.snapshot_drain_hold(&ro.id).unwrap(), None);
    std::fs::create_dir_all(ro.snaps().join("d-manual-unrecorded")).unwrap();
    assert_eq!(
        ro.svc.snapshot_drain_hold(&ro.id).unwrap(),
        Some(SnapshotDrainHold::UnrecordedUserSnapshots)
    );
    let ro_updated = ro.row().updated_at;
    assert!(client::is_retained_filesystem_only_copy_status(
        &ro.evict_err(EvictionClaim::Quarantined, Some(&ro_updated))
            .await
    ));

    let aid = h.artifact.to_string();
    assert!(
        page.artifacts
            .iter()
            .any(|a| a.local_artifact_id == aid && a.pinned_current)
    );
    assert!(crate::local_artifacts::gc_staging_id(&backup).is_none());

    assert_eq!(h.del_code(None).await, fp);
    H::disk_intact(&backup_dir);
    h.del(Some("operator verified recovery")).await.unwrap();
    h.assert_discarded();
}

#[tokio::test]
async fn c2_crash_recovery_unsafe_quarantine_and_unreadable_snapshots() {
    let (fp, unav) = (Code::FailedPrecondition, Code::Unavailable);
    let marker = client::RESTORE_UPGRADE_RETAINED_BACKUP;
    let code = ReasonCode::ColdActivationInterrupted;

    let (h, attempt) = (H::new(), AttemptId::new());
    let (_, backup_dir) = h.backup(attempt);
    let ep = h.begin(ActivationKind::ColdStart, attempt, true);
    let auth = CleanupRecoveryAuthority::Startup;
    let targets = SandboxManagerService::recover_required_cleanup_targets(&h.svc.db, auth).unwrap();
    assert!(targets.iter().any(|t| t.sandbox_id.to_string() == h.id
        && t.cleanup_id == Some(ep)
        && t.keep_filesystem));
    {
        let db = h.svc.db_conn().unwrap();
        db::complete_cleanup_episode_for_job(&db, &h.id, ep, None)
            .unwrap()
            .unwrap();
    }
    assert_eq!(
        h.row().state,
        SandboxStatus::from(SandboxState::Quarantined)
    );
    h.assert_retained();
    let h_updated = h.row().updated_at;
    assert!(client::is_retained_filesystem_only_copy_status(
        &h.evict_err(EvictionClaim::Quarantined, Some(&h_updated))
            .await
    ));
    H::disk_intact(&backup_dir);

    // Unsafe quarantine + restoring completion preserve retention (row-only eviction + unarmed legacy).
    let h1 = H::new();
    let ep1 = h1.begin(ActivationKind::ColdStart, AttemptId::new(), true);
    h1.quarantine(ep1, code, "runtime not gone");
    h1.assert_retained();
    let h1_updated = h1.row().updated_at;
    assert!(client::is_retained_filesystem_only_copy_status(
        &h1.evict_err(EvictionClaim::Quarantined, Some(&h1_updated))
            .await
    ));

    let h2 = H::new();
    let ep2 = h2.begin(ActivationKind::Restore, AttemptId::new(), true);
    {
        let db = h2.svc.db_conn().unwrap();
        db::request_cleanup_episode(&db, &h2.id, ep2, code, "restore-upgrade interrupted").unwrap();
        db::complete_cleanup_episode_for_job(&db, &h2.id, ep2, None)
            .unwrap()
            .unwrap();
    }
    h2.assert_retained();

    let corrupt = |h: &H| {
        let _ = std::fs::remove_dir_all(h.snaps());
        std::fs::create_dir_all(h.snaps().parent().unwrap()).unwrap();
        std::fs::write(h.snaps(), b"not-a-directory").unwrap();
    };
    for (armed, expect_prefix) in [(true, true), (false, false)] {
        let h = H::new();
        let ep = h.begin(ActivationKind::ColdStart, AttemptId::new(), armed);
        h.quarantine(ep, code, SUSPEND_CAPTURE_UNRESOLVED);
        let reason = h.row().failure_reason.unwrap();
        assert_eq!(reason.starts_with(marker), expect_prefix, "{reason}");
        assert!(reason.contains(SUSPEND_CAPTURE_UNRESOLVED), "{reason}");
        if !armed {
            h.backup(AttemptId::new());
            assert!(h.state_hdr(true).await.unwrap());
        }
        corrupt(&h);
        assert_eq!(h.state_hdr(true).await.unwrap(), expect_prefix);
        h.del(Some("operator-discard")).await.unwrap();
    }
    for s in ["", "; detail", ": detail"] {
        assert!(client::suspend_evidence_requires_retention(Some(&format!(
            "{marker}{s}"
        ))));
    }

    let pending = H::new();
    corrupt(&pending);
    let q = "UPDATE sandboxes SET state = 'suspending', failure_reason = NULL WHERE id = ?1";
    pending.exec(q, &pending.id);
    assert!(client::is_suspend_publication_pending_status(
        &pending.del(None).await.unwrap_err()
    ));
    assert_eq!(pending.del_code(Some("operator-discard")).await, fp);

    let safe = H::new();
    safe.backed_up();
    corrupt(&safe);
    let err = safe.del(None).await.unwrap_err();
    assert!(client::is_retained_filesystem_only_copy_status(&err));
    let msg = err.message();
    assert!(
        msg.contains("cannot verify whether a restore-upgrade backup"),
        "{err}"
    );
    assert!(!msg.contains(&safe.snaps().display().to_string()), "{err}");
    assert_eq!(safe.del_code(Some("operator-discard")).await, unav);
    assert_eq!(safe.state_hdr(true).await.unwrap_err().code(), unav);

    // Mixed-version undecodable row: ordinary State degrades, opt-in retention check fails closed.
    let newer = H::new();
    {
        let db = newer.svc.db_conn().unwrap();
        db::test_fixtures::other_release::newer_worker_state_under_cleanup(&db, &newer.id);
    }
    assert!(!newer.state_hdr(false).await.unwrap());
    assert_eq!(newer.state_hdr(true).await.unwrap_err().code(), unav);

    // Orphaned backup directory without a SQLite row refuses discard and dispatches no cleanup.
    let orphan = H::new();
    *orphan.svc.cleanup_executor.cache_dir.lock().unwrap() = Some(orphan.cache.clone());
    let (_, orphan_dir) = orphan.backup(attempt);
    {
        let db = orphan.svc.db_conn().unwrap();
        db::delete_sandbox(&db, &orphan.id).unwrap();
    }
    assert!(matches!(
        orphan
            .svc
            .admit_retained_filesystem_discard(orphan.pid(), true)
            .await,
        Err(CleanupAdmissionError::DiscardNotApplicable { .. })
    ));
    assert_eq!(orphan.del_code(Some("operator-discard")).await, fp);
    H::disk_intact(&orphan_dir);
    assert!(orphan.cleanups.lock().unwrap().is_empty());
}

#[tokio::test]
async fn orphan_recovery_and_refused_unpersisted_delete_preserve_backups_and_monitoring() {
    // 1. Automatic orphan quarantine recovery refuses canonical cleanup while an
    //    unretired restore-upgrade backup exists or snapshots/ is unreadable.
    let orphan = H::new();
    let orphan_id = {
        let db = orphan.svc.db_conn().unwrap();
        db::test_fixtures::setup_quarantine_recovery_episode(
            &db,
            ReasonCode::OrphanedSandboxRowMissing,
        )
    };
    let claimed = {
        let db = orphan.svc.db_conn().unwrap();
        let candidate = db::scan_quarantine_recovery_candidates(&db)
            .unwrap()
            .candidates
            .into_iter()
            .find(|c| c.sandbox_id == orphan_id)
            .expect("orphan quarantine candidate must be scannable");
        db::claim_quarantine_recovery_candidate(&db, &candidate, db::PlanRejectionRunEffect::Leaves)
            .unwrap()
            .expect("orphan candidate must be claimable")
    };
    let plan = crate::snapshot_restore::QuarantineRecoveryPlan {
        recovery_id: EpisodeId::new(),
        snapshot_id: pplx_space_snapshot_model::SnapshotId::new(),
        storage_uri: "s3://bucket/snapshots/orphan/vmstate?region=us-east-1".to_string(),
        local_artifact_id: None,
        execution_generation: ExecutionGeneration::new(7).unwrap(),
        reason_code: ReasonCode::OrphanedSandboxRowMissing,
    };
    let orphan_snaps = orphan.cache.join(orphan_id.to_string()).join("snapshots");
    let backup_dir = orphan_snaps.join(format!(
        "{RESTORE_UPGRADE_BACKUP_PREFIX}{}",
        AttemptId::new()
    ));
    std::fs::create_dir_all(&backup_dir).unwrap();
    std::fs::write(backup_dir.join("rootfs.ext4"), DISK_BYTES).unwrap();

    let err = orphan
        .svc
        .run_quarantined_orphan_restore(&claimed, &plan)
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("unretired restore-upgrade backup"), "{err}");
    H::disk_intact(&backup_dir);
    assert!(orphan.cleanups.lock().unwrap().is_empty());

    // Unreadable snapshots/ (non-directory) also fails closed without cleanup.
    std::fs::remove_dir_all(&orphan_snaps).unwrap();
    std::fs::write(&orphan_snaps, b"not-a-dir").unwrap();
    let err = orphan
        .svc
        .run_quarantined_orphan_restore(&claimed, &plan)
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("inspect restore-upgrade backup"), "{err}");
    assert!(orphan.cleanups.lock().unwrap().is_empty());

    // 2. When an unpersisted Delete is refused during fallback retention recheck,
    //    both watchdog and snapshot scheduler registrations remain intact.
    let live = H::new();
    live.exec(
        "UPDATE sandboxes SET state = 'started' WHERE id = ?1",
        &live.id,
    );
    live.svc
        .db_conn()
        .unwrap()
        .execute_batch(
            "CREATE TEMP TRIGGER refuse_delete_claim
             BEFORE UPDATE OF state ON main.sandboxes
             WHEN NEW.state = 'deleting'
             BEGIN
                 SELECT RAISE(ABORT, 'scripted delete claim refusal');
             END;",
        )
        .unwrap();
    live.svc.watchdog.rearm_sandbox_from_db(&live.id).await;
    live.svc
        .snapshot_scheduler
        .add_sandbox(live.id.clone(), "default".to_string())
        .await;
    assert!(
        live.svc
            .watchdog
            .sidecar_info_for_test(&live.id)
            .await
            .is_some()
    );
    assert!(live.svc.snapshot_scheduler.is_active(&live.id).await);

    let barrier = Arc::new(crate::service::cleanup_executor::TestAdmissionBarrier {
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Semaphore::new(0),
    });
    *live.svc.cleanup_executor.admission_barrier.lock().unwrap() = Some(Arc::clone(&barrier));
    let svc = live.svc.clone();
    let id = live.id.clone();
    let del_task = tokio::spawn(async move {
        let mut req = internal_request(DeleteRequest {
            sandbox_id: id,
            template_filter: None,
            blocking: true,
            discard_retained_filesystem_reason: None,
        });
        req.extensions_mut()
            .insert(pplx_space_uds_peer_auth::PeerIdentity::new(0, 0, None));
        svc.delete(req).await
    });
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        barrier.entered.notified(),
    )
    .await
    .expect("unpersisted delete reaches admission barrier");
    let (_, fallback_backup) = live.backup(AttemptId::new());
    barrier.release.add_permits(1);
    let err = tokio::time::timeout(std::time::Duration::from_secs(5), del_task)
        .await
        .expect("refused delete completes")
        .unwrap()
        .unwrap_err();
    assert!(
        client::is_retained_filesystem_only_copy_status(&err),
        "{err}"
    );
    H::disk_intact(&fallback_backup);
    assert!(live.cleanups.lock().unwrap().is_empty());
    assert!(
        live.svc
            .watchdog
            .sidecar_info_for_test(&live.id)
            .await
            .is_some(),
        "watchdog registration must stay intact when unpersisted delete is refused"
    );
    assert!(
        live.svc.snapshot_scheduler.is_active(&live.id).await,
        "snapshot scheduler registration must stay intact when unpersisted delete is refused"
    );
}

#[tokio::test]
async fn cross_node_reclaim_backup_guard_refuses_retained_backup_and_unreadable_snapshots() {
    let h = H::new();
    let snaps = h.cache.join(&h.id).join("snapshots");
    assert_eq!(
        h.svc
            .refuse_if_unretired_restore_upgrade_backup(
                &h.id,
                snaps.clone(),
                42_u32,
                "canonical-root reclamation",
            )
            .await
            .unwrap(),
        42
    );
    let (_, backup_path) = h.backup(AttemptId::new());
    let err = h
        .svc
        .refuse_if_unretired_restore_upgrade_backup(
            &h.id,
            snaps.clone(),
            (),
            "canonical-root reclamation",
        )
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("unretired restore-upgrade backup"),
        "{err}"
    );
    H::disk_intact(&backup_path);
    std::fs::remove_dir_all(&snaps).unwrap();
    std::fs::write(&snaps, b"not-a-dir").unwrap();
    let err = h
        .svc
        .refuse_if_unretired_restore_upgrade_backup(&h.id, snaps, (), "canonical-root reclamation")
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("inspect restore-upgrade backup"),
        "{err}"
    );
}

#[tokio::test]
async fn db_retention_deferrals_bypass_artifact_io_and_stop_kill_bypass_delete_saturation() {
    use std::convert::Infallible;
    use tower::{Layer as _, Service as _};

    // 1. Saturate all artifact_io permits and verify DB-established Delete
    //    deferrals (and DB-established operator discard) never wait on disk I/O.
    let retained = H::new();
    let ep = retained.begin(ActivationKind::ColdStart, AttemptId::new(), true);
    retained.quarantine(ep, ReasonCode::ColdActivationInterrupted, "launch failed");
    let _hold_retained_io = retained
        .svc
        .artifact_io
        .clone()
        .acquire_many_owned(crate::service::storage::ARTIFACT_IO_CONCURRENCY as u32)
        .await
        .unwrap();
    let err = tokio::time::timeout(std::time::Duration::from_millis(200), retained.del(None))
        .await
        .expect("RetainedFilesystemOnlyCopy delete must not wait on artifact_io")
        .unwrap_err();
    assert!(client::is_retained_filesystem_only_copy_status(&err));
    tokio::time::timeout(
        std::time::Duration::from_millis(200),
        retained.del(Some("operator-discard")),
    )
    .await
    .expect("DB-proven discard must not wait on artifact_io")
    .unwrap();
    retained.assert_discarded();

    let pending = H::new();
    pending.exec(
        "UPDATE sandboxes SET state = 'suspending', failure_reason = NULL WHERE id = ?1",
        &pending.id,
    );
    let _hold_pending_io = pending
        .svc
        .artifact_io
        .clone()
        .acquire_many_owned(crate::service::storage::ARTIFACT_IO_CONCURRENCY as u32)
        .await
        .unwrap();
    let err = tokio::time::timeout(std::time::Duration::from_millis(200), pending.del(None))
        .await
        .expect("SuspendPublicationPending delete must not wait on artifact_io")
        .unwrap_err();
    assert!(client::is_suspend_publication_pending_status(&err));

    let armed = H::new();
    let _ = armed.begin(ActivationKind::ColdStart, AttemptId::new(), true);
    let _hold_armed_io = armed
        .svc
        .artifact_io
        .clone()
        .acquire_many_owned(crate::service::storage::ARTIFACT_IO_CONCURRENCY as u32)
        .await
        .unwrap();
    let err = tokio::time::timeout(std::time::Duration::from_millis(200), armed.del(None))
        .await
        .expect("armed restore-upgrade delete must not wait on artifact_io")
        .unwrap_err();
    assert!(client::is_retained_filesystem_only_copy_status(&err));

    // 2. Through the RPC restart-admission layer, Delete saturation (both its
    //    64-writer cap and the 256+8 ordinary+Delete ceiling) rejects excess
    //    Deletes with RESOURCE_EXHAUSTED while Stop and Kill keep both writer
    //    slots and cleanup permits.
    let h = H::new();
    let mut layer =
        h.svc
            .restart_admission_layer()
            .layer(tower::service_fn(|_req: http::Request<()>| async {
                Ok::<_, Infallible>(http::Response::new(tonic::body::Body::default()))
            }));
    let grpc_status = |resp: http::Response<tonic::body::Body>| {
        resp.headers()
            .get("grpc-status")
            .map(|v| v.to_str().unwrap().to_string())
    };
    let del_path = "/space.sandbox.manager.v1.SandboxManager/Delete";
    let stop_path = "/space.sandbox.manager.v1.SandboxManager/Stop";
    let kill_path = "/space.sandbox.manager.v1.SandboxManager/Kill";

    let mut held_writer_deletes = Vec::new();
    let mut held_cleanup_deletes = Vec::new();
    for _ in 0..crate::service::cleanup_executor::DELETE_REQUEST_ADMISSION_CAP {
        held_writer_deletes.push(h.svc.state_writer_lease(del_path).unwrap());
        held_cleanup_deletes.push(h.svc.delete_cleanup_request_permit().await.unwrap());
    }
    let del_resp = layer
        .call(http::Request::builder().uri(del_path).body(()).unwrap())
        .await
        .unwrap();
    assert_eq!(grpc_status(del_resp), Some("8".to_string()));
    for path in [stop_path, kill_path] {
        let resp = layer
            .call(http::Request::builder().uri(path).body(()).unwrap())
            .await
            .unwrap();
        assert_eq!(grpc_status(resp), None, "{path} must bypass Delete cap");
    }
    let stop_or_kill = tokio::time::timeout(
        std::time::Duration::from_millis(200),
        h.svc.cleanup_request_permit(),
    )
    .await
    .expect("Stop/Kill cleanup permit must stay available")
    .unwrap();
    drop((stop_or_kill, held_cleanup_deletes, held_writer_deletes));

    let ordinary: Vec<_> = (0..crate::service::drain::MAX_ACTIVE_STATE_WRITERS)
        .map(|_| h.svc.state_writer_lease("SlowWriter").unwrap())
        .collect();
    let reserved_deletes: Vec<_> = (0..8)
        .map(|_| h.svc.state_writer_lease(del_path).unwrap())
        .collect();
    let del_resp = layer
        .call(http::Request::builder().uri(del_path).body(()).unwrap())
        .await
        .unwrap();
    assert_eq!(grpc_status(del_resp), Some("8".to_string()));
    for path in [stop_path, kill_path] {
        let resp = layer
            .call(http::Request::builder().uri(path).body(()).unwrap())
            .await
            .unwrap();
        assert_eq!(
            grpc_status(resp),
            None,
            "{path} must retain Stop/Kill reserved teardown slots"
        );
    }
    drop((reserved_deletes, ordinary));
}
