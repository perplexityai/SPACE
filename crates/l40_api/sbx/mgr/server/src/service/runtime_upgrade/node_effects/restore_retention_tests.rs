//! Proof tests covering restore-upgrade retention, quarantine, crash recovery,
//! eviction refusal, unpersisted fallback, unreadable snapshot dirs, and
//! ordinary vs operator discard delete.

use std::collections::HashSet;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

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
use crate::service::drain;
use crate::service::eviction::{
    EvictionClaim, RESTORE_UPGRADE_BACKUP_PREFIX, SnapshotDrainHold,
    has_unretired_restore_upgrade_backup, is_unrecorded_user_snapshot,
};
use crate::service::recovery::CleanupRecoveryAuthority;
use crate::service::start_support::ActivationCleanupGuard;
use crate::service::storage;
use crate::service::{SandboxManagerService, SandboxManagerServiceOptions};
use crate::state::{SandboxState, SandboxStatus};

const DISK_BYTES: &[u8] = b"e0-plaintext-rootfs-contents-v0";

async fn fast<T>(f: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_millis(200), f)
        .await
        .unwrap()
}

fn assert_msg(err: &Status, sub: &str) {
    assert!(err.message().contains(sub), "{err}");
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
    fn del_req(&self, reason: Option<&str>) -> tonic::Request<DeleteRequest> {
        internal_request(DeleteRequest {
            sandbox_id: self.id.clone(),
            blocking: true,
            template_filter: None,
            discard_retained_filesystem_reason: reason.map(str::to_string),
        })
    }
    async fn del(&self, reason: Option<&str>) -> Result<(), Status> {
        self.svc.delete(self.del_req(reason)).await.map(|_| ())
    }
    fn set_suspending(&self) {
        self.exec(
            "UPDATE sandboxes SET state = 'suspending', failure_reason = NULL WHERE id = ?1",
            &self.id,
        );
    }
    fn assert_quarantined(&self) {
        assert_eq!(
            self.row().state,
            SandboxStatus::from(SandboxState::Quarantined)
        );
    }
    async fn del_retained(&self) -> Status {
        let err = self.del(None).await.unwrap_err();
        assert!(
            client::is_retained_filesystem_only_copy_status(&err),
            "{err}"
        );
        err
    }
    async fn del_pending(&self) {
        let err = self.del(None).await.unwrap_err();
        assert!(client::is_suspend_publication_pending_status(&err), "{err}");
    }
    async fn evict_retained(&self, claim: EvictionClaim, updated_at: Option<&str>) {
        let err = self
            .svc
            .evict_local_sandbox(&self.id, claim, updated_at)
            .await
            .unwrap_err();
        assert!(
            client::is_retained_filesystem_only_copy_status(&err),
            "{err}"
        );
    }
    async fn evict_q_retained(&self) {
        let u = self.row().updated_at;
        self.evict_retained(EvictionClaim::Quarantined, Some(&u))
            .await;
    }
    fn corrupt_snaps(&self) {
        let _ = std::fs::remove_dir_all(self.snaps());
        std::fs::create_dir_all(self.snaps().parent().unwrap()).unwrap();
        std::fs::write(self.snaps(), b"not-a-directory").unwrap();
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
    fn take_all(sem: &Arc<tokio::sync::Semaphore>, n: usize) -> tokio::sync::OwnedSemaphorePermit {
        sem.clone().try_acquire_many_owned(n as u32).unwrap()
    }
    fn saturate_probes(&self) -> tokio::sync::OwnedSemaphorePermit {
        Self::take_all(
            &self.svc.snapshot_probe_io,
            storage::SNAPSHOT_PROBE_IO_CONCURRENCY,
        )
    }
    async fn reclaim_guard(
        &self,
        snaps: PathBuf,
    ) -> Result<(), crate::snapshot_restore::RestoreError> {
        self.svc
            .refuse_if_unretired_restore_upgrade_backup(
                &self.id,
                snaps,
                "canonical-root reclamation",
            )
            .await
    }
    fn assert_discarded(&self) {
        assert!(self.svc.lookup_sandbox(&self.id).is_err());
        let calls = self.cleanups.lock().unwrap();
        assert!(
            calls
                .iter()
                .any(|r| r.sandbox_id == self.id && !r.keep_filesystem)
        );
    }
    fn lock_writer(&self, method: &'static str) -> Result<drain::StateWriterLease, Status> {
        drain::acquire_state_writer(&self.svc.drain_state, method)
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
    assert_msg(
        &armed.del_retained().await,
        "active restore-upgrade retention episode",
    );
    let armed_disc = armed.del(Some("operator-discard")).await.unwrap_err();
    assert_eq!(armed_disc.code(), fp);
    assert_msg(&armed_disc, "restore-upgrade retention episode owns");
    let ep = h.begin(ActivationKind::ColdStart, attempt, true);
    h.del_retained().await;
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
    fb.set_suspending();
    let err = fb
        .unpersisted_err(&adm, Arc::new(AtomicBool::new(false)))
        .await;
    assert!(client::is_suspend_publication_pending_status(&err));

    sus.evict_retained(EvictionClaim::SuspendedPinned(Some(sus.artifact)), None)
        .await;
    assert_msg(
        &sus.del_retained().await,
        "unretired restore-upgrade backup",
    );
    sus.del(Some("operator-discard-test")).await.unwrap();
    sus.assert_discarded();

    // 4. Quarantined row: store + service eviction (row-only and with backup), UUID/symlink/GC, discard.
    h.quarantine(
        ep,
        ReasonCode::ColdActivationFirecrackerLaunchFailed,
        &reason,
    );
    h.assert_quarantined();
    h.assert_retained();
    let db = h.svc.db_conn().unwrap();
    let claim = db::claim_quarantined_sandbox_for_eviction(&db, &h.id, "t").unwrap();
    let page = db::scan::local_artifacts(&db, &mut Default::default()).unwrap();
    drop(db);
    assert_eq!(claim, QuarantinedEvictionClaim::RetainedFilesystemOnlyCopy);
    h.evict_q_retained().await;
    h.evict_retained(EvictionClaim::SuspendedPinned(Some(h.artifact)), None)
        .await;

    let (snaps, empty) = (h.snaps(), HashSet::new());
    std::fs::create_dir_all(snaps.join("d-operation-other-internal")).unwrap();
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
    ro.evict_q_retained().await;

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
    db::complete_cleanup_episode_for_job(&h.svc.db_conn().unwrap(), &h.id, ep, None)
        .unwrap()
        .unwrap();
    h.assert_quarantined();
    h.assert_retained();
    h.evict_q_retained().await;
    H::disk_intact(&backup_dir);

    // Unsafe quarantine + restoring completion preserve retention (row-only eviction + unarmed legacy).
    let h1 = H::new();
    let ep1 = h1.begin(ActivationKind::ColdStart, AttemptId::new(), true);
    h1.quarantine(ep1, code, "runtime not gone");
    h1.assert_retained();
    h1.evict_q_retained().await;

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
        h.corrupt_snaps();
        assert_eq!(h.state_hdr(true).await.unwrap(), expect_prefix);
        h.del(Some("operator-discard")).await.unwrap();
    }
    for s in ["", "; detail", ": detail"] {
        assert!(client::suspend_evidence_requires_retention(Some(&format!(
            "{marker}{s}"
        ))));
    }

    let pending = H::new();
    pending.corrupt_snaps();
    pending.set_suspending();
    pending.del_pending().await;
    assert_eq!(pending.del_code(Some("operator-discard")).await, fp);

    let safe = H::new();
    safe.backed_up();
    safe.corrupt_snaps();
    let err = safe.del_retained().await;
    assert_msg(&err, "cannot verify whether a restore-upgrade backup");
    assert!(
        !err.message().contains(&safe.snaps().display().to_string()),
        "{err}"
    );
    assert_eq!(safe.del_code(Some("operator-discard")).await, unav);
    assert_eq!(safe.state_hdr(true).await.unwrap_err().code(), unav);

    // Mixed-version undecodable row: ordinary State degrades, opt-in retention check fails closed.
    let newer = H::new();
    db::test_fixtures::other_release::newer_worker_state_under_cleanup(
        &newer.svc.db_conn().unwrap(),
        &newer.id,
    );
    assert!(!newer.state_hdr(false).await.unwrap());
    assert_eq!(newer.state_hdr(true).await.unwrap_err().code(), unav);

    // Orphaned backup directory without a SQLite row refuses discard and dispatches no cleanup.
    let orphan = H::new();
    *orphan.svc.cleanup_executor.cache_dir.lock().unwrap() = Some(orphan.cache.clone());
    let (_, orphan_dir) = orphan.backup(attempt);
    db::delete_sandbox(&orphan.svc.db_conn().unwrap(), &orphan.id).unwrap();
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
async fn orphan_recovery_reclaim_guard_and_refused_unpersisted_delete_preserve_backups() {
    let orphan = H::new();
    let orphan_id = db::test_fixtures::setup_quarantine_recovery_episode(
        &orphan.svc.db_conn().unwrap(),
        ReasonCode::OrphanedSandboxRowMissing,
    );
    let claimed = {
        let db = orphan.svc.db_conn().unwrap();
        let cand = db::scan_quarantine_recovery_candidates(&db)
            .unwrap()
            .candidates
            .into_iter()
            .find(|c| c.sandbox_id == orphan_id)
            .unwrap();
        db::claim_quarantine_recovery_candidate(&db, &cand, db::PlanRejectionRunEffect::Leaves)
            .unwrap()
            .unwrap()
    };
    let plan = crate::snapshot_restore::QuarantineRecoveryPlan {
        recovery_id: EpisodeId::new(),
        snapshot_id: pplx_space_snapshot_model::SnapshotId::new(),
        storage_uri: "s3://bucket/snapshots/orphan/vmstate?region=us-east-1".to_string(),
        local_artifact_id: None,
        execution_generation: ExecutionGeneration::new(7).unwrap(),
        reason_code: ReasonCode::OrphanedSandboxRowMissing,
    };
    let snaps = orphan.cache.join(orphan_id.to_string()).join("snapshots");
    let backup_dir = snaps.join(format!(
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
    std::fs::remove_dir_all(&snaps).unwrap();
    std::fs::write(&snaps, b"not-a-dir").unwrap();
    let err = orphan
        .svc
        .run_quarantined_orphan_restore(&claimed, &plan)
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("inspect restore-upgrade backup"), "{err}");
    assert!(orphan.cleanups.lock().unwrap().is_empty());

    // Direct cross-node reclaim guard: empty dir passes, backup and unreadable dir fail closed.
    let rg = H::new();
    let rsnaps = rg.snaps();
    rg.reclaim_guard(rsnaps.clone()).await.unwrap();
    let (_, rg_backup) = rg.backup(AttemptId::new());
    let err = rg
        .reclaim_guard(rsnaps.clone())
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("unretired restore-upgrade backup"), "{err}");
    H::disk_intact(&rg_backup);
    std::fs::remove_dir_all(&rsnaps).unwrap();
    std::fs::write(&rsnaps, b"not-a-dir").unwrap();
    let err = rg.reclaim_guard(rsnaps).await.unwrap_err().to_string();
    assert!(err.contains("inspect restore-upgrade backup"), "{err}");

    // Refused unpersisted Delete fallback preserves watchdog & snapshot scheduler registrations.
    let live = H::new();
    live.exec(
        "UPDATE sandboxes SET state = 'started' WHERE id = ?1",
        &live.id,
    );
    live.svc
        .db_conn()
        .unwrap()
        .execute_batch(
            "CREATE TEMP TRIGGER refuse_delete_claim BEFORE UPDATE OF state ON main.sandboxes \
         WHEN NEW.state = 'deleting' BEGIN SELECT RAISE(ABORT, 'scripted refusal'); END;",
        )
        .unwrap();
    live.svc.watchdog.rearm_sandbox_from_db(&live.id).await;
    live.svc
        .snapshot_scheduler
        .add_sandbox(live.id.clone(), "default".into())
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
    let mut del_req = live.del_req(None);
    del_req
        .extensions_mut()
        .insert(pplx_space_uds_peer_auth::PeerIdentity::new(0, 0, None));
    let svc = live.svc.clone();
    let del_task = tokio::spawn(async move { svc.delete(del_req).await });
    let wait = Duration::from_secs(5);
    tokio::time::timeout(wait, barrier.entered.notified())
        .await
        .unwrap();
    let (_, fallback_backup) = live.backup(AttemptId::new());
    barrier.release.add_permits(1);
    let err = tokio::time::timeout(wait, del_task)
        .await
        .unwrap()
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
            .is_some()
    );
    assert!(live.svc.snapshot_scheduler.is_active(&live.id).await);
}

#[tokio::test]
async fn snapshot_probes_isolate_from_artifact_io_and_db_paths_bypass_probe_saturation() {
    let code = ReasonCode::ColdActivationInterrupted;
    // 1. Bulk artifact_io saturation never blocks ordinary Delete or State probes.
    let iso = H::new();
    let _bulk = H::take_all(&iso.svc.artifact_io, storage::ARTIFACT_IO_CONCURRENCY);
    assert!(!fast(iso.state_hdr(true)).await.unwrap());
    fast(iso.del(None)).await.unwrap();

    // 2. DB-proven Delete deferrals, discard, and legacy State bypass saturated snapshot_probe_io.
    let ret = H::new();
    let ep = ret.begin(ActivationKind::ColdStart, AttemptId::new(), true);
    ret.quarantine(ep, code, "launch failed");
    let _p1 = ret.saturate_probes();
    fast(ret.del_retained()).await;
    fast(ret.del(Some("operator-discard"))).await.unwrap();
    ret.assert_discarded();

    let leg = H::new();
    let ep = leg.begin(ActivationKind::ColdStart, AttemptId::new(), false);
    leg.quarantine(ep, code, SUSPEND_CAPTURE_UNRESOLVED);
    let _p2 = leg.saturate_probes();
    assert!(!fast(leg.state_hdr(true)).await.unwrap());

    let pend = H::new();
    pend.set_suspending();
    let _p3 = pend.saturate_probes();
    fast(pend.del_pending()).await;

    let armed = H::new();
    let _ = armed.begin(ActivationKind::ColdStart, AttemptId::new(), true);
    let _p4 = armed.saturate_probes();
    fast(armed.del_retained()).await;

    // 3. Delete cleanup + state-writer saturation leaves Stop/Kill capacity open.
    let h = H::new();
    let mut del_permits = Vec::new();
    for _ in 0..crate::service::cleanup_executor::DELETE_REQUEST_ADMISSION_CAP {
        del_permits.push(h.svc.delete_cleanup_request_permit().await.unwrap());
    }
    let _sk_permit = fast(h.svc.cleanup_request_permit()).await.unwrap();
    let cap = drain::MAX_ACTIVE_STATE_WRITERS + drain::RESERVED_TEARDOWN_WRITERS;
    let del_m = "/space.sandbox.manager.v1.SandboxManager/Delete";
    let stop_m = "/space.sandbox.manager.v1.SandboxManager/Stop";
    let kill_m = "/space.sandbox.manager.v1.SandboxManager/Kill";
    let writers: Vec<_> = (0..cap).map(|_| h.lock_writer(del_m).unwrap()).collect();
    assert_eq!(
        h.lock_writer(del_m).err().unwrap().code(),
        Code::ResourceExhausted
    );
    let (_stop, _kill) = (
        h.lock_writer(stop_m).unwrap(),
        h.lock_writer(kill_m).unwrap(),
    );
    drop((del_permits, writers));
}

#[tokio::test]
async fn saturated_and_stalled_snapshot_probes_bound_delete_cancel_cleanly_and_release_fences() {
    let h = H::new();
    let hold_probes = h.saturate_probes();

    // 1. Caller cancellation aborts a queued Delete before admission commits.
    let cancel = tokio_util::sync::CancellationToken::new();
    let del_fut =
        crate::service::restart_admission::with_caller_cancelled(cancel.clone(), h.del(None));
    tokio::pin!(del_fut);
    let _ = tokio::time::timeout(Duration::from_millis(50), &mut del_fut)
        .await
        .unwrap_err();
    cancel.cancel();
    assert_eq!(del_fut.await.unwrap_err().code(), Code::Cancelled);
    drop(hold_probes);
    assert_eq!(h.row().state, SandboxStatus::from(SandboxState::Suspended));

    // 2. A stalled blocking scan bounds Delete, State, best-effort State, and reclaim within 1s
    //    and releases cleanup_fence immediately.
    let release = tokio_util::sync::CancellationToken::new();
    *h.svc.snapshot_probe_stall.lock().unwrap() = Some(release.clone());
    h.del_retained().await;
    assert!(matches!(
        h.svc.try_cleanup_fence(&h.id),
        crate::service::cleanup_support::CleanupLockTryResult::Acquired(_)
    ));
    assert_eq!(
        h.state_hdr(true).await.unwrap_err().code(),
        Code::Unavailable
    );
    assert!(!h.svc.probe_restore_upgrade_backup_best_effort(&h.id).await);
    let err = h.reclaim_guard(h.snaps()).await.unwrap_err().to_string();
    assert!(err.contains("timed out"), "{err}");
    release.cancel();
    *h.svc.snapshot_probe_stall.lock().unwrap() = None;
}
