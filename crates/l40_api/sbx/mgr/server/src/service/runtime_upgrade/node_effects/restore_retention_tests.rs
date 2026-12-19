//! Proof tests covering restore-upgrade retention, quarantine, crash recovery,
//! eviction refusal, unpersisted fallback, unreadable snapshot dirs, and
//! ordinary vs operator discard delete.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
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
use crate::service::cleanup::{CleanupAdmission, CleanupAdmissionError};
use crate::service::eviction::{
    EvictionClaim, RESTORE_UPGRADE_BACKUP_PREFIX, SnapshotDrainHold,
    has_unretired_restore_upgrade_backup, is_unrecorded_user_snapshot,
};
use crate::service::recovery::CleanupRecoveryAuthority;
use crate::service::start_support::ActivationCleanupGuard;
use crate::service::{SandboxManagerService, SandboxManagerServiceOptions};
use crate::state::{SandboxState, SandboxStatus};

const DISK_BYTES: &[u8] = b"e0-plaintext-rootfs-contents-v0";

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
    async fn del_not_admitted(&self) -> Status {
        let err = self.del(None).await.unwrap_err();
        assert_eq!(err.code(), Code::Aborted, "{err}");
        assert!(client::is_delete_not_admitted(&err), "{err}");
        assert!(
            client::is_suspend_publication_pending_status(&err),
            "delete_not_admitted_status must preserve legacy deferral for rollback-target readers: {err}"
        );
        assert!(
            !client::is_retained_filesystem_only_copy_status(&err),
            "retryable refusal must not classify as terminal 409 RetainedFilesystemOnlyCopy: {err}"
        );
        err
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
    async fn evict_retained(&self, claim: EvictionClaim, updated_at: Option<&str>) -> Status {
        let err = self
            .svc
            .evict_local_sandbox(&self.id, claim, updated_at)
            .await
            .unwrap_err();
        assert!(
            client::is_retained_filesystem_only_copy_status(&err),
            "{err}"
        );
        err
    }
    async fn evict_q_retained(&self) -> Status {
        let u = self.row().updated_at;
        self.evict_retained(EvictionClaim::Quarantined, Some(&u))
            .await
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

    // 2. Armed in Starting: isolated armed row (no backup) refuses ordinary Delete with a
    //    retryable delete-not-admitted deferral (not terminal 409) and rejects discard; armed row
    //    with backup also keeps backup intact.
    let fp = Code::FailedPrecondition;
    let armed = H::new();
    let _ = armed.begin(ActivationKind::ColdStart, attempt, true);
    assert_msg(
        &armed.del_not_admitted().await,
        "active restore-upgrade retention episode",
    );
    let armed_disc = armed.del(Some("operator-discard")).await.unwrap_err();
    assert_eq!(armed_disc.code(), fp);
    assert_msg(&armed_disc, "restore-upgrade retention episode owns");
    let ep = h.begin(ActivationKind::ColdStart, attempt, true);
    h.del_not_admitted().await;
    H::disk_intact(&backup_dir);

    // 3. Suspended row with backup: eviction refuses via the existing snapshot scan with
    //    disk-only guidance (not discard-only), while State and ordinary Delete perform no
    //    snapshots/ I/O; BEGIN failure fails with delete_not_admitted_status for both ordinary
    //    and discard Delete without an extra SQLite read.
    let sus = H::new();
    sus.backed_up();
    sus.backup(attempt);
    assert!(!sus.state_hdr(false).await.unwrap() && !sus.state_hdr(true).await.unwrap());
    let sus_evict = sus
        .evict_retained(EvictionClaim::SuspendedPinned(Some(sus.artifact)), None)
        .await;
    assert_msg(
        &sus_evict,
        "until the backup is retired or the sandbox is deleted",
    );
    assert!(
        !sus_evict.message().contains("discard delete"),
        "disk-only eviction refusal should not claim discard delete is required: {sus_evict}"
    );
    sus.del(None).await.unwrap();
    sus.assert_discarded();

    let fb = H::new();
    fb.backed_up();
    for discard in [false, true] {
        assert!(matches!(
            fb.admit_open_tx(discard).await,
            Err(CleanupAdmissionError::Status(s))
                if s.code() == Code::Aborted
                    && client::is_delete_not_admitted(&s)
                    && client::is_suspend_publication_pending_status(&s)
        ));
    }

    // 4. Quarantined row: DB-backed State header, store + service eviction (row-only and with
    //    backup), UUID/symlink/GC, ordinary Delete refusal, and operator discard.
    h.quarantine(
        ep,
        ReasonCode::ColdActivationFirecrackerLaunchFailed,
        &reason,
    );
    h.assert_quarantined();
    h.assert_retained();
    assert!(!h.state_hdr(false).await.unwrap() && h.state_hdr(true).await.unwrap());
    let db = h.svc.db_conn().unwrap();
    let claim = db::claim_quarantined_sandbox_for_eviction(&db, &h.id, "t").unwrap();
    let page = db::scan::local_artifacts(&db, &mut Default::default()).unwrap();
    drop(db);
    assert_eq!(claim, QuarantinedEvictionClaim::RetainedFilesystemOnlyCopy);
    assert_msg(&h.del_retained().await, "restore-upgrade retention hold");
    assert_msg(&h.evict_q_retained().await, "explicit discard delete");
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

    // Ordinary Delete and State do no snapshots/ I/O on a safe row, while eviction fails closed on
    // an unreadable snapshots directory.
    let safe = H::new();
    safe.backed_up();
    safe.corrupt_snaps();
    assert!(!safe.state_hdr(true).await.unwrap());
    let evict_err = safe
        .svc
        .evict_local_sandbox(
            &safe.id,
            EvictionClaim::SuspendedPinned(Some(safe.artifact)),
            None,
        )
        .await
        .unwrap_err();
    assert_eq!(evict_err.code(), unav);
    safe.del(None).await.unwrap();
    safe.assert_discarded();

    // Mixed-version undecodable row and undecodable cleanup ownership: ordinary State degrades,
    // opt-in retention check fails closed, and full Delete RPC returns delete_not_admitted_status
    // (preserving legacy deferral) without dispatching cleanup.
    let newer = H::new();
    let (_, newer_dir) = newer.backup(attempt);
    db::test_fixtures::other_release::newer_worker_state_under_cleanup(
        &newer.svc.db_conn().unwrap(),
        &newer.id,
    );
    assert!(!newer.state_hdr(false).await.unwrap());
    assert_eq!(newer.state_hdr(true).await.unwrap_err().code(), unav);
    newer.del_not_admitted().await;
    H::disk_intact(&newer_dir);
    assert!(newer.cleanups.lock().unwrap().is_empty());

    let bad_ep = H::new();
    let (_, bad_ep_dir) = bad_ep.backup(attempt);
    let _ = bad_ep.begin(ActivationKind::ColdStart, attempt, true);
    bad_ep.exec(
        "UPDATE sandbox_cleanup_episodes SET cleanup_id = 'not-a-uuid' WHERE sandbox_id = ?1",
        &bad_ep.id,
    );
    bad_ep.del_not_admitted().await;
    H::disk_intact(&bad_ep_dir);
    assert!(bad_ep.cleanups.lock().unwrap().is_empty());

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

    // Refused unpersisted Delete fallback enforces DB retention holds, SuspendPublicationPending
    // precedence, and undecodable-row fail-closed refusal without dispatching node cleanup or
    // dropping monitoring registrations.
    async fn run_fallback(h: &H, mutate_during_barrier: impl FnOnce(&H)) -> Status {
        let wait = Duration::from_secs(5);
        h.exec(
            "UPDATE sandboxes SET state = 'started' WHERE id = ?1",
            &h.id,
        );
        h.svc
            .db_conn()
            .unwrap()
            .execute_batch(
                "CREATE TEMP TRIGGER refuse_delete_claim BEFORE UPDATE OF state ON main.sandboxes \
             WHEN NEW.state = 'deleting' BEGIN SELECT RAISE(ABORT, 'scripted refusal'); END;",
            )
            .unwrap();
        let barrier = Arc::new(crate::service::cleanup_executor::TestAdmissionBarrier {
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Semaphore::new(0),
        });
        *h.svc.cleanup_executor.admission_barrier.lock().unwrap() = Some(Arc::clone(&barrier));
        let mut req = h.del_req(None);
        req.extensions_mut()
            .insert(pplx_space_uds_peer_auth::PeerIdentity::new(0, 0, None));
        let svc = h.svc.clone();
        let task = tokio::spawn(async move { svc.delete(req).await });
        tokio::time::timeout(wait, barrier.entered.notified())
            .await
            .unwrap();
        mutate_during_barrier(h);
        barrier.release.add_permits(1);
        tokio::time::timeout(wait, task)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err()
    }

    let live = H::new();
    live.svc.watchdog.rearm_sandbox_from_db(&live.id).await;
    live.svc
        .snapshot_scheduler
        .add_sandbox(live.id.clone(), "default".into())
        .await;
    let mut fallback_backup = PathBuf::new();
    let err = run_fallback(&live, |h| {
        fallback_backup = h.backup(AttemptId::new()).1;
        h.exec(
            &format!(
                "UPDATE sandboxes SET state = 'quarantined', failure_reason = '{}' WHERE id = ?1",
                client::RESTORE_UPGRADE_RETAINED_BACKUP
            ),
            &h.id,
        );
    })
    .await;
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

    let susp = H::new();
    let err = run_fallback(&susp, H::set_suspending).await;
    assert!(client::is_suspend_publication_pending_status(&err), "{err}");
    assert!(susp.cleanups.lock().unwrap().is_empty());

    let bad_fb = H::new();
    let err = run_fallback(&bad_fb, |h| {
        db::test_fixtures::other_release::newer_worker_state_under_cleanup(
            &h.svc.db_conn().unwrap(),
            &h.id,
        );
    })
    .await;
    assert!(client::is_delete_not_admitted(&err), "{err}");
    assert!(bad_fb.cleanups.lock().unwrap().is_empty());
}

#[tokio::test]
async fn delete_refusals_serialize_under_fence_and_eviction_skips_artifact_io() {
    let wait = Duration::from_secs(5);

    // Pre-admission Delete decode errors wait behind an in-flight Delete's cleanup fence before
    // returning `delete_not_admitted_status`, and observe deletion if D1 removed the row.
    for (sql, d1_deletes) in [
        (
            "UPDATE sandbox_cleanup_episodes SET cleanup_id = 'not-a-uuid' WHERE sandbox_id = ?1",
            false,
        ),
        (
            "UPDATE sandbox_cleanup_episodes SET cleanup_id = 'not-a-uuid' WHERE sandbox_id = ?1",
            true,
        ),
        (
            "UPDATE sandboxes SET uuid8 = 'BAD!LABEL' WHERE id = ?1",
            false,
        ),
    ] {
        let h = H::new();
        if sql.contains("sandbox_cleanup_episodes") {
            let _ = h.begin(ActivationKind::ColdStart, AttemptId::new(), true);
        }
        h.exec(sql, &h.id);
        let d1 = crate::service::cleanup_support::CleanupLockGuard::new(
            Arc::clone(&h.svc.cleanup_locks),
            h.id.clone(),
            h.svc.cleanup_lock(&h.id),
        )
        .lock_owned()
        .await;
        let mut req = h.del_req(None);
        req.extensions_mut()
            .insert(pplx_space_uds_peer_auth::PeerIdentity::new(0, 0, None));
        let svc = h.svc.clone();
        let mut d2 = tokio::spawn(async move { svc.delete(req).await });
        tokio::time::timeout(Duration::from_millis(80), &mut d2)
            .await
            .unwrap_err();
        if d1_deletes {
            h.exec(
                "DELETE FROM sandbox_cleanup_episodes WHERE sandbox_id = ?1",
                &h.id,
            );
            h.exec("DELETE FROM sandboxes WHERE id = ?1", &h.id);
        }
        drop(d1);
        let res = tokio::time::timeout(wait, d2).await.unwrap().unwrap();
        if d1_deletes {
            assert!(res.is_ok(), "{res:?}");
        } else {
            let err = res.unwrap_err();
            assert!(
                client::is_delete_not_admitted(&err)
                    && client::is_suspend_publication_pending_status(&err),
                "{err}"
            );
        }
        assert!(h.cleanups.lock().unwrap().is_empty());
    }

    // Pending delete-receipt read error inside fenced admission returns delete_not_admitted_status.
    let rcpt = H::new();
    rcpt.svc
        .db_conn()
        .unwrap()
        .execute_batch("DROP TABLE auto_lifecycle_delete_outbox;")
        .unwrap();
    rcpt.del_not_admitted().await;
    assert!(rcpt.cleanups.lock().unwrap().is_empty());

    // Eviction's snapshot scan does not queue behind saturated bulk `artifact_io` permits.
    let ev = H::new();
    ev.backed_up();
    let _sat = Arc::clone(&ev.svc.artifact_io)
        .acquire_many_owned(ev.svc.artifact_io.available_permits() as u32)
        .await
        .unwrap();
    let (_, bdir) = ev.backup(AttemptId::new());
    let claim = || EvictionClaim::SuspendedPinned(Some(ev.artifact));
    let err = tokio::time::timeout(
        Duration::from_secs(2),
        ev.svc.evict_local_sandbox(&ev.id, claim(), None),
    )
    .await
    .expect("eviction snapshot scan must not stall on artifact_io")
    .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    std::fs::remove_dir_all(&bdir).unwrap();
    tokio::time::timeout(
        Duration::from_secs(2),
        ev.svc.evict_local_sandbox(&ev.id, claim(), None),
    )
    .await
    .expect("eviction claim must not stall on artifact_io")
    .unwrap();
}
