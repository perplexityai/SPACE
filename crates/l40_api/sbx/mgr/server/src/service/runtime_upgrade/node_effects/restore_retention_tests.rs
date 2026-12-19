//! Focused tests for reader-only restore-upgrade retention recognition across
//! protocol helpers, SQLite erase safety, cleanup/delete/discard, eviction,
//! drain hold, and orphan recovery.

use std::collections::HashSet;
use std::fs;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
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
use tonic::{Code, Status};

use crate::db::{
    self, QuarantineRecoveryNoProgressReason as NoProgress, QuarantinedEvictionClaim,
    SUSPEND_CAPTURE_UNRESOLVED, SandboxEraseSafety as EraseSafety,
};
use crate::metrics::snapshot::RestoreStageErrorKind;
use crate::node_manager_transport::fake::{FakeNodeManager, ServedNodeManager};
use crate::proto::DeleteRequest;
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

    fn backup(&self, attempt: AttemptId) -> (String, PathBuf) {
        let name = format!("{PREFIX}{attempt}");
        let dir = self.snaps().join(&name);
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("rootfs.ext4"), DISK).unwrap();
        (name, dir)
    }

    fn mark_backed_up(&self) {
        let sql = "UPDATE local_artifacts SET backup_completed_at = '2026-12-18T12:00:00Z' WHERE local_artifact_id = ?1";
        let conn = self.svc.db_conn().unwrap();
        conn.execute(sql, [&self.artifact.to_string()]).unwrap();
    }

    fn seed(&self, state: &str, reason: Option<&str>) {
        let sql = "UPDATE sandboxes SET state = ?1, cleanup_state = NULL, failure_reason = ?2 WHERE id = ?3";
        let conn = self.svc.db_conn().unwrap();
        conn.execute(sql, db::fixture::params![state, reason, &self.id])
            .unwrap();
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

    async fn evict_err(&self, claim: EvictionClaim, updated_at: Option<&str>) -> Status {
        self.svc
            .evict_local_sandbox(&self.id, claim, updated_at)
            .await
            .unwrap_err()
    }

    fn corrupt_snaps(&self) {
        let snaps = self.snaps();
        let _ = fs::remove_dir_all(&snaps);
        fs::create_dir_all(snaps.parent().unwrap()).unwrap();
        fs::write(&snaps, b"not-a-directory").unwrap();
    }
}

/// Modeled `origin/main` vs PR 1 reader parity and divergence on persisted
/// `failure_reason` values, plus quarantine-reason classification.
#[test]
fn restore_upgrade_old_vs_new_reader_and_quarantine_reason() {
    // Freeze the two legacy sentinel literals as origin/main recognized them so
    // this parity model detects accidental drift in either direction.
    let origin_main_erase_safety = |state: SandboxState, reason: Option<&str>| {
        if matches!(state, SandboxState::Quarantined | SandboxState::Failed)
            && matches!(
                reason,
                Some(
                    "suspend_publish_failed_no_artifact_runtime_gone"
                        | "suspend_capture_unresolved"
                )
            )
        {
            EraseSafety::RetainedFilesystemOnlyCopy
        } else {
            EraseSafety::Safe
        }
    };

    // Both readers agree on the two legacy suspend sentinels.
    for state in [SandboxState::Quarantined, SandboxState::Failed] {
        for legacy in [
            db::SUSPEND_PUBLISH_FAILED_NO_ARTIFACT_RUNTIME_GONE,
            SUSPEND_CAPTURE_UNRESOLVED,
        ] {
            assert_eq!(
                origin_main_erase_safety(state, Some(legacy)),
                EraseSafety::RetainedFilesystemOnlyCopy
            );
            assert_eq!(
                db::sandbox_erase_safety(state, None, Some(legacy)),
                EraseSafety::RetainedFilesystemOnlyCopy
            );
        }
    }

    // Old reader classifies restore_upgrade_retained_backup as Safe (why PR 1
    // has no writers and must be in the rollback floor before writers deploy);
    // new reader classifies exact and delimited forms as RetainedFilesystemOnlyCopy.
    for state in [SandboxState::Quarantined, SandboxState::Failed] {
        for suffix in ["", ": detail", "; detail", " detail"] {
            let reason = format!("{MARKER}{suffix}");
            assert_eq!(
                origin_main_erase_safety(state, Some(&reason)),
                EraseSafety::Safe
            );
            assert_eq!(
                db::sandbox_erase_safety(state, None, Some(&reason)),
                EraseSafety::RetainedFilesystemOnlyCopy
            );
        }
        assert_eq!(
            db::sandbox_erase_safety(state, None, Some("restore_upgrade_retained_backup_extra")),
            EraseSafety::Safe
        );
    }

    // complete_row_intent_cleanup_for_job classifies legacy suspend sentinels as
    // SuspendSnapshotPublicationFailed without misclassifying restore_upgrade_retained_backup.
    let conn = db::test_conn();
    for (reason, expected_code) in [
        (
            db::SUSPEND_PUBLISH_FAILED_NO_ARTIFACT_RUNTIME_GONE,
            ReasonCode::SuspendSnapshotPublicationFailed,
        ),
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
        let recorded: String = conn
            .query_row(
                "SELECT reason_code FROM sandbox_quarantine_state WHERE sandbox_id = ?1",
                db::fixture::params![&id],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(recorded, expected_code.as_str());
    }
}

#[tokio::test]
async fn restore_upgrade_retention_blocks_eviction_drain_and_ordinary_delete() {
    let (h, attempt) = (H::new(), AttemptId::new());
    h.mark_backed_up();
    let (backup, backup_dir) = h.backup(attempt);

    // 1. Suspended row with canonical backup: eviction refuses via snapshot scan;
    //    ordinary Delete still performs no snapshots/ I/O.
    let sus = H::new();
    sus.mark_backed_up();
    sus.backup(attempt);
    let se = sus
        .evict_err(EvictionClaim::SuspendedPinned(Some(sus.artifact)), None)
        .await;
    assert!(is_retained(&se), "{se}");
    assert!(!se.message().contains("discard delete"), "{se}");
    sus.del(None).await.unwrap();
    assert!(sus.svc.lookup_sandbox(&sus.id).is_err());

    // 2. Quarantined row with restore-upgrade marker: store + service eviction,
    //    backup naming/symlink checks, drain hold, ordinary Delete refusal, discard.
    h.seed("quarantined", Some(&format!("{MARKER}: cold boot failed")));
    assert_eq!(
        h.row().erase_safety(),
        EraseSafety::RetainedFilesystemOnlyCopy
    );
    {
        let db = h.svc.db_conn().unwrap();
        assert_eq!(
            db::claim_quarantined_sandbox_for_eviction(&db, &h.id, "t").unwrap(),
            QuarantinedEvictionClaim::RetainedFilesystemOnlyCopy
        );
    }
    let del_err = h.del(None).await.unwrap_err();
    assert_eq!(del_err.code(), Code::FailedPrecondition);
    assert!(is_retained(&del_err) && del_err.message().contains("restore-upgrade retention hold"));
    let u = h.row().updated_at;
    assert!(is_retained(
        &h.evict_err(EvictionClaim::Quarantined, Some(&u)).await
    ));
    assert!(is_retained(
        &h.evict_err(EvictionClaim::SuspendedPinned(Some(h.artifact)), None)
            .await
    ));

    let (snaps, empty) = (h.snaps(), HashSet::new());
    fs::create_dir_all(snaps.join("d-operation-other-internal")).unwrap();
    assert!(!is_unrecorded_user_snapshot(&snaps, &backup, &empty).unwrap());
    assert!(has_backup(&snaps).unwrap());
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
        fs::create_dir_all(bad_dir.join(bad)).unwrap();
    }
    assert!(!has_backup(&bad_dir).unwrap());
    // Pin the exact producer-format literal so prefix drift breaks this test.
    let literal_dir = h.cache.join("producer-literal-only");
    fs::create_dir_all(
        literal_dir.join("d-operation-restore-upgrade-019a0000-0000-7000-8000-000000000001"),
    )
    .unwrap();
    assert!(has_backup(&literal_dir).unwrap());
    let link = h.cache.join("symlink-snapshots");
    symlink(&snaps, &link).unwrap();
    assert!(!has_backup(&link).unwrap());

    // `State` advertises restore-upgrade retention support so the CLI can prove
    // server compatibility before sending a discard for this marker.
    let state_resp = h
        .svc
        .state(internal_request(crate::proto::StateRequest {
            sandbox_ids: vec![h.id.clone()],
        }))
        .await
        .unwrap();
    assert!(client::response_supports_restore_upgrade_retention(
        state_resp.metadata()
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

    // 3. Failed row with marker (no on-disk backup) keeps retention across Stop
    //    (cannot clear failure_reason via Failed -> Stopping) and ordinary Delete;
    //    user snapshot drain hold stays distinct; suspending/missing refuse discard.
    let failed = H::new();
    let failed_reason = format!("{MARKER}: interrupted");
    failed.seed("failed", Some(&failed_reason));
    assert_eq!(
        failed.row().erase_safety(),
        EraseSafety::RetainedFilesystemOnlyCopy
    );
    fs::create_dir_all(failed.snaps().join("d-manual-unrecorded")).unwrap();
    assert_eq!(
        failed.svc.snapshot_drain_hold(&failed.id).unwrap(),
        Some(SnapshotDrainHold::UnrecordedUserSnapshots)
    );
    let stop_err = failed
        .svc
        .admit_selected_cleanup(
            failed.id.parse().unwrap(),
            db::CleanupCompletion::MarkStopped,
            true,
            false,
            None,
            false,
        )
        .await
        .err()
        .expect("Stop should be refused on retained Failed row")
        .into_status();
    assert!(is_retained(&stop_err), "{stop_err}");
    assert_eq!(failed.row().state.to_string(), "failed");
    assert_eq!(
        failed.row().failure_reason.as_deref(),
        Some(failed_reason.as_str())
    );
    assert!(is_retained(&failed.del(None).await.unwrap_err()));
    failed.del(Some("operator-discard")).await.unwrap();

    let pending = H::new();
    pending.corrupt_snaps();
    pending.seed("suspending", None);
    assert!(client::is_suspend_publication_pending_status(
        &pending.del(None).await.unwrap_err()
    ));
    assert_eq!(
        pending
            .del(Some("operator-discard"))
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );

    let orphan = H::new();
    let (_, orphan_dir) = orphan.backup(AttemptId::new());
    db::delete_sandbox(&orphan.svc.db_conn().unwrap(), &orphan.id).unwrap();
    let oid = orphan.id.parse().unwrap();
    assert!(matches!(
        orphan
            .svc
            .admit_retained_filesystem_discard(oid, true)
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
        let cands = db::scan_quarantine_recovery_candidates(&odb)
            .unwrap()
            .candidates;
        let cand = cands.into_iter().find(|c| c.sandbox_id == oid).unwrap();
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
        storage_uri: "s3://bucket/snapshots/orphan/vmstate?region=us-east-1".to_string(),
        local_artifact_id: None,
        execution_generation: ExecutionGeneration::new(7).unwrap(),
        reason_code: reason,
    };
    let (os, svc) = (oid.to_string(), &orphan.svc);
    let snaps = orphan.cache.join(&os).join("snapshots");
    svc.refuse_if_unretired_restore_upgrade_backup(oid, snaps.clone(), "reclaim")
        .await
        .unwrap();

    // Backup directory refuses orphan quarantine recovery.
    let backup_dir = snaps.join(format!("{PREFIX}{}", AttemptId::new()));
    fs::create_dir_all(&backup_dir).unwrap();
    fs::write(backup_dir.join("rootfs.ext4"), DISK).unwrap();
    let e1 = svc
        .run_quarantined_orphan_restore(&claimed, &plan)
        .await
        .unwrap_err();
    assert!(matches!(
        e1,
        RestoreError::RetainedFilesystemOnlyCopy { .. }
    ));
    assert_eq!(no_progress(&e1), NoProgress::RestoreEvidenceMismatch);
    intact(&backup_dir);
    assert!(orphan.cleanups.lock().unwrap().is_empty());

    // Unreadable snapshots/ fails closed as InspectRestoreUpgradeBackup -> NodeFilesystemFailure.
    fs::remove_dir_all(&snaps).unwrap();
    fs::write(&snaps, b"not-a-dir").unwrap();
    let e2 = svc
        .run_quarantined_orphan_restore(&claimed, &plan)
        .await
        .unwrap_err();
    assert!(matches!(
        e2,
        RestoreError::InspectRestoreUpgradeBackup { .. }
    ));
    assert_eq!(e2.stage_error_kind(), RestoreStageErrorKind::Filesystem);
    assert_eq!(no_progress(&e2), NoProgress::NodeFilesystemFailure);
    assert!(orphan.cleanups.lock().unwrap().is_empty());

    // Marker-only row also refuses orphan quarantine recovery.
    fs::remove_file(&snaps).unwrap();
    svc.db_conn()
        .unwrap()
        .execute(
            "UPDATE sandboxes SET failure_reason = ?2 WHERE id = ?1",
            db::fixture::params![&os, MARKER],
        )
        .unwrap();
    let e3 = svc
        .run_quarantined_orphan_restore(&claimed, &plan)
        .await
        .unwrap_err();
    assert!(matches!(
        e3,
        RestoreError::RetainedFilesystemOnlyCopy { .. }
    ));
    assert!(orphan.cleanups.lock().unwrap().is_empty());
}
