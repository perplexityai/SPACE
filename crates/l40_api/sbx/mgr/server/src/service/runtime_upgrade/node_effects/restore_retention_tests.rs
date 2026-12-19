//! Proof tests for restore-upgrade backup scan guards (eviction, drain,
//! cross-node orphan reclaim), DB retention-marker readers, unreadable
//! snapshot dirs, State header confirmation, and ordinary vs operator discard delete.

use std::collections::HashSet;
use std::fs;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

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
use crate::proto::{DeleteRequest, StateRequest, StopRequest};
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
            .unary(
                "ListOrphanCandidates",
                |_: pplx_space_node_mgr_client::proto::ListOrphanCandidatesRequest| {
                    Ok(
                        pplx_space_node_mgr_client::proto::ListOrphanCandidatesResponse {
                            complete: true,
                            orphan_inventory_coverage: Some(
                                pplx_space_node_mgr_client::proto::OrphanInventoryCoverage {
                                    gateway_run_dirs: i32::from(
                                        pplx_space_node_mgr_client::proto::OrphanResourceState::Enumerated,
                                    ),
                                    root_forward_chain: i32::from(
                                        pplx_space_node_mgr_client::proto::OrphanResourceState::Enumerated,
                                    ),
                                },
                            ),
                            ..Default::default()
                        },
                    )
                },
            )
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
    fn assert_retained(&self, expected: SandboxState) {
        let r = self.row();
        assert_eq!(r.state, expected.into());
        assert_eq!(r.erase_safety(), EraseSafety::RetainedFilesystemOnlyCopy);
        assert!(
            r.failure_reason
                .as_deref()
                .is_some_and(|s| s.starts_with(MARKER))
        );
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

#[tokio::test]
async fn restore_upgrade_retention_blocks_eviction_gc_and_ordinary_delete() {
    let (h, attempt) = (H::new(), AttemptId::new());
    h.mark_backed_up();
    let (backup, backup_dir) = h.backup(attempt);

    // 1. Suspended row with backup: eviction refuses via snapshot scan with disk-only guidance,
    //    while State and ordinary Delete perform no snapshots/ I/O.
    let sus = H::new();
    sus.mark_backed_up();
    sus.backup(attempt);
    assert!(!sus.state_hdr(false).await.unwrap() && !sus.state_hdr(true).await.unwrap());
    let se = sus
        .evict_err(EvictionClaim::SuspendedPinned(Some(sus.artifact)), None)
        .await;
    assert!(is_retained(&se), "{se}");
    assert!(
        se.message()
            .contains("until the backup is retired or the sandbox is deleted")
    );
    assert!(!se.message().contains("discard delete"), "{se}");
    sus.del(None).await.unwrap();
    assert!(sus.svc.lookup_sandbox(&sus.id).is_err());

    // 2. Quarantined row with restore-upgrade marker: DB-backed State header, store + service
    //    eviction, UUID/symlink/GC checks, drain hold, ordinary Delete refusal, and discard.
    h.seed("quarantined", Some(&format!("{MARKER}: cold boot failed")));
    h.assert_retained(SandboxState::Quarantined);
    assert!(!h.state_hdr(false).await.unwrap() && h.state_hdr(true).await.unwrap());
    let (claim, page) = {
        let db = h.svc.db_conn().unwrap();
        let claim = db::claim_quarantined_sandbox_for_eviction(&db, &h.id, "t").unwrap();
        let page = db::scan::local_artifacts(&db, &mut Default::default()).unwrap();
        (claim, page)
    };
    assert_eq!(claim, QuarantinedEvictionClaim::RetainedFilesystemOnlyCopy);
    let del_err = h.del(None).await.unwrap_err();
    assert_eq!(del_err.code(), Code::FailedPrecondition);
    assert!(is_retained(&del_err) && del_err.message().contains("restore-upgrade retention hold"));
    let u = h.row().updated_at;
    let qe = h.evict_err(EvictionClaim::Quarantined, Some(&u)).await;
    assert!(
        is_retained(&qe) && qe.message().contains("explicit discard delete"),
        "{qe}"
    );
    let pe = h
        .evict_err(EvictionClaim::SuspendedPinned(Some(h.artifact)), None)
        .await;
    assert!(is_retained(&pe), "{pe}");

    let (snaps, empty) = (h.snaps(), HashSet::new());
    fs::create_dir_all(snaps.join("d-operation-other-internal")).unwrap();
    assert!(!is_unrecorded_user_snapshot(&snaps, &backup, &empty).unwrap());
    assert!(!is_unrecorded_user_snapshot(&snaps, "d-operation-other-internal", &empty).unwrap());
    assert!(has_backup(&snaps).unwrap());
    let hold = h.svc.snapshot_drain_hold(&h.id).unwrap();
    assert_eq!(hold, Some(SnapshotDrainHold::RetainedRestoreUpgradeBackup));
    let bad_dir = h.cache.join("non-attempt-only");
    for bad in [
        "d-operation-restore-upgrade-",
        "d-operation-restore-upgrade-manual",
        "d-operation-restore-upgrade-0193D1F4-6A2B-7C3D-8E4F-000000000001",
    ] {
        fs::create_dir_all(bad_dir.join(bad)).unwrap();
    }
    assert!(!has_backup(&bad_dir).unwrap());
    let link = h.cache.join("symlink-snapshots");
    symlink(&snaps, &link).unwrap();
    assert!(!has_backup(&link).unwrap());

    let aid = h.artifact.to_string();
    assert!(
        page.artifacts
            .iter()
            .any(|a| a.local_artifact_id == aid && a.pinned_current)
    );
    assert!(crate::local_artifacts::gc_staging_id(&backup).is_none());

    intact(&backup_dir);
    h.del(Some("operator verified recovery")).await.unwrap();
    assert!(h.svc.lookup_sandbox(&h.id).is_err());
    let reqs = h.cleanups.lock().unwrap();
    assert!(
        reqs.iter()
            .any(|r| r.sandbox_id == h.id && !r.keep_filesystem)
    );
}

#[tokio::test]
async fn restore_upgrade_marker_readers_and_unreadable_snapshots() {
    let (fp, unav) = (Code::FailedPrecondition, Code::Unavailable);

    // 1. Row-only marker (no on-disk backup) preserves retention on Failed and Quarantined,
    //    and unrecorded user snapshot drain hold stays distinct.
    let h2 = H::new();
    h2.seed("failed", Some(&format!("{MARKER}: interrupted")));
    h2.assert_retained(SandboxState::Failed);
    assert!(h2.state_hdr(true).await.unwrap());
    assert_eq!(h2.svc.snapshot_drain_hold(&h2.id).unwrap(), None);
    fs::create_dir_all(h2.snaps().join("d-manual-unrecorded")).unwrap();
    let hold2 = h2.svc.snapshot_drain_hold(&h2.id).unwrap();
    assert_eq!(hold2, Some(SnapshotDrainHold::UnrecordedUserSnapshots));
    assert!(is_retained(&h2.del(None).await.unwrap_err()));
    h2.del(Some("operator-discard")).await.unwrap();

    // 2. Restore-upgrade marker vs legacy suspend sentinel: State opt-in header matches only
    //    restore-upgrade rows, never legacy suspend sentinels, even when snapshots/ is corrupt.
    for (reason, expect_hdr) in [
        (format!("{MARKER}: {SUSPEND_CAPTURE_UNRESOLVED}"), true),
        (SUSPEND_CAPTURE_UNRESOLVED.to_string(), false),
    ] {
        let h = H::new();
        h.seed("quarantined", Some(&reason));
        h.corrupt_snaps();
        assert_eq!(h.state_hdr(true).await.unwrap(), expect_hdr);
        h.del(Some("operator-discard")).await.unwrap();
    }
    // Old (origin/main) vs new (PR 1) retention reader parity and divergence:
    // both classify the two legacy sentinels as retained; only PR 1 recognizes MARKER.
    for legacy in [
        db::SUSPEND_PUBLISH_FAILED_NO_ARTIFACT_RUNTIME_GONE,
        SUSPEND_CAPTURE_UNRESOLVED,
    ] {
        assert!(client::legacy_suspend_evidence_requires_retention(Some(
            legacy
        )));
        assert!(client::suspend_evidence_requires_retention(Some(legacy)));
    }
    for s in ["", "; detail", ": detail"] {
        let v = format!("{MARKER}{s}");
        assert!(!client::legacy_suspend_evidence_requires_retention(Some(
            &v
        )));
        assert!(client::suspend_evidence_requires_retention(Some(&v)));
    }
    assert!(!client::is_restore_upgrade_retained_backup_reason(Some(
        "restore_upgrade_retained_backup_extra"
    )));

    // 3. Suspending row with corrupt snapshots/ still refuses with SuspendPublicationPending.
    let pending = H::new();
    pending.corrupt_snaps();
    pending.seed("suspending", None);
    let pe = pending.del(None).await.unwrap_err();
    assert!(client::is_suspend_publication_pending_status(&pe));
    assert_eq!(
        pending
            .del(Some("operator-discard"))
            .await
            .unwrap_err()
            .code(),
        fp
    );

    // 4. Safe row: State/Delete do no snapshots/ I/O; eviction fails closed on unreadable dir.
    let safe = H::new();
    safe.mark_backed_up();
    safe.corrupt_snaps();
    assert!(!safe.state_hdr(true).await.unwrap());
    let sc = EvictionClaim::SuspendedPinned(Some(safe.artifact));
    assert_eq!(safe.evict_err(sc, None).await.code(), unav);
    safe.del(None).await.unwrap();
    assert!(safe.svc.lookup_sandbox(&safe.id).is_err());

    // 5. Mixed-version undecodable row: ordinary State degrades, opt-in check fails closed.
    let newer = H::new();
    {
        let ndb = newer.svc.db_conn().unwrap();
        db::test_fixtures::other_release::newer_worker_state_under_cleanup(&ndb, &newer.id);
    }
    assert!(!newer.state_hdr(false).await.unwrap());
    assert_eq!(newer.state_hdr(true).await.unwrap_err().code(), unav);

    // 6. Orphaned backup without SQLite row refuses discard and dispatches no cleanup.
    let orphan = H::new();
    *orphan.svc.cleanup_executor.cache_dir.lock().unwrap() = Some(orphan.cache.clone());
    let (_, orphan_dir) = orphan.backup(AttemptId::new());
    db::delete_sandbox(&orphan.svc.db_conn().unwrap(), &orphan.id).unwrap();
    let oid = orphan.id.parse().unwrap();
    let adm = orphan
        .svc
        .admit_retained_filesystem_discard(oid, true)
        .await;
    assert!(matches!(
        adm,
        Err(CleanupAdmissionError::DiscardNotApplicable { .. })
    ));
    assert_eq!(
        orphan
            .del(Some("operator-discard"))
            .await
            .unwrap_err()
            .code(),
        fp
    );
    intact(&orphan_dir);
    assert!(orphan.cleanups.lock().unwrap().is_empty());
}

#[tokio::test]
async fn orphan_recovery_reclaim_guard_and_eviction_skips_artifact_io() {
    let orphan = H::new();
    let reason = ReasonCode::OrphanedSandboxRowMissing;
    let (oid, claimed) = {
        let odb = orphan.svc.db_conn().unwrap();
        let oid = db::test_fixtures::setup_quarantine_recovery_episode(&odb, reason);
        let cands = db::scan_quarantine_recovery_candidates(&odb)
            .unwrap()
            .candidates;
        let cand = cands.into_iter().find(|c| c.sandbox_id == oid).unwrap();
        let eff = db::PlanRejectionRunEffect::Leaves;
        let claimed = db::claim_quarantine_recovery_candidate(&odb, &cand, eff)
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
    let backup_dir = snaps.join(format!("{PREFIX}{}", AttemptId::new()));
    fs::create_dir_all(&backup_dir).unwrap();
    fs::write(backup_dir.join("rootfs.ext4"), DISK).unwrap();
    let run = || async {
        svc.run_quarantined_orphan_restore(&claimed, &plan)
            .await
            .unwrap_err()
    };
    let e1 = run().await;
    assert!(matches!(
        e1,
        RestoreError::RetainedFilesystemOnlyCopy { .. }
    ));
    assert!(e1.redacted_detail().is_some());
    assert_eq!(no_progress(&e1), NoProgress::RestoreEvidenceMismatch);
    intact(&backup_dir);
    assert!(orphan.cleanups.lock().unwrap().is_empty());
    fs::remove_dir_all(&snaps).unwrap();
    fs::write(&snaps, b"not-a-dir").unwrap();
    let e2 = run().await;
    assert!(matches!(
        e2,
        RestoreError::InspectRestoreUpgradeBackup { .. }
    ));
    assert!(e2.redacted_detail().is_some());
    assert_eq!(e2.stage_error_kind(), RestoreStageErrorKind::Filesystem);
    assert_eq!(no_progress(&e2), NoProgress::NodeFilesystemFailure);
    assert!(orphan.cleanups.lock().unwrap().is_empty());
    fs::remove_file(&snaps).unwrap();
    let sql = "UPDATE sandboxes SET failure_reason = ?2 WHERE id = ?1";
    svc.db_conn()
        .unwrap()
        .execute(sql, db::fixture::params![&os, MARKER])
        .unwrap();
    let e3 = run().await;
    assert!(matches!(
        e3,
        RestoreError::RetainedFilesystemOnlyCopy { .. }
    ));
    assert!(e3.redacted_detail().is_some() && orphan.cleanups.lock().unwrap().is_empty());

    // Eviction's snapshot scan does not queue behind saturated bulk `artifact_io` permits.
    let ev = H::new();
    ev.mark_backed_up();
    let n = ev.svc.artifact_io.available_permits() as u32;
    let _sat = Arc::clone(&ev.svc.artifact_io)
        .acquire_many_owned(n)
        .await
        .unwrap();
    let (_, bdir) = ev.backup(AttemptId::new());
    let claim = || EvictionClaim::SuspendedPinned(Some(ev.artifact));
    let t = Duration::from_secs(2);
    let r = tokio::time::timeout(t, ev.svc.evict_local_sandbox(&ev.id, claim(), None)).await;
    assert_eq!(
        r.expect("must not stall").unwrap_err().code(),
        Code::FailedPrecondition
    );
    fs::remove_dir_all(&bdir).unwrap();
    let r2 = tokio::time::timeout(t, ev.svc.evict_local_sandbox(&ev.id, claim(), None)).await;
    r2.expect("must not stall").unwrap();
}

#[tokio::test]
async fn stop_preserves_marked_failed_runtime_and_quarantine_reason_stays_non_suspend() {
    let h = H::new();
    let (_, bdir) = h.backup(AttemptId::new());
    h.seed("failed", Some(MARKER));
    let runtime_dir = h._tmp.path().join(&h.id);
    fs::create_dir_all(&runtime_dir).unwrap();
    symlink(&h.cache, runtime_dir.join("fc.pid")).unwrap();

    let req = internal_request(StopRequest {
        sandbox_id: h.id.clone(),
        blocking: true,
        ..Default::default()
    });
    let stop_err = h.svc.stop(req).await.unwrap_err();
    assert_eq!(stop_err.code(), Code::FailedPrecondition);
    assert!(is_retained(&stop_err) && client::is_stop_not_admitted(&stop_err));
    assert!(h.cleanups.lock().unwrap().is_empty());
    h.assert_retained(SandboxState::Failed);
    assert!(is_retained(&h.del(None).await.unwrap_err()));
    intact(&bdir);

    let conn = db::test_conn();
    for (reason, expected_code) in [
        (MARKER, ReasonCode::RuntimeProbeInconsistent),
        (
            SUSPEND_CAPTURE_UNRESOLVED,
            ReasonCode::SuspendSnapshotPublicationFailed,
        ),
    ] {
        let sid = SandboxId::new().to_string();
        db::fixture::insert_test_sandbox(&conn, &sid, SandboxState::Failed);
        db::mark_cleanup_required(&conn, &sid, true, db::CleanupCompletion::Quarantine, reason)
            .unwrap();
        db::complete_row_intent_cleanup(&conn, &sid, db::CleanupCompletion::Quarantine, None)
            .unwrap();
        let row = db::read::sandbox(&conn, &sid).unwrap().unwrap();
        assert_eq!(row.state, SandboxState::Quarantined.into());
        assert_eq!(row.failure_reason.as_deref(), Some(reason));
        let got = db::current_quarantine_reason_wire_value(&conn, &sid).unwrap();
        assert_eq!(got.as_deref(), Some(expected_code.as_str()));
    }
}

#[tokio::test]
async fn interrupted_exchange_displaced_backup_blocks_staging_cleanup() {
    let h = H::new();
    let id: SandboxId = h.id.parse().unwrap();
    let (scope_id, generation, attempt) = (
        pplx_space_snapshot_model::TransferScopeId::new(),
        ExecutionGeneration::new(2).unwrap(),
        AttemptId::new(),
    );
    let old_uri: pplx_space_artifact_model::ExactStorageUri = format!(
        "s3://snapshots/suspend/{id}/{}?region=us-east-1",
        pplx_space_snapshot_model::SnapshotId::new()
    )
    .parse()
    .unwrap();
    let new_uri: pplx_space_artifact_model::ExactStorageUri = format!(
        "s3://snapshots/suspend/{id}/{}?region=us-east-1",
        pplx_space_snapshot_model::SnapshotId::new()
    )
    .parse()
    .unwrap();
    let canonical = h.cache.join(&h.id);
    let staged = h.svc.restore_staging_root(id, scope_id);
    let (mut meta, _) = crate::service::recovery_cross_node::tests::disk_artifact_meta();
    meta.sandbox_id = h.id.clone();
    crate::service::recovery_cross_node::tests::write_received(&staged, &old_uri, &meta);
    crate::snapshot_restore::write_canonical_restore_exchange_receipt(
        &canonical, id, scope_id, generation, attempt, &old_uri, &new_uri,
    )
    .unwrap();
    let scope = db::RestoreTransferScopeRow {
        transfer_scope_id: scope_id,
        execution_generation: Some(generation),
        activation_attempt_id: Some(attempt),
        staging_dir: crate::snapshot_restore::remote_restore_metadata_staging_dir(&h.id, scope_id)
            .to_string_lossy()
            .into_owned(),
    };
    db::insert_restore_transfer_scope(
        &h.svc.db_conn().unwrap(),
        &h.id,
        scope_id,
        Some(generation),
        Some(attempt),
        &scope.staging_dir,
    )
    .unwrap();

    // Displaced root carries an unretired restore-upgrade backup from an older
    // binary's interrupted exchange: every staging-cleanup path fails closed.
    let displaced_snaps = staged.join("snapshots");
    let backup_dir = displaced_snaps.join(format!("{PREFIX}{}", AttemptId::new()));
    fs::create_dir_all(&backup_dir).unwrap();
    fs::write(backup_dir.join("rootfs.ext4"), DISK).unwrap();

    let err = h
        .svc
        .verify_exchanged_restore_remnant(id, &scope, &new_uri)
        .unwrap_err();
    assert!(matches!(
        err,
        RestoreError::RetainedFilesystemOnlyCopy { .. }
    ));
    let retry_err = h
        .svc
        .claim_and_clean_retryable_restore_transfer_scope(&h.id, &scope, generation, attempt)
        .await
        .unwrap_err();
    assert!(matches!(
        retry_err,
        RestoreError::RetainedFilesystemOnlyCopy { .. }
    ));
    // Re-seed a rowless scope (sandbox row removed while scope remains) to cover
    // rowless retirement too.
    db::delete_sandbox(&h.svc.db_conn().unwrap(), &h.id).unwrap();
    db::insert_restore_transfer_scope(
        &h.svc.db_conn().unwrap(),
        &h.id,
        scope_id,
        Some(generation),
        Some(attempt),
        &scope.staging_dir,
    )
    .unwrap();
    let retire_err = h
        .svc
        .retire_rowless_restore_transfer_scope(&h.id, scope.clone())
        .await
        .unwrap_err();
    assert!(is_retained(&retire_err), "{retire_err}");
    intact(&backup_dir);
    assert!(h.cleanups.lock().unwrap().is_empty());

    // Unreadable displaced `snapshots/` fails closed as retryable inspection error.
    fs::remove_dir_all(&displaced_snaps).unwrap();
    fs::write(&displaced_snaps, b"not-a-dir").unwrap();
    let io_err = h
        .svc
        .verify_exchanged_restore_remnant(id, &scope, &new_uri)
        .unwrap_err();
    assert!(matches!(
        io_err,
        RestoreError::InspectRestoreUpgradeBackup { .. }
    ));
    let retire_io = h
        .svc
        .retire_rowless_restore_transfer_scope(&h.id, scope.clone())
        .await
        .unwrap_err();
    assert_eq!(retire_io.code(), Code::Unavailable);

    // Once the displaced backup is retired, remnant verification succeeds.
    fs::remove_file(&displaced_snaps).unwrap();
    h.svc
        .verify_exchanged_restore_remnant(id, &scope, &new_uri)
        .unwrap();
}

#[tokio::test]
async fn eviction_and_drain_fence_displaced_restore_backups() {
    use crate::proto::{
        DrainNodeRequest, PreviewDrainNodeRequest,
        drain_node_request::{Drain, Op},
        drain_node_response::Result as DrainResult,
    };
    use pplx_space_rpc_contracts::drain_node_signals::{
        PREVIEW_EVIDENCE_ERROR_METADATA, PREVIEW_NODE_READ_FAILED,
    };

    let h = H::new();
    let id: SandboxId = h.id.parse().unwrap();
    let scope_id = pplx_space_snapshot_model::TransferScopeId::new();
    let staging_dir = crate::snapshot_restore::remote_restore_metadata_staging_dir(&h.id, scope_id)
        .to_string_lossy()
        .into_owned();
    let staged = h.svc.restore_staging_root(id, scope_id);
    let displaced_snaps = staged.join("snapshots");
    let backup_dir = displaced_snaps.join(format!("{PREFIX}{}", AttemptId::new()));
    fs::create_dir_all(&backup_dir).unwrap();
    fs::write(backup_dir.join("rootfs.ext4"), DISK).unwrap();

    // 1. FailedRestoring eviction with a displaced staging backup (canonical
    // `snapshots/` empty) refuses with retained-copy metadata before mutating
    // the row, and leaves both the row and backup intact.
    {
        let conn = h.svc.db_conn().unwrap();
        conn.execute(
            "UPDATE sandboxes SET state = 'restoring', restore_origin = 'remote', \
             restore_phase = 'artifact_staging', \
             restore_storage_uri = 's3://bucket/suspend/key?region=us-east-1', \
             current_local_artifact_id = NULL, current_local_artifact_kind = NULL, \
             current_local_artifact_origin = NULL, failure_reason = 'staging failed' WHERE id = ?1",
            [&h.id],
        )
        .unwrap();
        db::insert_restore_transfer_scope(&conn, &h.id, scope_id, None, None, &staging_dir)
            .unwrap();
    }
    let updated_at = db::read::sandbox(&h.svc.db_conn().unwrap(), &h.id)
        .unwrap()
        .unwrap()
        .updated_at;
    let err = h
        .svc
        .evict_local_sandbox(&h.id, EvictionClaim::FailedRestoring, Some(&updated_at))
        .await
        .unwrap_err();
    assert!(is_retained(&err), "{err}");
    assert_eq!(
        db::read::sandbox(&h.svc.db_conn().unwrap(), &h.id)
            .unwrap()
            .unwrap()
            .state
            .lifecycle(),
        SandboxState::Restoring
    );
    intact(&backup_dir);
    assert!(h.cleanups.lock().unwrap().is_empty());

    // 2. Rowless scope with a displaced backup blocks both live drain and full
    // drain preview (keeping `report.blocked.len() == evidence.findings.len()`).
    {
        let conn = h.svc.db_conn().unwrap();
        db::delete_sandbox(&conn, &h.id).unwrap();
        db::insert_restore_transfer_scope(&conn, &h.id, scope_id, None, None, &staging_dir)
            .unwrap();
    }
    // Remove canonical cache dir so only the hidden `.{id}.restore-{scope}` dir exists.
    fs::remove_dir_all(h.cache.join(&h.id)).unwrap();
    let drain_req = |generation| {
        internal_request(DrainNodeRequest {
            generation,
            op: Some(Op::Drain(Drain { evacuate: false })),
        })
    };
    let cancel_req = |generation| {
        internal_request(DrainNodeRequest {
            generation,
            op: Some(Op::Cancel(crate::proto::drain_node_request::Cancel {})),
        })
    };
    let preview_req = || {
        internal_request(PreviewDrainNodeRequest {
            include_orphan_inventory: true,
        })
    };
    let preview = h
        .svc
        .preview_drain_node_for_test(preview_req())
        .await
        .unwrap()
        .into_inner();
    let report = preview.report.unwrap();
    let evidence = preview.full_evidence.unwrap();
    assert_eq!(report.blocked.len(), 1);
    assert_eq!(evidence.findings.len(), report.blocked.len());
    assert_eq!(
        evidence.findings[0].code(),
        crate::proto::DrainFindingCode::OrphanCacheDir
    );
    let live = h.svc.drain_node(drain_req(1)).await.unwrap().into_inner();
    let DrainResult::Drain(live_report) = live.result.unwrap() else {
        panic!("expected drain report");
    };
    assert_eq!(live_report.blocked.len(), 1, "{:?}", live_report.blocked);

    // 3. Remnant left by an older binary with no `sandboxes` row and no
    // `sandbox_restore_transfer_scopes` row still blocks live drain and preview.
    h.svc
        .db_conn()
        .unwrap()
        .execute("DELETE FROM sandbox_restore_transfer_scopes", [])
        .unwrap();
    let legacy_live = h.svc.drain_node(drain_req(1)).await.unwrap().into_inner();
    let DrainResult::Drain(legacy_report) = legacy_live.result.unwrap() else {
        panic!("expected drain report");
    };
    assert_eq!(legacy_report.blocked.len(), 1);

    // 4. Malformed rowless scope row fails closed in strict scan, live drain,
    // and full preview, and prevents an otherwise-finished row from being
    // reported as evacuated when the staging scan fails.
    fs::remove_dir_all(&staged).unwrap();
    let other_id = SandboxId::new().to_string();
    let other_artifact = LocalArtifactId::new();
    let other_snap = h.cache.join(&other_id).join("snapshot");
    fs::create_dir_all(&other_snap).unwrap();
    {
        let conn = h.svc.db_conn().unwrap();
        db::fixture::insert_test_sandbox(&conn, &other_id, SandboxState::Suspended);
        db::adopt_suspended_local_artifact(
            &conn,
            &other_id,
            other_artifact,
            &other_snap.to_string_lossy(),
        )
        .unwrap();
        conn.execute(
            "UPDATE local_artifacts SET backup_completed_at = '2026-12-18T12:00:00Z' \
             WHERE local_artifact_id = ?1",
            [&other_artifact.to_string()],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO sandbox_restore_transfer_scopes \
             (sandbox_id, transfer_scope_id, staging_dir, created_at) \
             VALUES (?1, 'not-a-uuid', ?2, '2026-01-01T00:00:00Z')",
            db::fixture::params![&h.id, &staging_dir],
        )
        .unwrap();
    }
    db::scan::rowless_restore_scopes(
        &h.svc.db_conn().unwrap(),
        db::scan::RowlessRestoreScopes::AllStrict,
    )
    .unwrap_err();
    let malformed_live = h.svc.drain_node(drain_req(1)).await.unwrap().into_inner();
    let DrainResult::Drain(malformed_report) = malformed_live.result.unwrap() else {
        panic!("expected drain report");
    };
    assert!(
        malformed_report.evacuated.is_empty(),
        "unconfirmed candidate must not be reported evacuated: {:?}",
        malformed_report.evacuated
    );
    assert!(
        malformed_report.pending.iter().any(|pending| {
            pending.sandbox_id == other_id
                && pending.reason_code() == crate::proto::DrainPendingReason::RecheckRequired
        }),
        "unconfirmed candidate must be marked for recheck: {:?}",
        malformed_report.pending
    );
    assert_eq!(malformed_report.blocked.len(), 1);
    h.svc.drain_node(cancel_req(1)).await.unwrap();
    let malformed_preview = h
        .svc
        .preview_drain_node_for_test(preview_req())
        .await
        .unwrap_err();
    assert_eq!(
        malformed_preview.code(),
        Code::Unavailable,
        "{malformed_preview:?}"
    );
    assert_eq!(
        malformed_preview
            .metadata()
            .get(PREVIEW_EVIDENCE_ERROR_METADATA)
            .unwrap(),
        PREVIEW_NODE_READ_FAILED
    );
}

#[tokio::test]
async fn eviction_lock_contention_stop_unknown_state_and_orphan_scope_io_error() {
    use crate::sandbox_eviction::{SkipReason, claim_refusal_skip_reason};
    use crate::service::write_gate::DrainCompatible;

    // 1. Eviction lock ordering and pre-claim staging contention:
    //    - Artifact lock is tried before staging lock (matching in-place restore),
    //      returning artifact-lock-held `FailedPrecondition` when both are held.
    //    - Staging-only contention on `SuspendedPinned` returns `FailedPrecondition`
    //      classified as `SkipReason::HeldAtExecute` (not `Aborted`), while
    //      cluster-deleted eviction still maps staging contention to `Aborted`.
    let h = H::new();
    h.mark_backed_up();
    {
        let _artifact_guard = h
            .svc
            .write_gate
            .try_lock(&h.id, DrainCompatible::Eviction)
            .expect("artifact lock free");
        let staging_lock = h.svc.auto_lifecycle.staging_lock(&h.id);
        let _staging_guard = staging_lock.lock().await;
        let err = h
            .svc
            .evict_local_sandbox(
                &h.id,
                EvictionClaim::SuspendedPinned(Some(h.artifact)),
                None,
            )
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::FailedPrecondition, "{err}");
        assert!(
            err.metadata()
                .contains_key("x-space-eviction-artifact-lock-held"),
            "artifact lock must be checked before staging lock: {err:?}"
        );
        assert_eq!(
            claim_refusal_skip_reason(&err, true),
            SkipReason::HeldAtExecute
        );
    }
    {
        let staging_lock = h.svc.auto_lifecycle.staging_lock(&h.id);
        let _staging_guard = staging_lock.lock().await;
        let err = h
            .svc
            .evict_local_sandbox(
                &h.id,
                EvictionClaim::SuspendedPinned(Some(h.artifact)),
                None,
            )
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::FailedPrecondition, "{err}");
        assert_eq!(
            claim_refusal_skip_reason(&err, true),
            SkipReason::HeldAtExecute
        );
        assert_eq!(h.row().state.lifecycle(), SandboxState::Suspended);

        let conn = h.svc.db_conn().unwrap();
        let owner =
            pplx_space_accounts::SandboxOwner::platform_user(pplx_space_accounts::UserId::new());
        conn.execute(
            "UPDATE sandboxes SET user = ?1 WHERE id = ?2",
            db::fixture::params![owner.as_str(), &h.id],
        )
        .unwrap();
        db::test_fixtures::aged::sandbox_quiet_since_epoch(&conn, &h.id);
        drop(conn);

        let mut req = tonic::Request::new(crate::proto::EvictClusterDeletedSandboxRequest {
            sandbox_id: h.id.clone(),
        });
        req.extensions_mut()
            .insert(crate::service::PeerIdentity::new(0, 0, None));
        let cluster_err = h.svc.evict_cluster_deleted_sandbox(req).await.unwrap_err();
        assert_eq!(cluster_err.code(), Code::Aborted, "{cluster_err}");
        assert!(
            cluster_err
                .message()
                .contains("restore staging pull in flight"),
            "{cluster_err}"
        );
        assert_eq!(h.row().state.lifecycle(), SandboxState::Suspended);
    }

    // 2. Mixed-version Stop fallback: an unknown lifecycle written by a newer
    //    worker before rollback still allows unfenced Stop to run runtime
    //    cleanup with `keep_filesystem = true` without overwriting the row.
    let mv = H::new();
    mv.seed("started", None);
    {
        let conn = mv.svc.db_conn().unwrap();
        db::test_fixtures::other_release::newer_worker_state(&conn, &mv.id, "newer_worker_state");
    }
    let mv_runtime_dir = mv._tmp.path().join(&mv.id);
    fs::create_dir_all(&mv_runtime_dir).unwrap();
    symlink(&mv.cache, mv_runtime_dir.join("fc.pid")).unwrap();
    let stop_err = mv
        .svc
        .stop(internal_request(StopRequest {
            sandbox_id: mv.id.clone(),
            blocking: true,
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(stop_err.code(), Code::Internal, "{stop_err}");
    assert!(
        !client::is_stop_not_admitted(&stop_err),
        "unknown lifecycle must not be refused pre-admission: {stop_err}"
    );
    assert!(
        stop_err.message().contains("runtime cleanup completed"),
        "{stop_err}"
    );
    {
        let cleanups = mv.cleanups.lock().unwrap();
        assert_eq!(cleanups.len(), 1);
        assert!(cleanups[0].keep_filesystem);
    }
    let stored_state: String = mv
        .svc
        .db_conn()
        .unwrap()
        .query_row(
            "SELECT state FROM sandboxes WHERE id = ?1",
            [&mv.id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(stored_state, "newer_worker_state");

    // 3. Unreadable displaced staging `snapshots/` during orphan-quarantine
    //    scope retirement preserves `InspectRestoreUpgradeBackup` so recovery
    //    classifies it as `NodeFilesystemFailure`.
    #[cfg(unix)]
    if !nix::unistd::geteuid().is_root() {
        use std::os::unix::fs::PermissionsExt;

        let q = H::new();
        let qid: SandboxId = q.id.parse().unwrap();
        let scope_id = pplx_space_snapshot_model::TransferScopeId::new();
        let staged = q.svc.restore_staging_root(qid, scope_id);
        let displaced_snaps = staged.join("snapshots");
        fs::create_dir_all(&displaced_snaps).unwrap();
        fs::set_permissions(&displaced_snaps, fs::Permissions::from_mode(0o000)).unwrap();
        let scope = db::RestoreTransferScopeRow {
            transfer_scope_id: scope_id,
            execution_generation: None,
            activation_attempt_id: None,
            staging_dir: staged.to_string_lossy().into_owned(),
        };
        let result = q
            .svc
            .retire_orphan_quarantine_restore_transfer_scope(&q.id, scope)
            .await;
        fs::set_permissions(&displaced_snaps, fs::Permissions::from_mode(0o755)).unwrap();
        let err = result.unwrap_err();
        assert!(
            matches!(err, RestoreError::InspectRestoreUpgradeBackup { .. }),
            "expected InspectRestoreUpgradeBackup, got: {err:?}"
        );
        assert_eq!(no_progress(&err), NoProgress::NodeFilesystemFailure);
    }
}
