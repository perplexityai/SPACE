//! Proof tests for restore-upgrade backup scan guards (eviction, drain,
//! cross-node orphan reclaim), DB retention-marker readers, unreadable
//! snapshot dirs, State header confirmation, and ordinary vs operator discard delete.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use pplx_space_node_mgr_client::proto::{CleanupSandboxRequest, CleanupSandboxResponse};
use pplx_space_sandbox_model::{
    ExecutionGeneration, SandboxActivationAttemptId as AttemptId,
    SandboxCleanupEpisodeId as EpisodeId, SandboxId, SandboxQuarantineReasonCode as ReasonCode,
};
use pplx_space_sbx_mgr_client as client;
use pplx_space_snapshot_model::LocalArtifactId;
use tonic::{Code, Status};

use crate::db::{
    self, QuarantinedEvictionClaim, SUSPEND_CAPTURE_UNRESOLVED, SandboxEraseSafety as EraseSafety,
};
use crate::node_manager_transport::fake::{FakeNodeManager, ServedNodeManager};
use crate::proto::{DeleteRequest, StateRequest, StopRequest};
use crate::service::activation_support::internal_request;
use crate::service::cleanup::CleanupAdmissionError;
use crate::service::eviction::{
    EvictionClaim, RESTORE_UPGRADE_BACKUP_PREFIX, SnapshotDrainHold,
    has_unretired_restore_upgrade_backup, is_unrecorded_user_snapshot,
};
use crate::service::{SandboxManagerService, SandboxManagerServiceOptions};
use crate::state::SandboxState;

const DISK_BYTES: &[u8] = b"e0-plaintext-rootfs-contents-v0";

fn intact(dir: &Path) {
    assert_eq!(std::fs::read(dir.join("rootfs.ext4")).unwrap(), DISK_BYTES);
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
        std::fs::create_dir_all(&snap).unwrap();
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
        let name = format!("{RESTORE_UPGRADE_BACKUP_PREFIX}{attempt}");
        let dir = self.snaps().join(&name);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("rootfs.ext4"), DISK_BYTES).unwrap();
        (name, dir)
    }
    fn mark_backed_up(&self) {
        let sql = "UPDATE local_artifacts SET backup_completed_at = '2026-12-18T12:00:00Z' WHERE local_artifact_id = ?1";
        self.svc
            .db_conn()
            .unwrap()
            .execute(sql, [&self.artifact.to_string()])
            .unwrap();
    }
    fn seed_terminal(&self, state: &str, failure_reason: Option<&str>) {
        let sql = "UPDATE sandboxes SET state = ?1, cleanup_state = NULL, failure_reason = ?2 WHERE id = ?3";
        self.svc
            .db_conn()
            .unwrap()
            .execute(sql, db::fixture::params![state, failure_reason, &self.id])
            .unwrap();
    }
    async fn state_hdr(&self, opt_in: bool) -> Result<bool, Status> {
        let mut req = internal_request(StateRequest {
            sandbox_ids: vec![self.id.clone()],
        });
        if opt_in {
            client::request_retained_restore_upgrade_backup_inspection(&mut req);
        }
        Ok(client::has_retained_restore_upgrade_backup(
            self.svc.state(req).await?.metadata(),
        ))
    }
    fn assert_retained(&self, expected_state: SandboxState) {
        let r = self.row();
        assert_eq!(r.state, expected_state.into());
        assert_eq!(r.erase_safety(), EraseSafety::RetainedFilesystemOnlyCopy);
        let p = client::RESTORE_UPGRADE_RETAINED_BACKUP;
        assert!(
            r.failure_reason
                .as_deref()
                .is_some_and(|s| s.starts_with(p))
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
    async fn del_code(&self, reason: Option<&str>) -> Code {
        self.del(reason).await.unwrap_err().code()
    }
    async fn evict_err(&self, claim: EvictionClaim, updated_at: Option<&str>) -> Status {
        self.svc
            .evict_local_sandbox(&self.id, claim, updated_at)
            .await
            .unwrap_err()
    }
    async fn evict_retained(&self, claim: EvictionClaim, updated_at: Option<&str>) -> Status {
        let err = self.evict_err(claim, updated_at).await;
        assert!(
            client::is_retained_filesystem_only_copy_status(&err),
            "{err}"
        );
        err
    }
    fn corrupt_snaps(&self) {
        let snaps = self.snaps();
        let _ = std::fs::remove_dir_all(&snaps);
        std::fs::create_dir_all(snaps.parent().unwrap()).unwrap();
        std::fs::write(&snaps, b"not-a-directory").unwrap();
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
    let sc = EvictionClaim::SuspendedPinned(Some(sus.artifact));
    let se = sus.evict_retained(sc, None).await;
    assert!(
        se.message()
            .contains("until the backup is retired or the sandbox is deleted")
    );
    assert!(!se.message().contains("discard delete"), "{se}");
    sus.del(None).await.unwrap();
    assert!(sus.svc.lookup_sandbox(&sus.id).is_err());

    // 2. Quarantined row with restore-upgrade marker: DB-backed State header, store + service
    //    eviction, UUID/symlink/GC checks, drain hold, ordinary Delete refusal, and discard.
    let reason = format!(
        "{}: cold boot failed",
        client::RESTORE_UPGRADE_RETAINED_BACKUP
    );
    h.seed_terminal("quarantined", Some(&reason));
    h.assert_retained(SandboxState::Quarantined);
    assert!(!h.state_hdr(false).await.unwrap() && h.state_hdr(true).await.unwrap());
    let db = h.svc.db_conn().unwrap();
    let claim = db::claim_quarantined_sandbox_for_eviction(&db, &h.id, "t").unwrap();
    let page = db::scan::local_artifacts(&db, &mut Default::default()).unwrap();
    drop(db);
    assert_eq!(claim, QuarantinedEvictionClaim::RetainedFilesystemOnlyCopy);
    let del_err = h.del(None).await.unwrap_err();
    assert_eq!(del_err.code(), Code::FailedPrecondition);
    assert!(
        client::is_retained_filesystem_only_copy_status(&del_err),
        "{del_err}"
    );
    assert!(
        del_err.message().contains("restore-upgrade retention hold"),
        "{del_err}"
    );
    let u = h.row().updated_at;
    let qe = h.evict_retained(EvictionClaim::Quarantined, Some(&u)).await;
    assert!(qe.message().contains("explicit discard delete"), "{qe}");
    let pin = EvictionClaim::SuspendedPinned(Some(h.artifact));
    h.evict_retained(pin, None).await;

    let (snaps, empty) = (h.snaps(), HashSet::new());
    std::fs::create_dir_all(snaps.join("d-operation-other-internal")).unwrap();
    assert!(!is_unrecorded_user_snapshot(&snaps, &backup, &empty).unwrap());
    assert!(!is_unrecorded_user_snapshot(&snaps, "d-operation-other-internal", &empty).unwrap());
    assert!(has_unretired_restore_upgrade_backup(&snaps).unwrap());
    let hold = h.svc.snapshot_drain_hold(&h.id).unwrap();
    assert_eq!(hold, Some(SnapshotDrainHold::RetainedRestoreUpgradeBackup));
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
    let sent = h.cleanups.lock().unwrap();
    assert!(
        sent.iter()
            .any(|r| r.sandbox_id == h.id && !r.keep_filesystem)
    );
}

#[tokio::test]
async fn restore_upgrade_marker_readers_and_unreadable_snapshots() {
    let (fp, unav) = (Code::FailedPrecondition, Code::Unavailable);
    let marker = client::RESTORE_UPGRADE_RETAINED_BACKUP;

    // 1. Row-only marker (no on-disk backup) preserves retention on Failed and Quarantined,
    //    and unrecorded user snapshot drain hold stays distinct.
    let h2 = H::new();
    h2.seed_terminal("failed", Some(&format!("{marker}: interrupted")));
    h2.assert_retained(SandboxState::Failed);
    assert!(h2.state_hdr(true).await.unwrap());
    assert_eq!(h2.svc.snapshot_drain_hold(&h2.id).unwrap(), None);
    std::fs::create_dir_all(h2.snaps().join("d-manual-unrecorded")).unwrap();
    let hold2 = h2.svc.snapshot_drain_hold(&h2.id).unwrap();
    assert_eq!(hold2, Some(SnapshotDrainHold::UnrecordedUserSnapshots));
    let del_err = h2.del(None).await.unwrap_err();
    assert!(client::is_retained_filesystem_only_copy_status(&del_err));
    h2.del(Some("operator-discard")).await.unwrap();

    // 2. Restore-upgrade marker vs legacy suspend sentinel: State opt-in header matches only
    //    restore-upgrade rows, never legacy suspend sentinels, even when snapshots/ is corrupt.
    for (reason, expect_hdr) in [
        (format!("{marker}: {SUSPEND_CAPTURE_UNRESOLVED}"), true),
        (SUSPEND_CAPTURE_UNRESOLVED.to_string(), false),
    ] {
        let h = H::new();
        h.seed_terminal("quarantined", Some(&reason));
        h.corrupt_snaps();
        assert_eq!(h.state_hdr(true).await.unwrap(), expect_hdr);
        h.del(Some("operator-discard")).await.unwrap();
    }
    // Old (origin/main) vs new (PR 1) retention reader parity and divergence:
    // both classify the two legacy suspend sentinels as retained, while only
    // the new reader recognizes `restore_upgrade_retained_backup` (old reads Safe,
    // which is why PR 1 ships reader-only with zero writers).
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
        let v = format!("{marker}{s}");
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
    pending.seed_terminal("suspending", None);
    let pe = pending.del(None).await.unwrap_err();
    assert!(client::is_suspend_publication_pending_status(&pe));
    assert_eq!(pending.del_code(Some("operator-discard")).await, fp);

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
    let ndb = newer.svc.db_conn().unwrap();
    db::test_fixtures::other_release::newer_worker_state_under_cleanup(&ndb, &newer.id);
    drop(ndb);
    assert!(!newer.state_hdr(false).await.unwrap());
    assert_eq!(newer.state_hdr(true).await.unwrap_err().code(), unav);

    // 6. Orphaned backup without SQLite row refuses discard and dispatches no cleanup.
    let orphan = H::new();
    *orphan.svc.cleanup_executor.cache_dir.lock().unwrap() = Some(orphan.cache.clone());
    let (_, orphan_dir) = orphan.backup(AttemptId::new());
    db::delete_sandbox(&orphan.svc.db_conn().unwrap(), &orphan.id).unwrap();
    let adm = orphan
        .svc
        .admit_retained_filesystem_discard(orphan.id.parse().unwrap(), true)
        .await;
    assert!(matches!(
        adm,
        Err(CleanupAdmissionError::DiscardNotApplicable { .. })
    ));
    assert_eq!(orphan.del_code(Some("operator-discard")).await, fp);
    intact(&orphan_dir);
    assert!(orphan.cleanups.lock().unwrap().is_empty());
}

#[tokio::test]
async fn orphan_recovery_reclaim_guard_and_eviction_skips_artifact_io() {
    let orphan = H::new();
    let odb = orphan.svc.db_conn().unwrap();
    let reason = ReasonCode::OrphanedSandboxRowMissing;
    let oid = db::test_fixtures::setup_quarantine_recovery_episode(&odb, reason);
    let cands = db::scan_quarantine_recovery_candidates(&odb)
        .unwrap()
        .candidates;
    let cand = cands.into_iter().find(|c| c.sandbox_id == oid).unwrap();
    let eff = db::PlanRejectionRunEffect::Leaves;
    let claimed = db::claim_quarantine_recovery_candidate(&odb, &cand, eff)
        .unwrap()
        .unwrap();
    drop(odb);
    let plan = crate::snapshot_restore::QuarantineRecoveryPlan {
        recovery_id: EpisodeId::new(),
        snapshot_id: pplx_space_snapshot_model::SnapshotId::new(),
        storage_uri: "s3://bucket/snapshots/orphan/vmstate?region=us-east-1".to_string(),
        local_artifact_id: None,
        execution_generation: ExecutionGeneration::new(7).unwrap(),
        reason_code: reason,
    };
    let os = oid.to_string();
    let snaps = orphan.cache.join(&os).join("snapshots");
    let svc = &orphan.svc;
    svc.refuse_if_unretired_restore_upgrade_backup(&os, snaps.clone(), "reclaim")
        .await
        .unwrap();
    let backup_dir = snaps.join(format!(
        "{RESTORE_UPGRADE_BACKUP_PREFIX}{}",
        AttemptId::new()
    ));
    std::fs::create_dir_all(&backup_dir).unwrap();
    std::fs::write(backup_dir.join("rootfs.ext4"), DISK_BYTES).unwrap();
    let e1 = svc
        .run_quarantined_orphan_restore(&claimed, &plan)
        .await
        .unwrap_err()
        .to_string();
    assert!(e1.contains("unretired restore-upgrade backup"), "{e1}");
    intact(&backup_dir);
    assert!(orphan.cleanups.lock().unwrap().is_empty());
    std::fs::remove_dir_all(&snaps).unwrap();
    std::fs::write(&snaps, b"not-a-dir").unwrap();
    let e2 = svc
        .run_quarantined_orphan_restore(&claimed, &plan)
        .await
        .unwrap_err()
        .to_string();
    assert!(e2.contains("inspect restore-upgrade backup"), "{e2}");
    assert!(orphan.cleanups.lock().unwrap().is_empty());
    // Marker-only orphan row (no snapshots/ directory on disk) still refuses residue removal.
    std::fs::remove_file(&snaps).unwrap();
    orphan
        .svc
        .db_conn()
        .unwrap()
        .execute(
            "UPDATE sandboxes SET failure_reason = ?2 WHERE id = ?1",
            db::fixture::params![&os, client::RESTORE_UPGRADE_RETAINED_BACKUP],
        )
        .unwrap();
    let e3 = svc
        .run_quarantined_orphan_restore(&claimed, &plan)
        .await
        .unwrap_err()
        .to_string();
    assert!(e3.contains("retained-filesystem hold"), "{e3}");
    assert!(orphan.cleanups.lock().unwrap().is_empty());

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
    std::fs::remove_dir_all(&bdir).unwrap();
    let r = tokio::time::timeout(t, ev.svc.evict_local_sandbox(&ev.id, claim(), None)).await;
    r.expect("must not stall").unwrap();
}

#[tokio::test]
async fn stop_preserves_marked_failed_runtime_and_quarantine_reason_stays_non_suspend() {
    let h = H::new();
    let (_, bdir) = h.backup(AttemptId::new());
    h.svc
        .db_conn()
        .unwrap()
        .execute(
            "UPDATE sandboxes SET state = 'failed', current_local_artifact_id = NULL, \
             current_local_artifact_kind = NULL, current_local_artifact_origin = NULL, \
             failure_reason = ?2 WHERE id = ?1",
            db::fixture::params![&h.id, client::RESTORE_UPGRADE_RETAINED_BACKUP],
        )
        .unwrap();
    let runtime_dir = h._tmp.path().join(&h.id);
    std::fs::create_dir_all(&runtime_dir).unwrap();
    std::os::unix::fs::symlink(&h.cache, runtime_dir.join("fc.pid")).unwrap();

    let stop_err = h
        .svc
        .stop(internal_request(StopRequest {
            sandbox_id: h.id.clone(),
            blocking: true,
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(stop_err.code(), Code::FailedPrecondition);
    assert!(
        client::is_retained_filesystem_only_copy_status(&stop_err),
        "{stop_err}"
    );
    assert!(client::is_stop_not_admitted(&stop_err), "{stop_err}");
    assert!(h.cleanups.lock().unwrap().is_empty());
    let row = h.row();
    assert_eq!(row.state, SandboxState::Failed.into());
    assert_eq!(
        row.failure_reason.as_deref(),
        Some(client::RESTORE_UPGRADE_RETAINED_BACKUP)
    );
    assert_eq!(row.erase_safety(), EraseSafety::RetainedFilesystemOnlyCopy);
    assert!(client::is_retained_filesystem_only_copy_status(
        &h.del(None).await.unwrap_err()
    ));
    intact(&bdir);

    // Row-intent quarantine completion must not classify restore-upgrade retention as a suspend
    // snapshot publication failure, while keeping legacy suspend sentinels classified as such.
    let conn = db::test_conn();
    for (reason, expected_code) in [
        (
            client::RESTORE_UPGRADE_RETAINED_BACKUP,
            ReasonCode::RuntimeProbeInconsistent,
        ),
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
        assert_eq!(
            db::current_quarantine_reason_wire_value(&conn, &sid)
                .unwrap()
                .as_deref(),
            Some(expected_code.as_str())
        );
    }
}
