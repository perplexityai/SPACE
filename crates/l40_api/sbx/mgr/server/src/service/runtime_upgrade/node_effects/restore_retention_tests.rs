//! Standalone S1a proof tests covering restore-upgrade retention, quarantine,
//! crash recovery, eviction refusal, and ordinary vs discard delete (C2).

use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::Arc;

use pplx_space_artifact_model::SandboxArtifactMetadata;
use pplx_space_cpu_arch::Arch;
use pplx_space_execution_spec::{ExecutionMetadata, SnapshotExecutionMetadata};
use pplx_space_node_mgr_client::proto::{
    CleanupSandboxRequest, CleanupSandboxResponse, CreateBtrfsSnapshotRequest,
    CreateBtrfsSnapshotResponse,
};
use pplx_space_node_runtime_core::catalog::CompiledEnvironment;
use pplx_space_sandbox_model::{
    ExecutionGeneration, SandboxActivationAttemptId, SandboxCleanupEpisodeId, SandboxId,
    SandboxQuarantineReasonCode, SandboxRuntimeLabel,
};
use pplx_space_sbx_mgr_client::{
    RESTORE_UPGRADE_RETAINED_BACKUP, suspend_evidence_requires_retention,
};
use pplx_space_snapshot_model::LocalArtifactId;
use tonic::Status;

use super::backup_snapshot_name;
use crate::db::{
    self, ActivationKind, ActivationRouteAdmission, QuarantinedEvictionClaim,
    SUSPEND_CAPTURE_UNRESOLVED, SandboxEraseSafety, SandboxRow,
};
use crate::node_manager_transport::fake::{FakeNodeManager, ServedNodeManager};
use crate::proto::DeleteRequest;
use crate::service::activation_support::internal_request;
use crate::service::eviction::{
    EvictionClaim, is_unrecorded_user_snapshot, unretired_restore_upgrade_backups,
};
use crate::service::recovery::CleanupRecoveryAuthority;
use crate::service::start_support::ActivationCleanupGuard;
use crate::service::{SandboxManagerService, SandboxManagerServiceOptions};
use crate::state::{SandboxState, SandboxStatus};

const E0_DISK_BYTES: &[u8] = b"e0-plaintext-rootfs-contents-v0";

fn compiled_e0() -> ExecutionMetadata {
    let compiled = CompiledEnvironment::for_architecture(Arch::X86_64).unwrap();
    compiled[0].definition().execution_requirements().unwrap()
}

fn snapshot_json_bytes(sandbox_id: &str, execution: &ExecutionMetadata) -> Vec<u8> {
    let exec = SnapshotExecutionMetadata::new(execution.clone()).unwrap();
    serde_json::to_vec(&serde_json::json!({
        "version": crate::snapshot_upload::SNAPSHOT_METADATA_VERSION,
        "execution": exec,
        "sandbox_id": sandbox_id,
        "size_bytes": E0_DISK_BYTES.len(),
        "rootfs_size_bytes": E0_DISK_BYTES.len(),
        "created_at": "2026-12-18T00:00:00Z",
        "source": { "runtime": "fc", "template_id": "seed", "content_hash": "0".repeat(64) },
        "encrypted": false,
    }))
    .unwrap()
}

struct RetentionHarness {
    _tmp: tempfile::TempDir,
    cache: PathBuf,
    _node: ServedNodeManager,
    service: SandboxManagerService,
    sandbox_id: String,
    local_artifact_id: LocalArtifactId,
}

impl RetentionHarness {
    fn new() -> Self {
        let e0 = compiled_e0();
        let tmp = tempfile::tempdir().unwrap();
        let cache = tmp.path().join("cache");
        let conn = db::test_conn();
        let id = SandboxId::new();
        let sandbox_id = id.to_string();

        db::fixture::insert_test_sandbox(&conn, &sandbox_id, SandboxState::Suspended);
        conn.execute(
            "UPDATE sandboxes SET template_hash = ?2 WHERE id = ?1",
            [&sandbox_id, &"0".repeat(64)],
        )
        .unwrap();
        db::upsert_sandbox_execution_metadata(&conn, &sandbox_id, &e0).unwrap();

        let sandbox_dir = cache.join(&sandbox_id);
        let (instance_dir, snapshot_dir) =
            (sandbox_dir.join("instance"), sandbox_dir.join("snapshot"));
        std::fs::create_dir_all(&instance_dir).unwrap();
        std::fs::create_dir_all(&snapshot_dir).unwrap();
        let meta = SandboxArtifactMetadata::new(id, e0.clone(), "seed".parse().unwrap(), None);
        for (path, bytes) in [
            (instance_dir.join("rootfs.ext4"), E0_DISK_BYTES.to_vec()),
            (
                sandbox_dir.join("metadata.json"),
                serde_json::to_vec(&meta).unwrap(),
            ),
            (snapshot_dir.join("vmstate"), b"e0-vmstate".to_vec()),
            (snapshot_dir.join("memory"), b"e0-memory".to_vec()),
            (snapshot_dir.join("rootfs.ext4"), E0_DISK_BYTES.to_vec()),
            (
                snapshot_dir.join("runtime.json"),
                serde_json::to_vec(&SnapshotExecutionMetadata::new(e0.clone()).unwrap()).unwrap(),
            ),
            (
                snapshot_dir.join("snapshot.json"),
                snapshot_json_bytes(&sandbox_id, &e0),
            ),
        ] {
            std::fs::write(path, bytes).unwrap();
        }

        let local_artifact_id = LocalArtifactId::new();
        db::adopt_suspended_local_artifact(
            &conn,
            &sandbox_id,
            local_artifact_id,
            &snapshot_dir.to_string_lossy(),
        )
        .unwrap();

        let cache_for_snap = cache.clone();
        let node = FakeNodeManager::default()
            .unary(
                "CreateBtrfsSnapshot",
                move |req: CreateBtrfsSnapshotRequest| {
                    let sbx_dir = cache_for_snap.join(&req.sandbox_id);
                    let dst = sbx_dir.join("snapshots").join(&req.snapshot_name);
                    std::fs::create_dir_all(&dst).unwrap();
                    std::fs::copy(
                        sbx_dir.join("instance/rootfs.ext4"),
                        dst.join("rootfs.ext4"),
                    )
                    .unwrap();
                    Ok(CreateBtrfsSnapshotResponse {})
                },
            )
            .unary("CleanupSandbox", |_: CleanupSandboxRequest| {
                Ok(CleanupSandboxResponse::default())
            })
            .serve();

        let service = SandboxManagerService::new_with_options(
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
            service,
            sandbox_id,
            local_artifact_id,
        }
    }

    fn create_backup(&self, attempt_id: SandboxActivationAttemptId) -> (String, PathBuf) {
        let name = backup_snapshot_name(attempt_id);
        let dir = self
            .cache
            .join(&self.sandbox_id)
            .join("snapshots")
            .join(&name);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("rootfs.ext4"), E0_DISK_BYTES).unwrap();
        (name, dir)
    }

    fn mark_backup_completed(&self) {
        let db = self.service.db_conn().unwrap();
        db.execute(
            "UPDATE local_artifacts SET backup_completed_at = '2026-12-18T12:00:00Z' \
             WHERE local_artifact_id = ?1",
            [self.local_artifact_id.to_string()],
        )
        .unwrap();
    }

    fn begin_activation(
        &self,
        kind: ActivationKind,
        attempt_id: SandboxActivationAttemptId,
        restore_upgrade: bool,
    ) -> SandboxCleanupEpisodeId {
        let db = self.service.db_conn().unwrap();
        db::begin_activation_with_route_evidence(
            &db,
            &self.sandbox_id,
            SandboxState::Suspended,
            kind,
            Some(ExecutionGeneration::new(1).unwrap()),
            Some(attempt_id),
            ActivationRouteAdmission {
                restore_upgrade,
                ..Default::default()
            },
        )
        .unwrap()
        .expect("begin_activation_with_route_evidence")
        .id
    }

    fn quarantine(
        &self,
        episode_id: SandboxCleanupEpisodeId,
        code: SandboxQuarantineReasonCode,
        reason: &str,
    ) {
        let db = self.service.db_conn().unwrap();
        assert!(
            db::request_and_quarantine_cleanup_episode_for_job(
                &db,
                &self.sandbox_id,
                episode_id,
                code,
                reason,
                None,
            )
            .unwrap()
        );
    }

    fn row(&self) -> SandboxRow {
        self.service.lookup_sandbox(&self.sandbox_id).unwrap()
    }

    async fn delete(&self, discard_reason: Option<&str>) -> Result<(), Status> {
        self.service
            .delete(internal_request(DeleteRequest {
                sandbox_id: self.sandbox_id.clone(),
                blocking: true,
                template_filter: None,
                discard_retained_filesystem_reason: discard_reason.map(str::to_string),
            }))
            .await
            .map(|_| ())
    }

    async fn evict(&self, claim: EvictionClaim) -> Result<(), Status> {
        self.service
            .evict_local_sandbox(&self.sandbox_id, claim, None)
            .await
            .map(|_| ())
    }
}

/// C2 proof: `ActivationCleanupGuard::arm_retained_backup_reason()` retains the
/// backup through quarantine, eviction, GC, and ordinary Delete until operator
/// discard.
#[tokio::test]
async fn c2_restore_upgrade_quarantine_blocks_eviction_gc_and_ordinary_delete_until_operator_discard()
 {
    let harness = RetentionHarness::new();
    let attempt_id = SandboxActivationAttemptId::new();
    harness.mark_backup_completed();
    let (backup, backup_dir) = harness.create_backup(attempt_id);

    let recorded = Arc::new(std::sync::Mutex::new(None::<String>));
    let recorded_clone = Arc::clone(&recorded);
    let mut guard = ActivationCleanupGuard::with_interruption_reason(
        SandboxRuntimeLabel::from_sandbox_id(harness.sandbox_id.parse::<SandboxId>().unwrap()),
        SandboxQuarantineReasonCode::ColdActivationInterrupted,
        "interrupted restore-upgrade",
        move |_, _, _, reason| *recorded_clone.lock().unwrap() = Some(reason),
    );
    guard.arm_retained_backup_reason();
    let _ = guard.failure(Status::internal("injected E1 launch failure"));
    drop(guard);
    let failure_reason = recorded.lock().unwrap().clone().unwrap();
    assert!(
        failure_reason.starts_with(RESTORE_UPGRADE_RETAINED_BACKUP),
        "{failure_reason}"
    );

    // 0. While armed in `Starting`, ordinary Delete refuses and keeps backup intact.
    let episode = harness.begin_activation(ActivationKind::ColdStart, attempt_id, true);
    assert_eq!(
        harness.delete(None).await.unwrap_err().code(),
        tonic::Code::FailedPrecondition
    );
    assert_eq!(
        std::fs::read(backup_dir.join("rootfs.ext4")).unwrap(),
        E0_DISK_BYTES
    );

    // Live `Suspended` row with unretired backup refuses `SuspendedPinned`
    // eviction, refuses ordinary Delete, and admits operator discard Delete.
    let suspended = RetentionHarness::new();
    suspended.mark_backup_completed();
    suspended.create_backup(attempt_id);
    // Ordinary single-sandbox State omits the header (no filesystem scan);
    // opt-in CLI precheck State advertises it for disk-only retained backups.
    let ordinary_state = suspended
        .service
        .state(internal_request(crate::proto::StateRequest {
            sandbox_ids: vec![suspended.sandbox_id.clone()],
        }))
        .await
        .unwrap();
    assert!(
        !pplx_space_sbx_mgr_client::has_retained_restore_upgrade_backup(ordinary_state.metadata()),
        "ordinary State must not opt into restore-upgrade backup inspection"
    );
    let mut opt_in_req = internal_request(crate::proto::StateRequest {
        sandbox_ids: vec![suspended.sandbox_id.clone()],
    });
    pplx_space_sbx_mgr_client::request_retained_restore_upgrade_backup_inspection(&mut opt_in_req);
    let state_resp = suspended.service.state(opt_in_req).await.unwrap();
    assert!(
        pplx_space_sbx_mgr_client::has_retained_restore_upgrade_backup(state_resp.metadata()),
        "opt-in single-sandbox State should mark an unretired restore-upgrade backup"
    );
    // Persistence-failure cleanup paths must also refuse to erase the
    // filesystem when an unretired backup is on disk: (a) a SQLite BEGIN
    // failure during delete admission must fail closed rather than return
    // Unpersisted, and (b) an already-unpersisted cleanup fallback must recheck
    // before dispatching node cleanup.
    {
        let parsed_id: pplx_space_sandbox_model::SandboxId = suspended.sandbox_id.parse().unwrap();
        // (a) Simulate SQLite BEGIN failure by holding an open transaction on
        // the shared connection so `Transaction::deferred` errors out.
        suspended
            .service
            .db_conn()
            .unwrap()
            .execute_batch("BEGIN")
            .unwrap();
        let begin_res = suspended
            .service
            .admit_selected_cleanup(
                parsed_id,
                db::CleanupCompletion::DeleteRow,
                false,
                true,
                None,
                false,
            )
            .await;
        suspended
            .service
            .db_conn()
            .unwrap()
            .execute_batch("ROLLBACK")
            .unwrap();
        assert!(
            matches!(
                begin_res,
                Err(
                    crate::service::cleanup::CleanupAdmissionError::RetainedFilesystemOnlyCopy { .. }
                )
            ),
            "SQLite BEGIN failure must still refuse delete when backup is retained"
        );

        // (b) Obtain a real Unpersisted admission on a clean row, then place a
        // backup on disk before the persistence-failure fallback runs.
        let fallback = RetentionHarness::new();
        fallback.mark_backup_completed();
        let fb_id: pplx_space_sandbox_model::SandboxId = fallback.sandbox_id.parse().unwrap();
        fallback
            .service
            .db_conn()
            .unwrap()
            .execute_batch("BEGIN")
            .unwrap();
        let admission = fallback
            .service
            .admit_selected_cleanup(
                fb_id,
                db::CleanupCompletion::DeleteRow,
                false,
                true,
                None,
                false,
            )
            .await
            .unwrap();
        fallback
            .service
            .db_conn()
            .unwrap()
            .execute_batch("ROLLBACK")
            .unwrap();
        assert!(admission.is_unpersisted_for_sandbox(fb_id).unwrap());
        fallback.create_backup(attempt_id);
        let dispatched = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let dispatched_flag = std::sync::Arc::clone(&dispatched);
        let err = fallback
            .service
            .run_cleanup_after_persistence_failure_with_node_dispatch(
                crate::service::cleanup::SynchronousCleanupRequest {
                    sandbox_id: &fallback.sandbox_id,
                    uuid8: &fallback.sandbox_id,
                    keep_filesystem: false,
                    context: "unpersisted delete retention test",
                    completion: db::CleanupCompletion::DeleteRow,
                    published_artifact: None,
                    immediate_kill: false,
                    guest_flush: db::cleanup_jobs::GuestFlush::Unrequested,
                },
                &admission,
                move || async move {
                    dispatched_flag.store(true, std::sync::atomic::Ordering::SeqCst);
                    Ok(())
                },
            )
            .await
            .unwrap_err();
        assert!(
            pplx_space_sbx_mgr_client::is_retained_filesystem_only_copy_status(&err),
            "expected retained-filesystem refusal on unpersisted fallback, got: {err}"
        );
        assert!(
            !dispatched.load(std::sync::atomic::Ordering::SeqCst),
            "unpersisted fallback must not dispatch node cleanup when backup is retained"
        );
    }
    let claim = EvictionClaim::SuspendedPinned(Some(suspended.local_artifact_id));
    assert_eq!(
        suspended.evict(claim).await.unwrap_err().code(),
        tonic::Code::FailedPrecondition
    );
    let del_err = suspended.delete(None).await.unwrap_err();
    assert_eq!(del_err.code(), tonic::Code::FailedPrecondition);
    assert!(del_err.message().contains("retained"), "{del_err}");
    suspended
        .delete(Some("operator-discard-test"))
        .await
        .unwrap();
    assert!(
        suspended
            .service
            .lookup_sandbox(&suspended.sandbox_id)
            .is_err()
    );

    // Quarantine the armed `Starting` row with the formatted failure reason.
    harness.quarantine(
        episode,
        SandboxQuarantineReasonCode::ColdActivationFirecrackerLaunchFailed,
        &failure_reason,
    );
    let row = harness.service.lookup_sandbox(&harness.sandbox_id).unwrap();
    assert_eq!(row.state, SandboxStatus::from(SandboxState::Quarantined));
    assert_eq!(
        row.erase_safety(),
        SandboxEraseSafety::RetainedFilesystemOnlyCopy
    );

    // 1. Store-level quarantined eviction claim refuses with RetainedFilesystemOnlyCopy.
    assert_eq!(
        db::claim_quarantined_sandbox_for_eviction(
            &harness.service.db_conn().unwrap(),
            &harness.sandbox_id,
            "s1-c2-test-eviction",
        )
        .unwrap(),
        QuarantinedEvictionClaim::RetainedFilesystemOnlyCopy
    );

    // 2. Service-level eviction refuses for both Quarantined and SuspendedPinned.
    for claim in [
        EvictionClaim::Quarantined,
        EvictionClaim::SuspendedPinned(Some(harness.local_artifact_id)),
    ] {
        assert_eq!(
            harness.evict(claim).await.unwrap_err().code(),
            tonic::Code::FailedPrecondition
        );
    }

    // 3. `d-operation-restore-upgrade-*` is not hidden by `d-operation-*` filter
    //    and snapshot GC keeps both the pinned local artifact and backup dir.
    let snapshots_dir = harness.cache.join(&harness.sandbox_id).join("snapshots");
    let empty = HashSet::new();
    assert!(is_unrecorded_user_snapshot(&snapshots_dir, &backup, &empty).unwrap());
    assert!(
        !is_unrecorded_user_snapshot(&snapshots_dir, "d-operation-other-internal", &empty).unwrap()
    );
    assert_eq!(
        unretired_restore_upgrade_backups(&snapshots_dir).unwrap(),
        vec![backup.clone()]
    );
    // Only canonical lowercase hyphenated UUID suffixes match node-manager's
    // attempt-disk naming; non-attempt names must never block eviction/delete.
    for non_attempt in [
        "d-operation-restore-upgrade-",
        "d-operation-restore-upgrade-manual",
        "d-operation-restore-upgrade-0193D1F4-6A2B-7C3D-8E4F-000000000001",
    ] {
        std::fs::create_dir_all(snapshots_dir.join(non_attempt)).unwrap();
    }
    assert_eq!(
        unretired_restore_upgrade_backups(&snapshots_dir).unwrap(),
        vec![backup.clone()]
    );
    // Opt-in State also confirms a reason-only quarantined row (even if no
    // backup directory sits on disk).
    let reason_only = RetentionHarness::new();
    let reason_ep = reason_only.begin_activation(ActivationKind::ColdStart, attempt_id, true);
    reason_only.quarantine(
        reason_ep,
        SandboxQuarantineReasonCode::ColdActivationInterrupted,
        &failure_reason,
    );
    let mut reason_req = internal_request(crate::proto::StateRequest {
        sandbox_ids: vec![reason_only.sandbox_id.clone()],
    });
    pplx_space_sbx_mgr_client::request_retained_restore_upgrade_backup_inspection(&mut reason_req);
    let reason_state = reason_only.service.state(reason_req).await.unwrap();
    assert!(
        pplx_space_sbx_mgr_client::has_retained_restore_upgrade_backup(reason_state.metadata()),
        "opt-in State should confirm reason-only restore-upgrade retained rows"
    );
    // A symlinked `snapshots` directory must not be followed.
    let symlink_dir = harness.cache.join("symlink-snapshots");
    std::os::unix::fs::symlink(&snapshots_dir, &symlink_dir).unwrap();
    assert!(
        unretired_restore_upgrade_backups(&symlink_dir)
            .unwrap()
            .is_empty()
    );
    let mut scan = db::snapshot_gc::ArtifactScan::default();
    let page = db::scan::local_artifacts(&harness.service.db_conn().unwrap(), &mut scan).unwrap();
    let artifact = page
        .artifacts
        .iter()
        .find(|a| a.local_artifact_id == harness.local_artifact_id.to_string())
        .unwrap();
    assert!(artifact.pinned_current);
    assert!(crate::local_artifacts::gc_staging_id(&backup).is_none());

    // 4. Ordinary Delete is refused and leaves the backup bytes intact.
    assert_eq!(
        harness.delete(None).await.unwrap_err().code(),
        tonic::Code::FailedPrecondition
    );
    assert_eq!(
        std::fs::read(backup_dir.join("rootfs.ext4")).unwrap(),
        E0_DISK_BYTES
    );

    // 5. Explicit operator discard succeeds.
    harness
        .delete(Some("operator verified recovery and approved discard"))
        .await
        .unwrap();
    assert!(harness.service.lookup_sandbox(&harness.sandbox_id).is_err());
}

/// C2 crash-recovery proof: an interrupted restore-upgrade recovers via startup
/// cleanup discovery to `Quarantined` with `RESTORE_UPGRADE_RETAINED_BACKUP`
/// and blocks eviction.
#[tokio::test]
async fn c2_crash_recovery_of_interrupted_restore_upgrade_retains_backup_and_blocks_eviction() {
    let h = RetentionHarness::new();
    let attempt_id = SandboxActivationAttemptId::new();
    let (_, backup_dir) = h.create_backup(attempt_id);
    let ep = h.begin_activation(ActivationKind::ColdStart, attempt_id, true);

    let targets = SandboxManagerService::recover_required_cleanup_targets(
        &h.service.db,
        CleanupRecoveryAuthority::Startup,
    )
    .unwrap();
    let target = targets
        .into_iter()
        .find(|t| t.sandbox_id.to_string() == h.sandbox_id)
        .unwrap();
    assert_eq!(target.cleanup_id, Some(ep));
    db::complete_cleanup_episode_for_job(&h.service.db_conn().unwrap(), &h.sandbox_id, ep, None)
        .unwrap()
        .expect("startup cleanup must commit Quarantine");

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
        h.evict(EvictionClaim::Quarantined)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    assert_eq!(
        std::fs::read(backup_dir.join("rootfs.ext4")).unwrap(),
        E0_DISK_BYTES
    );
}

/// C2 storage-level proof: unsafe quarantine, direct `Restoring` completion,
/// and armed vs unarmed `SUSPEND_CAPTURE_UNRESOLVED` sentinel handling.
#[tokio::test]
async fn c2_restore_upgrade_unsafe_quarantine_and_restoring_completion_preserve_retention() {
    let marker = RESTORE_UPGRADE_RETAINED_BACKUP;

    let h1 = RetentionHarness::new();
    let ep1 = h1.begin_activation(
        ActivationKind::ColdStart,
        SandboxActivationAttemptId::new(),
        true,
    );
    h1.quarantine(
        ep1,
        SandboxQuarantineReasonCode::ColdActivationInterrupted,
        "new runtime not confirmed gone",
    );
    let r1 = h1.row();
    assert!(suspend_evidence_requires_retention(
        r1.failure_reason.as_deref()
    ));
    assert!(
        r1.failure_reason
            .as_deref()
            .unwrap()
            .contains("new runtime not confirmed gone")
    );
    assert_eq!(
        r1.erase_safety(),
        SandboxEraseSafety::RetainedFilesystemOnlyCopy
    );

    let h2 = RetentionHarness::new();
    let ep2 = h2.begin_activation(
        ActivationKind::Restore,
        SandboxActivationAttemptId::new(),
        true,
    );
    let db = h2.service.db_conn().unwrap();
    db::request_cleanup_episode(
        &db,
        &h2.sandbox_id,
        ep2,
        SandboxQuarantineReasonCode::ColdActivationInterrupted,
        "restore-upgrade interrupted during restore",
    )
    .unwrap();
    assert!(
        db::complete_cleanup_episode(&db, &h2.sandbox_id, ep2)
            .unwrap()
            .is_some()
    );
    drop(db);
    let r2 = h2.row();
    assert!(suspend_evidence_requires_retention(
        r2.failure_reason.as_deref()
    ));
    assert_eq!(
        r2.erase_safety(),
        SandboxEraseSafety::RetainedFilesystemOnlyCopy
    );

    for (armed, expect_prefix) in [(true, true), (false, false)] {
        let h = RetentionHarness::new();
        let ep = h.begin_activation(
            ActivationKind::ColdStart,
            SandboxActivationAttemptId::new(),
            armed,
        );
        h.quarantine(
            ep,
            SandboxQuarantineReasonCode::ColdActivationInterrupted,
            SUSPEND_CAPTURE_UNRESOLVED,
        );
        let reason = h.row().failure_reason.unwrap();
        if expect_prefix {
            assert!(
                reason.starts_with(marker) && reason.contains(SUSPEND_CAPTURE_UNRESOLVED),
                "{reason}"
            );
        } else {
            assert_eq!(reason, SUSPEND_CAPTURE_UNRESOLVED);
        }
    }

    for sample in [
        format!("{marker}; detail"),
        format!("{marker}: detail"),
        marker.to_string(),
    ] {
        assert!(suspend_evidence_requires_retention(Some(&sample)));
    }
}
