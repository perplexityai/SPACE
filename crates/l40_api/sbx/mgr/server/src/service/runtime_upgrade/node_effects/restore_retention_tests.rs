//! Standalone S1 proof tests covering restore-upgrade retention, quarantine,
//! crash recovery, atomic E1 readiness commit, and the unconditional
//! superseded-checkpoint fence (C2, C3, C5).

use std::collections::{BTreeMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;

use pplx_space_artifact_model::SandboxArtifactMetadata;
use pplx_space_content_digest::Digest;
use pplx_space_execution_common::environment::EnvironmentDefinition;
use pplx_space_execution_spec::{
    EnvironmentDescriptor, ExecutionMetadata, RuntimeBinding, SnapshotExecutionMetadata,
};
use pplx_space_node_api_client::proto::{
    GetArtifactBackupLocationRequest, GetArtifactBackupLocationResponse,
};
use pplx_space_node_mgr_client::proto::{
    CleanupSandboxRequest, CleanupSandboxResponse, CreateBtrfsSnapshotRequest,
    CreateBtrfsSnapshotResponse, ExecutionEnvironmentSelection, ResolveExecutionEnvironmentRequest,
    ResolveExecutionEnvironmentResponse, resolve_execution_environment_request::Compatible,
};
use pplx_space_node_runtime_core::catalog::CompiledEnvironment;
use pplx_space_rpc_contracts::node_drain_signals::REUPLOAD_ARTIFACT_MISSING_MARKER;
use pplx_space_sandbox_model::{
    ExecutionGeneration, SandboxActivationAttemptId, SandboxCleanupEpisodeId, SandboxId,
    SandboxQuarantineReasonCode, SandboxRuntimeLabel,
};
use pplx_space_sbx_mgr_client::{
    RESTORE_UPGRADE_RETAINED_BACKUP, suspend_evidence_requires_retention,
};
use pplx_space_snapshot_model::LocalArtifactId;
use tonic::Status;

use super::{
    backup_snapshot_name, refuse_superseded_checkpoint, refuse_superseded_checkpoint_with_node,
};
use crate::db::{
    self, ActivationKind, ActivationRouteAdmission, QuarantinedEvictionClaim,
    RollbackRestageOutcome, SUSPEND_CAPTURE_UNRESOLVED, SandboxEraseSafety, SandboxRow, StateSet,
    StateWriteOutcome, StateWriteRefusal,
};
use crate::node_manager_transport::fake::{FakeNodeManager, ServedNodeManager};
use crate::proto::{
    ArtifactKind, CurrentInstanceSource, DeleteRequest, EnqueueArtifactBackupRequest,
    enqueue_artifact_backup_request::Source as BackupSource,
};
use crate::service::activation_support::{
    internal_request, wait_ready_and_mark_started_with_probe,
};
use crate::service::eviction::{
    EvictionClaim, is_unrecorded_user_snapshot, unretired_restore_upgrade_backups,
};
use crate::service::grpc_lifecycle::BackupCaller;
use crate::service::recovery::CleanupRecoveryAuthority;
use crate::service::start_support::ActivationCleanupGuard;
use crate::service::{SandboxManagerService, SandboxManagerServiceOptions};
use crate::state::{SandboxState, SandboxStatus};

const E0_DISK_BYTES: &[u8] = b"e0-plaintext-rootfs-contents-v0";

fn compiled_pair() -> (ExecutionMetadata, ExecutionMetadata) {
    let arch = crate::service::tail_support::host_architecture()
        .expect("host architecture must be supported");
    let compiled = CompiledEnvironment::for_architecture(arch).unwrap();
    let e0 = compiled[0].clone();
    let target_ref = e0
        .upgrade_targets()
        .first()
        .copied()
        .expect("compiled[0] must have a certified upgrade target");
    let e1 = compiled
        .iter()
        .find(|env| env.definition().reference() == target_ref)
        .expect("certified upgrade target must exist in catalog")
        .clone();
    (
        e0.definition().execution_requirements().unwrap(),
        e1.definition().execution_requirements().unwrap(),
    )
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
    e0: ExecutionMetadata,
    e1: ExecutionMetadata,
    local_artifact_id: LocalArtifactId,
}

impl RetentionHarness {
    fn new() -> Self {
        let (e0, e1) = compiled_pair();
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
            e0,
            e1,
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

    fn backup_completed_at(&self) -> Option<String> {
        let db = self.service.db_conn().unwrap();
        db.query_row(
            "SELECT backup_completed_at FROM local_artifacts WHERE local_artifact_id = ?1",
            [self.local_artifact_id.to_string()],
            |row| row.get(0),
        )
        .unwrap()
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

    fn set_execution(&self, execution: &ExecutionMetadata) {
        let db = self.service.db_conn().unwrap();
        db::upsert_sandbox_execution_metadata(&db, &self.sandbox_id, execution).unwrap();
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

    async fn enqueue_full_backup(&self, source: BackupSource) -> Result<(), Status> {
        self.service
            .enqueue_artifact_backup_authorized(
                EnqueueArtifactBackupRequest {
                    sandbox_id: self.sandbox_id.clone(),
                    expected_artifact_kind: ArtifactKind::Full as i32,
                    source: Some(source),
                },
                BackupCaller::Rpc,
            )
            .await
            .map(|_| ())
    }

    async fn enqueue_current_backup(&self) -> Result<(), Status> {
        self.enqueue_full_backup(BackupSource::CurrentInstance(CurrentInstanceSource {}))
            .await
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
            .is_some_and(|r| { r.starts_with(RESTORE_UPGRADE_RETAINED_BACKUP) })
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

/// C3 proof: `wait_ready_and_mark_started_with_probe` leaves `execution_metadata`
/// at E0 when readiness fails, rejects stale cleanup IDs, and commits `Started`
/// + E1 atomically in one transaction when readiness succeeds.
#[tokio::test]
async fn c3_readiness_commits_e1_and_started_atomically_or_leaves_e0_on_failure() {
    let h = RetentionHarness::new();
    let ep = h.begin_activation(
        ActivationKind::ColdStart,
        SandboxActivationAttemptId::new(),
        true,
    );
    let env = BTreeMap::new();

    let err = wait_ready_and_mark_started_with_probe(
        h.service.db.clone(),
        &h.sandbox_id,
        &env,
        5,
        "s1-fail",
        Some(ep),
        Some(&h.e1),
        &|_| Err(Status::unavailable("injected E1 guest readiness failure")),
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), tonic::Code::Unavailable);
    assert_eq!(h.row().state, SandboxStatus::from(SandboxState::Starting));
    assert_eq!(h.row().execution_metadata, Some(h.e0.clone()));

    let stale = SandboxCleanupEpisodeId::new();
    assert!(
        !db::mark_start_succeeded_with_execution(
            &h.service.db_conn().unwrap(),
            &h.sandbox_id,
            Some(stale),
            &h.e1
        )
        .unwrap()
    );
    assert_eq!(h.row().state, SandboxStatus::from(SandboxState::Starting));
    assert_eq!(h.row().execution_metadata, Some(h.e0.clone()));

    wait_ready_and_mark_started_with_probe(
        h.service.db.clone(),
        &h.sandbox_id,
        &env,
        5,
        "s1-ok",
        Some(ep),
        Some(&h.e1),
        &|_| Ok(()),
    )
    .await
    .unwrap();
    assert_eq!(h.row().state, SandboxStatus::from(SandboxState::Started));
    assert_eq!(h.row().execution_metadata, Some(h.e1.clone()));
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

/// Rollback restaging atomically transitions `Stopped -> Suspended` (or updates
/// an already-`Suspended` row explicitly) and refuses other states untouched.
#[tokio::test]
async fn c5_rollback_restage_atomically_updates_state_and_execution_binding() {
    let h = RetentionHarness::new();
    for (initial, expect_state, expect_e0, check) in [
        (
            SandboxState::Stopped,
            SandboxState::Suspended,
            true,
            "restaged",
        ),
        (
            SandboxState::Suspended,
            SandboxState::Suspended,
            true,
            "already",
        ),
        (
            SandboxState::Started,
            SandboxState::Started,
            false,
            "refused",
        ),
    ] {
        h.set_execution(&h.e1);
        let db = h.service.db_conn().unwrap();
        if initial != SandboxState::Suspended {
            let _ = db::update_state_from_states(
                &db,
                &h.sandbox_id,
                StateSet::of(&[SandboxState::Suspended]),
                initial,
            )
            .unwrap();
        }
        let outcome =
            db::restage_rolled_back_full_snapshot_with_execution(&db, &h.sandbox_id, Some(&h.e0))
                .unwrap();
        drop(db);
        match check {
            "restaged" => assert_eq!(
                outcome,
                RollbackRestageOutcome::Restaged {
                    from: SandboxStatus::from(SandboxState::Stopped)
                }
            ),
            "already" => assert_eq!(outcome, RollbackRestageOutcome::AlreadySuspended),
            _ => assert!(matches!(
                outcome,
                RollbackRestageOutcome::Refused(StateWriteOutcome::Refused {
                    refusal: StateWriteRefusal::FromState,
                    ..
                })
            )),
        }
        let row = h.row();
        assert_eq!(row.state, SandboxStatus::from(expect_state));
        assert_eq!(
            row.execution_metadata,
            Some(if expect_e0 {
                h.e0.clone()
            } else {
                h.e1.clone()
            })
        );
    }
}

#[derive(Clone)]
struct StubRemoteBackup {
    ready_marker: PathBuf,
}

impl tonic::server::NamedService for StubRemoteBackup {
    const NAME: &'static str = "space.node.api.v1.ClusterApi";
}

impl tonic::server::UnaryService<GetArtifactBackupLocationRequest> for StubRemoteBackup {
    type Response = GetArtifactBackupLocationResponse;
    type Future = std::future::Ready<Result<tonic::Response<Self::Response>, Status>>;

    fn call(&mut self, _: tonic::Request<GetArtifactBackupLocationRequest>) -> Self::Future {
        if self.ready_marker.exists() {
            std::future::ready(Ok(tonic::Response::new(
                GetArtifactBackupLocationResponse {
                    artifact_kind: ArtifactKind::Full as i32,
                    backup_attempt_id: "ready-e0-backup-attempt".to_string(),
                    ..Default::default()
                },
            )))
        } else {
            std::future::ready(Err(Status::not_found("no ready backup")))
        }
    }
}

impl<B> tower::Service<http::Request<B>> for StubRemoteBackup
where
    B: http_body::Body + Send + 'static,
    B::Error: Into<tonic::codegen::StdError> + Send + 'static,
{
    type Response = http::Response<tonic::body::Body>;
    type Error = std::convert::Infallible;
    type Future = futures_util::future::BoxFuture<'static, Result<Self::Response, Self::Error>>;

    fn poll_ready(
        &mut self,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<B>) -> Self::Future {
        assert!(request.uri().path().ends_with("/GetArtifactBackupLocation"));
        let svc = self.clone();
        Box::pin(async move {
            let mut grpc = tonic::server::Grpc::new(tonic_prost::ProstCodec::default());
            Ok(grpc.unary(svc, request).await)
        })
    }
}

/// C5 proof: superseded checkpoint fence rejects E0 checkpoints on E1 rows,
/// rejects corrupt or disagreeing sidecars, accepts node-authorized mixed-version
/// consumers, and blocks reupload, READY remote-backup reuse (without stamping
/// `backup_completed_at`), and pending job reuse without masking missing files.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn c5_superseded_checkpoint_fence_blocks_reuse_and_reupload_adoption() {
    let env_dir = tempfile::tempdir().unwrap();
    let ready_marker = env_dir.path().join("ready");
    let token_path = env_dir.path().join("token");
    std::fs::write(&token_path, "restore-retention-test-token").unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let stop = tokio_util::sync::CancellationToken::new();
    let server = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(StubRemoteBackup {
                ready_marker: ready_marker.clone(),
            })
            .serve_with_incoming_shutdown(
                tokio_stream::wrappers::TcpListenerStream::new(listener),
                stop.clone().cancelled_owned(),
            ),
    );
    let vars = [
        (
            "SPACE_INTERNAL_RPC_INSECURE_DEV",
            Some(std::ffi::OsStr::new("1")),
        ),
        (
            pplx_space_node_api_client::cluster::CLUSTER_API_ENDPOINT_ENV,
            Some(std::ffi::OsStr::new(&endpoint)),
        ),
        (
            pplx_space_bearer_token::SPACE_CLUSTER_API_TOKEN_PATH_ENV,
            Some(token_path.as_os_str()),
        ),
        (
            "SPACE_INTERNAL_TOKEN",
            Some(std::ffi::OsStr::new("restore-retention-test")),
        ),
        ("SPACE_TEST_READY_MARKER", Some(ready_marker.as_os_str())),
    ];
    if !pplx_space_test_env::enter_test_process(&vars) {
        stop.cancel();
        server.await.unwrap().unwrap();
        return;
    }
    let ready_marker = PathBuf::from(std::env::var_os("SPACE_TEST_READY_MARKER").unwrap());

    let harness = RetentionHarness::new();
    let snapshot_dir = harness.cache.join(&harness.sandbox_id).join("snapshot");

    // Matching E0 and sidecarless legacy E0 pass on an E0 row.
    let e0_row = harness.service.lookup_sandbox(&harness.sandbox_id).unwrap();
    refuse_superseded_checkpoint(&e0_row, &snapshot_dir).unwrap();
    let saved_runtime_json = std::fs::read(snapshot_dir.join("runtime.json")).unwrap();
    let saved_snapshot_json = std::fs::read(snapshot_dir.join("snapshot.json")).unwrap();
    std::fs::remove_file(snapshot_dir.join("runtime.json")).unwrap();
    std::fs::remove_file(snapshot_dir.join("snapshot.json")).unwrap();
    refuse_superseded_checkpoint(&e0_row, &snapshot_dir).unwrap();
    std::fs::write(snapshot_dir.join("runtime.json"), &saved_runtime_json).unwrap();
    std::fs::write(snapshot_dir.join("snapshot.json"), &saved_snapshot_json).unwrap();

    // Commit E1 on the sandbox row; stale E0 checkpoint is refused everywhere.
    harness.set_execution(&harness.e1);
    let e1_row = harness.service.lookup_sandbox(&harness.sandbox_id).unwrap();
    for err in [
        refuse_superseded_checkpoint(&e1_row, &snapshot_dir).unwrap_err(),
        harness
            .service
            .reupload_legacy_sandbox_for_eviction(&harness.sandbox_id)
            .await
            .unwrap_err(),
        harness.enqueue_current_backup().await.unwrap_err(),
        harness
            .enqueue_full_backup(BackupSource::LocalArtifactId(
                harness.local_artifact_id.to_string(),
            ))
            .await
            .unwrap_err(),
    ] {
        assert_eq!(err.code(), tonic::Code::FailedPrecondition);
        assert!(err.message().contains("superseded"), "{err}");
    }

    // Corrupt sidecar and disagreeing runtime.json vs snapshot.json are refused.
    std::fs::write(snapshot_dir.join("runtime.json"), b"not-valid-json").unwrap();
    assert_eq!(
        refuse_superseded_checkpoint(&e1_row, &snapshot_dir)
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    std::fs::write(
        snapshot_dir.join("runtime.json"),
        serde_json::to_vec(&SnapshotExecutionMetadata::new(harness.e1.clone()).unwrap()).unwrap(),
    )
    .unwrap();
    let disagree_err = refuse_superseded_checkpoint(&e1_row, &snapshot_dir).unwrap_err();
    assert!(
        disagree_err.message().contains("disagree"),
        "{disagree_err}"
    );
    std::fs::write(snapshot_dir.join("runtime.json"), &saved_runtime_json).unwrap();

    // Missing `memory` still reports REUPLOAD_ARTIFACT_MISSING_MARKER when no
    // remote backup or reusable job exists.
    let saved_memory = std::fs::read(snapshot_dir.join("memory")).unwrap();
    std::fs::remove_file(snapshot_dir.join("memory")).unwrap();
    let missing_mem_err = harness.enqueue_current_backup().await.unwrap_err();
    assert!(
        missing_mem_err
            .message()
            .contains(REUPLOAD_ARTIFACT_MISSING_MARKER),
        "{missing_mem_err}"
    );

    // Sidecarless incomplete E0 checkpoint on an E1 row refuses READY remote
    // backup reuse WITHOUT stamping `backup_completed_at`, and refuses joining
    // a pending reusable upload job.
    std::fs::remove_file(snapshot_dir.join("runtime.json")).unwrap();
    std::fs::remove_file(snapshot_dir.join("snapshot.json")).unwrap();
    std::fs::write(&ready_marker, b"1").unwrap();
    let ready_err = harness.enqueue_current_backup().await.unwrap_err();
    std::fs::remove_file(&ready_marker).unwrap();
    assert!(ready_err.message().contains("superseded"), "{ready_err}");
    assert!(harness.backup_completed_at().is_none());

    let dedup_key =
        crate::snapshot_upload_jobs::artifact_backup_dedup_key(harness.local_artifact_id);
    let payload = serde_json::json!({
        "snapshot_id": "pending-e0-attempt",
        "meta": serde_json::from_slice::<serde_json::Value>(&saved_snapshot_json).unwrap(),
    })
    .to_string();
    pplx_space_common_jobs::db::insert_job(
        harness.service.db_conn().unwrap().raw(),
        pplx_space_common_jobs::db::InsertJob {
            job_id: &pplx_space_accounts::JobId::new(),
            kind: crate::snapshot_upload_jobs::SNAPSHOT_UPLOAD_JOB_KIND,
            payload: &payload,
            subject_id: Some(&harness.sandbox_id),
            dedup_key: Some(&dedup_key),
            max_attempts: 5,
            traceparent: None,
            priority: pplx_space_common_jobs::JobPriority::default(),
        },
    )
    .unwrap();
    let job_err = harness.enqueue_current_backup().await.unwrap_err();
    assert!(job_err.message().contains("superseded"), "{job_err}");

    std::fs::write(snapshot_dir.join("runtime.json"), &saved_runtime_json).unwrap();
    std::fs::write(snapshot_dir.join("snapshot.json"), &saved_snapshot_json).unwrap();
    std::fs::write(snapshot_dir.join("memory"), &saved_memory).unwrap();

    // Mixed-version newer node-manager patched E0 consumer (unknown locally) is
    // accepted when node-manager resolves it; unknown incompatible consumer is refused.
    let arch = crate::service::tail_support::host_architecture().unwrap();
    let compiled_e0 = CompiledEnvironment::for_architecture(arch).unwrap()[0].clone();
    let variant = |version: &str, fill: u8| {
        let mut spec = compiled_e0.definition().descriptor().spec().clone();
        let RuntimeBinding::ManagedRelease(release) = &mut spec.runtime;
        release.runtime.version = version.parse().unwrap();
        release.digest = Digest::sha256([fill; 32]);
        let def = EnvironmentDefinition::new(EnvironmentDescriptor::try_from(spec).unwrap());
        let exec = def.execution_requirements().unwrap();
        (def, exec)
    };
    let (patched_def, patched_e0) = variant("1.15.2", 9);
    let (patched_def_reply, patched_exec_reply) = (patched_def, patched_e0.clone());
    let mixed_node = FakeNodeManager::default()
        .unary(
            "ResolveExecutionEnvironment",
            move |req: ResolveExecutionEnvironmentRequest| {
                let Some(Compatible::RestoreSource(_)) = req.compatible else {
                    return Err(Status::failed_precondition("exact lookup not allowed"));
                };
                Ok(ResolveExecutionEnvironmentResponse {
                    accepted_selection: ExecutionEnvironmentSelection::Restore as i32,
                    definition: Some((&patched_def_reply).into()),
                    execution: Some((&patched_exec_reply).into()),
                })
            },
        )
        .serve();
    let mut patched_row = e1_row.clone();
    patched_row.execution_metadata = Some(patched_e0);
    refuse_superseded_checkpoint_with_node(&mixed_node.connector(), &patched_row, &snapshot_dir)
        .await
        .expect("node-authorized mixed-version patched E0 consumer must be accepted");

    let (_, unknown_incompat) = variant("1.99.0", 8);
    let mut incompat_row = e1_row.clone();
    incompat_row.execution_metadata = Some(unknown_incompat);
    let incompat_err = refuse_superseded_checkpoint_with_node(
        &mixed_node.connector(),
        &incompat_row,
        &snapshot_dir,
    )
    .await
    .unwrap_err();
    assert!(incompat_err.message().contains("superseded"));

    // Encrypted superseded E0 checkpoint (`snapshot.luks` + `cow.luks`) is refused.
    let set_enc = |v: i64| {
        harness
            .service
            .db_conn()
            .unwrap()
            .execute(
                &format!("UPDATE sandboxes SET volume_encryption = {v} WHERE id = ?1"),
                [harness.sandbox_id.as_str()],
            )
            .unwrap();
    };
    set_enc(1);
    let mut enc_snap_json: serde_json::Value =
        serde_json::from_slice(&saved_snapshot_json).unwrap();
    enc_snap_json["encrypted"] = serde_json::Value::Bool(true);
    std::fs::write(
        snapshot_dir.join("snapshot.json"),
        serde_json::to_vec(&enc_snap_json).unwrap(),
    )
    .unwrap();
    std::fs::remove_file(snapshot_dir.join("vmstate")).unwrap();
    std::fs::write(snapshot_dir.join("snapshot.luks"), b"encrypted-snap").unwrap();
    std::fs::write(snapshot_dir.join("cow.luks"), b"encrypted-cow").unwrap();
    assert!(
        harness
            .enqueue_current_backup()
            .await
            .unwrap_err()
            .message()
            .contains("superseded")
    );

    // Missing vmstate on plaintext reupload still reports REUPLOAD_ARTIFACT_MISSING_MARKER.
    std::fs::remove_file(snapshot_dir.join("snapshot.luks")).unwrap();
    std::fs::remove_file(snapshot_dir.join("cow.luks")).unwrap();
    std::fs::write(snapshot_dir.join("snapshot.json"), &saved_snapshot_json).unwrap();
    set_enc(0);
    let missing_err = harness
        .service
        .reupload_legacy_sandbox_for_eviction(&harness.sandbox_id)
        .await
        .unwrap_err();
    assert!(
        missing_err
            .message()
            .contains(REUPLOAD_ARTIFACT_MISSING_MARKER),
        "{missing_err}"
    );
    stop.cancel();
    server.await.unwrap().unwrap();
}
