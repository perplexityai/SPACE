//! Standalone S1 proof tests covering restore-upgrade retention, quarantine,
//! crash recovery, atomic E1 readiness commit, and the unconditional
//! superseded-checkpoint fence (C2, C3, C5).

use std::collections::{BTreeMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use pplx_space_artifact_model::SandboxArtifactMetadata;
use pplx_space_cpu_arch::Arch;
use pplx_space_execution_spec::{ExecutionMetadata, SnapshotExecutionMetadata};
use pplx_space_node_mgr_client::proto::{
    CleanupSandboxRequest, CleanupSandboxResponse, CreateBtrfsSnapshotRequest,
    CreateBtrfsSnapshotResponse,
};
use pplx_space_node_runtime_core::catalog::CompiledEnvironment;
use pplx_space_sandbox_model::{
    ExecutionGeneration, SandboxActivationAttemptId, SandboxId, SandboxQuarantineReasonCode,
    SandboxRuntimeLabel,
};
use pplx_space_snapshot_model::LocalArtifactId;
use tonic::Status;

use super::{backup_snapshot_name, refuse_superseded_checkpoint};
use crate::node_manager_transport::fake::{FakeNodeManager, ServedNodeManager};
use crate::service::activation_support::{
    internal_request, wait_ready_and_mark_started_with_probe,
};
use crate::service::recovery::CleanupRecoveryAuthority;
use crate::service::start_support::ActivationCleanupGuard;
use crate::service::{SandboxManagerService, SandboxManagerServiceOptions};
use crate::state::{SandboxState, SandboxStatus};

const E0_DISK_BYTES: &[u8] = b"e0-plaintext-rootfs-contents-v0";

fn compiled_pair() -> (ExecutionMetadata, ExecutionMetadata) {
    let compiled = CompiledEnvironment::for_architecture(Arch::X86_64).unwrap();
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
    let meta = crate::snapshot_upload::SnapshotMeta {
        version: crate::snapshot_upload::SNAPSHOT_METADATA_VERSION,
        execution: Some(
            SnapshotExecutionMetadata::new(execution.clone())
                .expect("build snapshot execution metadata"),
        ),
        sandbox_id: sandbox_id.to_string(),
        size_bytes: E0_DISK_BYTES.len() as u64,
        rootfs_size_bytes: Some(E0_DISK_BYTES.len() as u64),
        created_at: "2026-12-18T00:00:00Z".to_string(),
        source: crate::snapshot_upload::SnapshotSource {
            runtime: "fc".to_string(),
            runtime_version: None,
            state_format_version: None,
            template_id: "seed".to_string(),
            content_hash: Some("0".repeat(64)),
            rootfs_size_mib: None,
            disk_io_max_operations_per_sec: None,
            disk_io_max_bandwidth_mib_per_sec: None,
            rootfs_version: None,
            kernel_version: None,
            kernel_digest: None,
        },
        sandbox: Some(crate::snapshot_upload::SnapshotSandbox {
            owner: "test-owner".to_string(),
            snapshots_enabled: false,
            process_env: BTreeMap::new(),
            auto_lifecycle: pplx_space_auto_lifecycle::AutoLifecyclePolicy::default(),
        }),
        rootfs_diff_format: None,
        rootfs_send_source_id: None,
        encrypted: false,
        rootfs_encryption_source: None,
        local_artifact_id: None,
        artifact_kind: None,
        artifact_origin: None,
        artifact_snapshot_name: None,
    };
    serde_json::to_vec(&meta).expect("serialize snapshot.json")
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
        let conn = crate::db::test_conn();
        let id = SandboxId::new();
        let sandbox_id = id.to_string();

        crate::db::fixture::insert_test_sandbox(&conn, &sandbox_id, SandboxState::Suspended);
        let valid_hash = "0".repeat(64);
        conn.execute(
            "UPDATE sandboxes SET template_hash = ?2 WHERE id = ?1",
            [&sandbox_id, &valid_hash],
        )
        .unwrap();
        crate::db::upsert_sandbox_execution_metadata(&conn, &sandbox_id, &e0).unwrap();

        let sandbox_dir = cache.join(&sandbox_id);
        let instance_dir = sandbox_dir.join("instance");
        let snapshot_dir = sandbox_dir.join("snapshot");
        std::fs::create_dir_all(&instance_dir).unwrap();
        std::fs::create_dir_all(&snapshot_dir).unwrap();
        std::fs::write(instance_dir.join("rootfs.ext4"), E0_DISK_BYTES).unwrap();
        let e0_metadata_bytes = serde_json::to_vec(&SandboxArtifactMetadata::new(
            id,
            e0.clone(),
            "seed".parse().unwrap(),
            None,
        ))
        .unwrap();
        std::fs::write(sandbox_dir.join("metadata.json"), &e0_metadata_bytes).unwrap();
        std::fs::write(snapshot_dir.join("vmstate"), b"e0-vmstate").unwrap();
        std::fs::write(snapshot_dir.join("memory"), b"e0-memory").unwrap();
        std::fs::write(snapshot_dir.join("rootfs.ext4"), E0_DISK_BYTES).unwrap();
        std::fs::write(
            snapshot_dir.join("runtime.json"),
            serde_json::to_vec(&SnapshotExecutionMetadata::new(e0.clone()).unwrap()).unwrap(),
        )
        .unwrap();
        std::fs::write(
            snapshot_dir.join("snapshot.json"),
            snapshot_json_bytes(&sandbox_id, &e0),
        )
        .unwrap();

        let local_artifact_id = LocalArtifactId::new();
        let artifact_path = snapshot_dir.to_string_lossy().into_owned();
        crate::db::adopt_suspended_local_artifact(
            &conn,
            &sandbox_id,
            local_artifact_id,
            &artifact_path,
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

        let runtime_live = Arc::new(AtomicBool::new(false));
        let service = SandboxManagerService::new_with_options(
            conn,
            SandboxManagerServiceOptions {
                node_manager: node.connector(),
                create_cache_dir: Some(cache.clone()),
                sandbox_runtime_live: Arc::new(move |_| runtime_live.load(Ordering::SeqCst)),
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
}

/// C2 proof: `ActivationCleanupGuard::arm_retained_backup_reason()` stamps
/// `RESTORE_UPGRADE_RETAINED_BACKUP` on failure, classifying the quarantined
/// row as `SandboxEraseSafety::RetainedFilesystemOnlyCopy`. Eviction (both
/// `Quarantined` and `SuspendedPinned`, even with `backup_completed_at`),
/// `d-operation-*` snapshot filtering, snapshot GC, and ordinary `Delete` all
/// preserve the backup, while operator `Delete` with
/// `discard_retained_filesystem_reason` still works.
#[tokio::test]
async fn c2_restore_upgrade_quarantine_blocks_eviction_gc_and_ordinary_delete_until_operator_discard()
 {
    let harness = RetentionHarness::new();
    let attempt_id = SandboxActivationAttemptId::new();
    let backup = backup_snapshot_name(attempt_id);

    // Stamp `backup_completed_at` before failure to prove remote backup URI /
    // completion metadata alone never bypasses local backup retention.
    {
        let db = harness.service.db_conn().unwrap();
        db.execute(
            "UPDATE local_artifacts SET backup_completed_at = '2026-12-18T12:00:00Z' \
             WHERE local_artifact_id = ?1",
            [harness.local_artifact_id.to_string()],
        )
        .unwrap();
    }

    let backup_dir = harness
        .cache
        .join(&harness.sandbox_id)
        .join("snapshots")
        .join(&backup);
    std::fs::create_dir_all(&backup_dir).unwrap();
    std::fs::write(backup_dir.join("rootfs.ext4"), E0_DISK_BYTES).unwrap();

    // Arm the retained-backup reason on ActivationCleanupGuard and fail it.
    let recorded_reason = Arc::new(std::sync::Mutex::new(None::<String>));
    let recorded_clone = Arc::clone(&recorded_reason);
    let mut guard = ActivationCleanupGuard::with_interruption_reason(
        SandboxRuntimeLabel::from_sandbox_id(harness.sandbox_id.parse::<SandboxId>().unwrap()),
        SandboxQuarantineReasonCode::ColdActivationInterrupted,
        "interrupted restore-upgrade",
        move |_label, _permit, _code, reason| {
            *recorded_clone.lock().unwrap() = Some(reason);
        },
    );
    guard.arm_retained_backup_reason();
    let _ = guard.failure(Status::internal("injected E1 launch failure"));
    drop(guard);

    let failure_reason = recorded_reason
        .lock()
        .unwrap()
        .clone()
        .expect("cleanup callback must receive formatted failure reason");
    assert!(
        failure_reason.starts_with(pplx_space_sbx_mgr_client::RESTORE_UPGRADE_RETAINED_BACKUP),
        "armed guard must prefix RESTORE_UPGRADE_RETAINED_BACKUP, got: {failure_reason}"
    );

    // 0. While the restore-upgrade episode is armed in `Starting` (before
    //    quarantine), ordinary Delete is refused and leaves the backup intact.
    let episode = {
        let db = harness.service.db_conn().unwrap();
        crate::db::begin_activation_with_route_evidence(
            &db,
            &harness.sandbox_id,
            SandboxState::Suspended,
            crate::db::ActivationKind::ColdStart,
            Some(ExecutionGeneration::new(1).unwrap()),
            Some(attempt_id),
            crate::db::ActivationRouteAdmission {
                restore_upgrade: true,
                ..Default::default()
            },
        )
        .unwrap()
        .expect("begin_activation_with_route_evidence")
    };
    let active_del_err = harness
        .service
        .delete(internal_request(crate::proto::DeleteRequest {
            sandbox_id: harness.sandbox_id.clone(),
            blocking: true,
            template_filter: None,
            discard_retained_filesystem_reason: None,
        }))
        .await
        .expect_err("ordinary Delete must refuse while restore-upgrade retention episode is armed");
    assert_eq!(
        active_del_err.code(),
        tonic::Code::FailedPrecondition,
        "{active_del_err}"
    );
    assert_eq!(
        std::fs::read(backup_dir.join("rootfs.ext4")).unwrap(),
        E0_DISK_BYTES
    );

    // Also verify a live `Suspended` row with an unretired backup directory
    // blocks `SuspendedPinned` eviction even when `backup_completed_at` is set.
    let suspended_harness = RetentionHarness::new();
    {
        let db = suspended_harness.service.db_conn().unwrap();
        db.execute(
            "UPDATE local_artifacts SET backup_completed_at = '2026-12-18T12:00:00Z' \
             WHERE local_artifact_id = ?1",
            [suspended_harness.local_artifact_id.to_string()],
        )
        .unwrap();
    }
    let suspended_backup_dir = suspended_harness
        .cache
        .join(&suspended_harness.sandbox_id)
        .join("snapshots")
        .join(&backup);
    std::fs::create_dir_all(&suspended_backup_dir).unwrap();
    std::fs::write(suspended_backup_dir.join("rootfs.ext4"), E0_DISK_BYTES).unwrap();
    let suspended_evict_err = suspended_harness
        .service
        .evict_local_sandbox(
            &suspended_harness.sandbox_id,
            crate::service::eviction::EvictionClaim::SuspendedPinned(Some(
                suspended_harness.local_artifact_id,
            )),
            None,
        )
        .await
        .expect_err("C2: real Suspended row with unretired backup must refuse eviction");
    assert_eq!(
        suspended_evict_err.code(),
        tonic::Code::FailedPrecondition,
        "{suspended_evict_err}"
    );

    // Transition the armed `Starting` row to `Quarantined` via the cleanup
    // episode (matching production activation failure teardown) with the
    // formatted failure reason.
    {
        let db = harness.service.db_conn().unwrap();
        let quarantined = crate::db::request_and_quarantine_cleanup_episode_for_job(
            &db,
            &harness.sandbox_id,
            episode.id,
            SandboxQuarantineReasonCode::ColdActivationFirecrackerLaunchFailed,
            &failure_reason,
            None,
        )
        .unwrap();
        assert!(quarantined);
    }

    let row = harness.service.lookup_sandbox(&harness.sandbox_id).unwrap();
    assert_eq!(row.state, SandboxStatus::from(SandboxState::Quarantined));
    assert_eq!(
        row.erase_safety(),
        crate::db::SandboxEraseSafety::RetainedFilesystemOnlyCopy
    );

    // 1. Store-level quarantined eviction claim refuses with RetainedFilesystemOnlyCopy.
    {
        let db = harness.service.db_conn().unwrap();
        let claim = crate::db::claim_quarantined_sandbox_for_eviction(
            &db,
            &harness.sandbox_id,
            "s1-c2-test-eviction",
        )
        .unwrap();
        assert_eq!(
            claim,
            crate::db::QuarantinedEvictionClaim::RetainedFilesystemOnlyCopy
        );
    }

    // 2. Service-level eviction refuses for both Quarantined and SuspendedPinned.
    for claim in [
        crate::service::eviction::EvictionClaim::Quarantined,
        crate::service::eviction::EvictionClaim::SuspendedPinned(Some(harness.local_artifact_id)),
    ] {
        let err = harness
            .service
            .evict_local_sandbox(&harness.sandbox_id, claim, None)
            .await
            .expect_err("C2: eviction must refuse while unretired backup exists");
        assert_eq!(err.code(), tonic::Code::FailedPrecondition, "{err}");
    }

    // 3. `d-operation-restore-upgrade-*` is not hidden by `d-operation-*` filter
    //    and snapshot GC keeps both the pinned local artifact and backup dir.
    let snapshots_dir = harness.cache.join(&harness.sandbox_id).join("snapshots");
    let empty = HashSet::new();
    assert!(
        crate::service::eviction::is_unrecorded_user_snapshot(&snapshots_dir, &backup, &empty)
            .unwrap()
    );
    assert!(
        !crate::service::eviction::is_unrecorded_user_snapshot(
            &snapshots_dir,
            "d-operation-other-internal",
            &empty,
        )
        .unwrap()
    );
    assert_eq!(
        crate::service::eviction::unretired_restore_upgrade_backups(&snapshots_dir).unwrap(),
        vec![backup.clone()]
    );
    {
        let db = harness.service.db_conn().unwrap();
        let mut scan = crate::db::snapshot_gc::ArtifactScan::default();
        let page = crate::db::scan::local_artifacts(&db, &mut scan).unwrap();
        let artifact = page
            .artifacts
            .iter()
            .find(|a| a.local_artifact_id == harness.local_artifact_id.to_string())
            .expect("pinned E0 local artifact must remain catalogued");
        assert!(artifact.pinned_current);
        assert!(crate::local_artifacts::gc_staging_id(&backup).is_none());
    }

    // 4. Ordinary Delete is refused and leaves the backup bytes intact.
    let del_err = harness
        .service
        .delete(internal_request(crate::proto::DeleteRequest {
            sandbox_id: harness.sandbox_id.clone(),
            blocking: true,
            template_filter: None,
            discard_retained_filesystem_reason: None,
        }))
        .await
        .expect_err("ordinary Delete must refuse RetainedFilesystemOnlyCopy");
    assert_eq!(del_err.code(), tonic::Code::FailedPrecondition, "{del_err}");
    assert_eq!(
        std::fs::read(backup_dir.join("rootfs.ext4")).unwrap(),
        E0_DISK_BYTES
    );

    // 5. Explicit operator discard via DeleteRequest.discard_retained_filesystem_reason works.
    harness
        .service
        .delete(internal_request(crate::proto::DeleteRequest {
            sandbox_id: harness.sandbox_id.clone(),
            blocking: true,
            template_filter: None,
            discard_retained_filesystem_reason: Some(
                "operator verified recovery and approved discard".to_string(),
            ),
        }))
        .await
        .expect("operator discard must succeed for RetainedFilesystemOnlyCopy");
    assert!(harness.service.lookup_sandbox(&harness.sandbox_id).is_err());
}

/// C2 crash-recovery proof: an interrupted restore-upgrade (`Starting` with
/// `restore_upgrade: true` and `CleanupCompletion::Quarantine`) recovers via
/// startup cleanup discovery to `Quarantined` with
/// `RESTORE_UPGRADE_RETAINED_BACKUP` and blocks eviction.
#[tokio::test]
async fn c2_crash_recovery_of_interrupted_restore_upgrade_retains_backup_and_blocks_eviction() {
    let harness = RetentionHarness::new();
    let attempt_id = SandboxActivationAttemptId::new();
    let backup = backup_snapshot_name(attempt_id);

    let backup_dir = harness
        .cache
        .join(&harness.sandbox_id)
        .join("snapshots")
        .join(&backup);
    std::fs::create_dir_all(&backup_dir).unwrap();
    std::fs::write(backup_dir.join("rootfs.ext4"), E0_DISK_BYTES).unwrap();

    let episode = {
        let db = harness.service.db_conn().unwrap();
        crate::db::begin_activation_with_route_evidence(
            &db,
            &harness.sandbox_id,
            SandboxState::Suspended,
            crate::db::ActivationKind::ColdStart,
            Some(ExecutionGeneration::new(1).unwrap()),
            Some(attempt_id),
            crate::db::ActivationRouteAdmission {
                restore_upgrade: true,
                ..Default::default()
            },
        )
        .unwrap()
        .expect("begin_activation_with_route_evidence")
    };

    let targets = SandboxManagerService::recover_required_cleanup_targets(
        &harness.service.db,
        CleanupRecoveryAuthority::Startup,
    )
    .unwrap();
    let target = targets
        .into_iter()
        .find(|t| t.sandbox_id.to_string() == harness.sandbox_id)
        .expect("startup recovery must discover interrupted Starting row");
    assert_eq!(target.cleanup_id, Some(episode.id));
    {
        let db = harness.service.db_conn().unwrap();
        crate::db::complete_cleanup_episode_for_job(&db, &harness.sandbox_id, episode.id, None)
            .unwrap()
            .expect("startup cleanup episode must commit Quarantine");
    }

    let row = harness.service.lookup_sandbox(&harness.sandbox_id).unwrap();
    assert_eq!(row.state, SandboxStatus::from(SandboxState::Quarantined));
    assert!(
        row.failure_reason.as_deref().is_some_and(
            |r| r.starts_with(pplx_space_sbx_mgr_client::RESTORE_UPGRADE_RETAINED_BACKUP)
        ),
        "crash-recovered restore-upgrade quarantine must carry RESTORE_UPGRADE_RETAINED_BACKUP, got: {:?}",
        row.failure_reason
    );
    assert_eq!(
        row.erase_safety(),
        crate::db::SandboxEraseSafety::RetainedFilesystemOnlyCopy
    );
    let evict_err = harness
        .service
        .evict_local_sandbox(
            &harness.sandbox_id,
            crate::service::eviction::EvictionClaim::Quarantined,
            None,
        )
        .await
        .expect_err("crash-recovered backup must survive eviction");
    assert_eq!(
        evict_err.code(),
        tonic::Code::FailedPrecondition,
        "{evict_err}"
    );
    assert_eq!(
        std::fs::read(backup_dir.join("rootfs.ext4")).unwrap(),
        E0_DISK_BYTES
    );
}

/// C3 proof: `wait_ready_and_mark_started_with_probe` leaves `execution_metadata`
/// at E0 when readiness fails, and commits `Started` + E1 atomically in one
/// transaction when readiness succeeds.
#[tokio::test]
async fn c3_readiness_commits_e1_and_started_atomically_or_leaves_e0_on_failure() {
    let harness = RetentionHarness::new();
    let attempt_id = SandboxActivationAttemptId::new();
    let episode = {
        let db = harness.service.db_conn().unwrap();
        crate::db::begin_activation_with_route_evidence(
            &db,
            &harness.sandbox_id,
            SandboxState::Suspended,
            crate::db::ActivationKind::ColdStart,
            Some(ExecutionGeneration::new(1).unwrap()),
            Some(attempt_id),
            crate::db::ActivationRouteAdmission {
                restore_upgrade: true,
                ..Default::default()
            },
        )
        .unwrap()
        .expect("enter Starting")
    };

    let empty_env = BTreeMap::new();
    let fail_err = wait_ready_and_mark_started_with_probe(
        harness.service.db.clone(),
        &harness.sandbox_id,
        &empty_env,
        5,
        "s1-readiness-fail",
        Some(episode.id),
        Some(&harness.e1),
        &|_| Err(Status::unavailable("injected E1 guest readiness failure")),
    )
    .await
    .expect_err("readiness failure must return error");
    assert_eq!(fail_err.code(), tonic::Code::Unavailable);
    let after_fail = harness.service.lookup_sandbox(&harness.sandbox_id).unwrap();
    assert_eq!(
        after_fail.state,
        SandboxStatus::from(SandboxState::Starting)
    );
    assert_eq!(
        after_fail.execution_metadata,
        Some(harness.e0.clone()),
        "C3: failed readiness must leave execution_metadata at E0"
    );

    // Stale cleanup_id must not commit Started or mutate execution_metadata.
    {
        let db = harness.service.db_conn().unwrap();
        let stale_id = pplx_space_sandbox_model::SandboxCleanupEpisodeId::new();
        let changed = crate::db::mark_start_succeeded_with_execution(
            &db,
            &harness.sandbox_id,
            Some(stale_id),
            &harness.e1,
        )
        .unwrap();
        assert!(!changed, "stale cleanup_id must be rejected");
    }
    let after_stale = harness.service.lookup_sandbox(&harness.sandbox_id).unwrap();
    assert_eq!(
        after_stale.state,
        SandboxStatus::from(SandboxState::Starting)
    );
    assert_eq!(after_stale.execution_metadata, Some(harness.e0.clone()));

    wait_ready_and_mark_started_with_probe(
        harness.service.db.clone(),
        &harness.sandbox_id,
        &empty_env,
        5,
        "s1-readiness-ok",
        Some(episode.id),
        Some(&harness.e1),
        &|_| Ok(()),
    )
    .await
    .expect("readiness success must commit Started + E1 atomically");
    let after_ok = harness.service.lookup_sandbox(&harness.sandbox_id).unwrap();
    assert_eq!(after_ok.state, SandboxStatus::from(SandboxState::Started));
    assert_eq!(
        after_ok.execution_metadata,
        Some(harness.e1.clone()),
        "C3: successful readiness must atomically commit Started + E1"
    );
}

/// C2 storage-level proof: both unsafe quarantine (`request_and_quarantine_cleanup_episode_for_job`)
/// and direct quarantine completion (`complete_cleanup_episode`) on a restore-upgrade-armed
/// episode stamp `RESTORE_UPGRADE_RETAINED_BACKUP` so erase safety stays
/// `RetainedFilesystemOnlyCopy` even if the caller did not pre-format the prefix.
#[tokio::test]
async fn c2_restore_upgrade_unsafe_quarantine_and_restoring_completion_preserve_retention() {
    let harness = RetentionHarness::new();
    let attempt_id = SandboxActivationAttemptId::new();
    {
        let db = harness.service.db_conn().unwrap();
        let episode = crate::db::begin_activation_with_route_evidence(
            &db,
            &harness.sandbox_id,
            SandboxState::Suspended,
            crate::db::ActivationKind::ColdStart,
            Some(ExecutionGeneration::new(1).unwrap()),
            Some(attempt_id),
            crate::db::ActivationRouteAdmission {
                restore_upgrade: true,
                ..Default::default()
            },
        )
        .unwrap()
        .expect("enter Starting");
        let quarantined = crate::db::request_and_quarantine_cleanup_episode_for_job(
            &db,
            &harness.sandbox_id,
            episode.id,
            SandboxQuarantineReasonCode::ColdActivationInterrupted,
            "new runtime not confirmed gone",
            None,
        )
        .unwrap();
        assert!(quarantined);
    }
    let row = harness.service.lookup_sandbox(&harness.sandbox_id).unwrap();
    assert_eq!(row.state, SandboxStatus::from(SandboxState::Quarantined));
    let reason = row.failure_reason.as_deref().unwrap();
    assert!(
        pplx_space_sbx_mgr_client::suspend_evidence_requires_retention(Some(reason)),
        "unsafe quarantine must retain backup marker: {reason}"
    );
    assert!(
        reason.contains("new runtime not confirmed gone"),
        "{reason}"
    );
    assert_eq!(
        row.erase_safety(),
        crate::db::SandboxEraseSafety::RetainedFilesystemOnlyCopy
    );

    // Direct completion (`complete_cleanup_episode`) from a restore-upgrade-armed
    // `Restoring` episode also stamps `RESTORE_UPGRADE_RETAINED_BACKUP` and
    // preserves `RetainedFilesystemOnlyCopy`.
    let direct_harness = RetentionHarness::new();
    {
        let db = direct_harness.service.db_conn().unwrap();
        let episode = crate::db::begin_activation_with_route_evidence(
            &db,
            &direct_harness.sandbox_id,
            SandboxState::Suspended,
            crate::db::ActivationKind::Restore,
            Some(ExecutionGeneration::new(1).unwrap()),
            Some(SandboxActivationAttemptId::new()),
            crate::db::ActivationRouteAdmission {
                restore_upgrade: true,
                ..Default::default()
            },
        )
        .unwrap()
        .expect("enter Restoring");
        crate::db::request_cleanup_episode(
            &db,
            &direct_harness.sandbox_id,
            episode.id,
            SandboxQuarantineReasonCode::ColdActivationInterrupted,
            "restore-upgrade interrupted during restore",
        )
        .unwrap();
        let completed =
            crate::db::complete_cleanup_episode(&db, &direct_harness.sandbox_id, episode.id)
                .unwrap();
        assert!(completed.is_some());
    }
    let direct_row = direct_harness
        .service
        .lookup_sandbox(&direct_harness.sandbox_id)
        .unwrap();
    assert_eq!(
        direct_row.state,
        SandboxStatus::from(SandboxState::Quarantined)
    );
    let direct_reason = direct_row.failure_reason.as_deref().unwrap();
    assert!(
        pplx_space_sbx_mgr_client::suspend_evidence_requires_retention(Some(direct_reason)),
        "direct restore-upgrade completion must preserve retention marker: {direct_reason}"
    );
    assert_eq!(
        direct_row.erase_safety(),
        crate::db::SandboxEraseSafety::RetainedFilesystemOnlyCopy
    );

    // Bare marker round-trip: `; `, `: `, and bare marker are all recognized.
    let marker = pplx_space_sbx_mgr_client::RESTORE_UPGRADE_RETAINED_BACKUP;
    assert!(
        pplx_space_sbx_mgr_client::suspend_evidence_requires_retention(Some(&format!(
            "{marker}; detail"
        )))
    );
    assert!(
        pplx_space_sbx_mgr_client::suspend_evidence_requires_retention(Some(&format!(
            "{marker}: detail"
        )))
    );
    assert!(pplx_space_sbx_mgr_client::suspend_evidence_requires_retention(Some(marker)));
}

/// Rollback restaging atomically transitions `Stopped -> Suspended` AND resets
/// `execution_metadata` back to the rolled-back checkpoint's execution binding
/// in one transaction, so a crash between restage and `start_from_checkpoint`
/// never leaves a newer E1 binding stranded on the row.
#[tokio::test]
async fn c5_rollback_restage_atomically_updates_state_and_execution_binding() {
    let harness = RetentionHarness::new();
    {
        let db = harness.service.db_conn().unwrap();
        crate::db::upsert_sandbox_execution_metadata(&db, &harness.sandbox_id, &harness.e1)
            .unwrap();
        let _ = crate::db::update_state_from_states(
            &db,
            &harness.sandbox_id,
            crate::db::StateSet::of(&[SandboxState::Suspended]),
            SandboxState::Stopped,
        )
        .unwrap();

        let outcome = crate::db::restage_rolled_back_full_snapshot_with_execution(
            &db,
            &harness.sandbox_id,
            Some(&harness.e0),
        )
        .unwrap();
        assert!(matches!(
            outcome,
            crate::db::StateWriteOutcome::Applied { .. }
        ));
    }
    let row = harness.service.lookup_sandbox(&harness.sandbox_id).unwrap();
    assert_eq!(row.state, SandboxStatus::from(SandboxState::Suspended));
    assert_eq!(row.execution_metadata, Some(harness.e0.clone()));

    // Already-suspended row still refreshes its execution binding atomically.
    {
        let db = harness.service.db_conn().unwrap();
        crate::db::upsert_sandbox_execution_metadata(&db, &harness.sandbox_id, &harness.e1)
            .unwrap();
        let outcome = crate::db::restage_rolled_back_full_snapshot_with_execution(
            &db,
            &harness.sandbox_id,
            Some(&harness.e0),
        )
        .unwrap();
        assert!(matches!(
            outcome,
            crate::db::StateWriteOutcome::Refused {
                refusal: crate::db::StateWriteRefusal::FromState,
                ..
            }
        ));
    }
    let row = harness.service.lookup_sandbox(&harness.sandbox_id).unwrap();
    assert_eq!(row.execution_metadata, Some(harness.e0.clone()));

    // Non-stopped, non-suspended state rejects without mutating execution_metadata.
    {
        let db = harness.service.db_conn().unwrap();
        crate::db::upsert_sandbox_execution_metadata(&db, &harness.sandbox_id, &harness.e1)
            .unwrap();
        let _ = crate::db::update_state_from_states(
            &db,
            &harness.sandbox_id,
            crate::db::StateSet::of(&[SandboxState::Suspended]),
            SandboxState::Started,
        )
        .unwrap();
        let outcome = crate::db::restage_rolled_back_full_snapshot_with_execution(
            &db,
            &harness.sandbox_id,
            Some(&harness.e0),
        )
        .unwrap();
        assert!(matches!(
            outcome,
            crate::db::StateWriteOutcome::Refused {
                refusal: crate::db::StateWriteRefusal::FromState,
                ..
            }
        ));
    }
    let row = harness.service.lookup_sandbox(&harness.sandbox_id).unwrap();
    assert_eq!(row.state, SandboxStatus::from(SandboxState::Started));
    assert_eq!(row.execution_metadata, Some(harness.e1.clone()));
}

/// Minimal ClusterApi stub answering `GetArtifactBackupLocation` with
/// `NotFound` so `enqueue_artifact_backup_authorized` exercises its full
/// readiness-lookup -> local-file validation path in unit tests.
#[derive(Clone)]
struct MissingRemoteBackup;

impl tonic::server::NamedService for MissingRemoteBackup {
    const NAME: &'static str = "space.node.api.v1.ClusterApi";
}

impl
    tonic::server::UnaryService<pplx_space_node_api_client::proto::GetArtifactBackupLocationRequest>
    for MissingRemoteBackup
{
    type Response = pplx_space_node_api_client::proto::GetArtifactBackupLocationResponse;
    type Future = std::future::Ready<Result<tonic::Response<Self::Response>, Status>>;

    fn call(
        &mut self,
        _: tonic::Request<pplx_space_node_api_client::proto::GetArtifactBackupLocationRequest>,
    ) -> Self::Future {
        std::future::ready(Err(Status::not_found("no ready backup")))
    }
}

impl<B> tower::Service<http::Request<B>> for MissingRemoteBackup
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
        Box::pin(async move {
            let mut grpc = tonic::server::Grpc::new(tonic_prost::ProstCodec::default());
            Ok(grpc.unary(MissingRemoteBackup, request).await)
        })
    }
}

/// C5 proof: `refuse_superseded_checkpoint` rejects an E0 checkpoint once the
/// sandbox row is bound to E1, rejects corrupt sidecars when execution metadata
/// is saved, allows matching and sidecarless legacy E0 checkpoints, and blocks
/// reupload + pinned/by-id artifact backup without masking missing-file markers.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn c5_superseded_checkpoint_fence_blocks_reuse_and_reupload_adoption() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let stop = tokio_util::sync::CancellationToken::new();
    let server = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(MissingRemoteBackup)
            .serve_with_incoming_shutdown(
                tokio_stream::wrappers::TcpListenerStream::new(listener),
                stop.clone().cancelled_owned(),
            ),
    );
    let token = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(token.path(), "restore-retention-test-token").unwrap();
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
            Some(token.path().as_os_str()),
        ),
        (
            "SPACE_INTERNAL_TOKEN",
            Some(std::ffi::OsStr::new("restore-retention-test")),
        ),
    ];
    let child = pplx_space_test_env::enter_test_process(&vars);
    if !child {
        stop.cancel();
        server.await.unwrap().unwrap();
        return;
    }

    let harness = RetentionHarness::new();
    let snapshot_dir = harness.cache.join(&harness.sandbox_id).join("snapshot");

    // Matching E0 row + E0 checkpoint passes.
    let e0_row = harness.service.lookup_sandbox(&harness.sandbox_id).unwrap();
    refuse_superseded_checkpoint(&e0_row, &snapshot_dir).expect("matching E0 checkpoint must pass");

    // Legacy sidecarless E0 checkpoint (neither runtime.json nor
    // snapshot.json) on an E0-bound row stays interoperable.
    let saved_runtime_json = std::fs::read(snapshot_dir.join("runtime.json")).unwrap();
    let saved_snapshot_json = std::fs::read(snapshot_dir.join("snapshot.json")).unwrap();
    std::fs::remove_file(snapshot_dir.join("runtime.json")).unwrap();
    std::fs::remove_file(snapshot_dir.join("snapshot.json")).unwrap();
    refuse_superseded_checkpoint(&e0_row, &snapshot_dir)
        .expect("sidecarless legacy E0 checkpoint on E0 row must remain interoperable");
    std::fs::write(snapshot_dir.join("runtime.json"), &saved_runtime_json).unwrap();
    std::fs::write(snapshot_dir.join("snapshot.json"), &saved_snapshot_json).unwrap();

    // Once the sandbox row commits E1, the stale E0 checkpoint is refused.
    {
        let db = harness.service.db_conn().unwrap();
        crate::db::upsert_sandbox_execution_metadata(&db, &harness.sandbox_id, &harness.e1)
            .unwrap();
    }
    let e1_row = harness.service.lookup_sandbox(&harness.sandbox_id).unwrap();
    let err = refuse_superseded_checkpoint(&e1_row, &snapshot_dir)
        .expect_err("stale E0 checkpoint on E1 row must be refused");
    assert_eq!(err.code(), tonic::Code::FailedPrecondition, "{err}");
    assert!(err.message().contains("superseded"), "{err}");

    // Reupload path refuses the superseded E0 checkpoint on an E1-bound row
    // with the supersession message specifically.
    let adopt_err = harness
        .service
        .reupload_legacy_sandbox_for_eviction(&harness.sandbox_id)
        .await
        .expect_err("reupload adoption must refuse superseded E0 checkpoint on E1 row");
    assert_eq!(
        adopt_err.code(),
        tonic::Code::FailedPrecondition,
        "{adopt_err}"
    );
    assert!(adopt_err.message().contains("superseded"), "{adopt_err}");

    // Pinned CurrentInstance and Source::LocalArtifactId backup requests both
    // refuse the superseded E0 checkpoint on an E1-bound row.
    for source in [
        crate::proto::enqueue_artifact_backup_request::Source::CurrentInstance(
            crate::proto::CurrentInstanceSource {},
        ),
        crate::proto::enqueue_artifact_backup_request::Source::LocalArtifactId(
            harness.local_artifact_id.to_string(),
        ),
    ] {
        let backup_err = harness
            .service
            .enqueue_artifact_backup_authorized(
                crate::proto::EnqueueArtifactBackupRequest {
                    sandbox_id: harness.sandbox_id.clone(),
                    expected_artifact_kind: crate::proto::ArtifactKind::Full as i32,
                    source: Some(source),
                },
                crate::service::grpc_lifecycle::BackupCaller::Rpc,
            )
            .await
            .expect_err("enqueue_artifact_backup must refuse superseded E0 checkpoint on E1 row");
        assert_eq!(
            backup_err.code(),
            tonic::Code::FailedPrecondition,
            "{backup_err}"
        );
        assert!(backup_err.message().contains("superseded"), "{backup_err}");
    }

    // Corrupt sidecar metadata is also refused when execution metadata is saved.
    std::fs::write(snapshot_dir.join("runtime.json"), b"not-valid-json").unwrap();
    let corrupt_err = refuse_superseded_checkpoint(&e1_row, &snapshot_dir)
        .expect_err("corrupt checkpoint sidecar must be refused");
    assert_eq!(
        corrupt_err.code(),
        tonic::Code::FailedPrecondition,
        "{corrupt_err}"
    );

    // Missing `memory` (while `vmstate` exists) on a pinned
    // CurrentInstance backup still reports REUPLOAD_ARTIFACT_MISSING_MARKER
    // instead of being masked as superseded.
    std::fs::write(snapshot_dir.join("runtime.json"), &saved_runtime_json).unwrap();
    let saved_memory = std::fs::read(snapshot_dir.join("memory")).unwrap();
    std::fs::remove_file(snapshot_dir.join("memory")).unwrap();
    let missing_mem_err = harness
        .service
        .enqueue_artifact_backup_authorized(
            crate::proto::EnqueueArtifactBackupRequest {
                sandbox_id: harness.sandbox_id.clone(),
                expected_artifact_kind: crate::proto::ArtifactKind::Full as i32,
                source: Some(
                    crate::proto::enqueue_artifact_backup_request::Source::CurrentInstance(
                        crate::proto::CurrentInstanceSource {},
                    ),
                ),
            },
            crate::service::grpc_lifecycle::BackupCaller::Rpc,
        )
        .await
        .expect_err("missing memory must fail with missing-artifact marker");
    assert_eq!(
        missing_mem_err.code(),
        tonic::Code::FailedPrecondition,
        "{missing_mem_err}"
    );
    assert!(
        missing_mem_err.message().contains(
            pplx_space_rpc_contracts::node_drain_signals::REUPLOAD_ARTIFACT_MISSING_MARKER
        ),
        "{missing_mem_err}"
    );
    std::fs::write(snapshot_dir.join("memory"), &saved_memory).unwrap();

    // Encrypted superseded E0 checkpoint (`snapshot.luks` + `cow.luks`,
    // no plaintext `vmstate`) is also refused on an E1-bound row.
    {
        let db = harness.service.db_conn().unwrap();
        db.execute(
            "UPDATE sandboxes SET volume_encryption = 1 WHERE id = ?1",
            [harness.sandbox_id.as_str()],
        )
        .unwrap();
    }
    let saved_vmstate = std::fs::read(snapshot_dir.join("vmstate")).unwrap();
    let saved_snap_json = std::fs::read(snapshot_dir.join("snapshot.json")).unwrap();
    let mut enc_snap_json: serde_json::Value = serde_json::from_slice(&saved_snap_json).unwrap();
    enc_snap_json["encrypted"] = serde_json::Value::Bool(true);
    std::fs::write(
        snapshot_dir.join("snapshot.json"),
        serde_json::to_vec(&enc_snap_json).unwrap(),
    )
    .unwrap();
    std::fs::remove_file(snapshot_dir.join("vmstate")).unwrap();
    std::fs::write(snapshot_dir.join("snapshot.luks"), b"encrypted-snap").unwrap();
    std::fs::write(snapshot_dir.join("cow.luks"), b"encrypted-cow").unwrap();
    let enc_err = harness
        .service
        .enqueue_artifact_backup_authorized(
            crate::proto::EnqueueArtifactBackupRequest {
                sandbox_id: harness.sandbox_id.clone(),
                expected_artifact_kind: crate::proto::ArtifactKind::Full as i32,
                source: Some(
                    crate::proto::enqueue_artifact_backup_request::Source::CurrentInstance(
                        crate::proto::CurrentInstanceSource {},
                    ),
                ),
            },
            crate::service::grpc_lifecycle::BackupCaller::Rpc,
        )
        .await
        .expect_err("encrypted superseded E0 checkpoint must be refused on E1 row");
    assert_eq!(enc_err.code(), tonic::Code::FailedPrecondition, "{enc_err}");
    assert!(enc_err.message().contains("superseded"), "{enc_err}");
    std::fs::remove_file(snapshot_dir.join("snapshot.luks")).unwrap();
    std::fs::remove_file(snapshot_dir.join("cow.luks")).unwrap();
    std::fs::write(snapshot_dir.join("vmstate"), &saved_vmstate).unwrap();
    std::fs::write(snapshot_dir.join("snapshot.json"), &saved_snap_json).unwrap();
    {
        let db = harness.service.db_conn().unwrap();
        db.execute(
            "UPDATE sandboxes SET volume_encryption = 0 WHERE id = ?1",
            [harness.sandbox_id.as_str()],
        )
        .unwrap();
    }

    // Missing checkpoint files still report REUPLOAD_ARTIFACT_MISSING_MARKER
    // so node-drain permanent-failure classification stays intact.
    std::fs::remove_file(snapshot_dir.join("vmstate")).unwrap();
    let missing_err = harness
        .service
        .reupload_legacy_sandbox_for_eviction(&harness.sandbox_id)
        .await
        .expect_err("missing vmstate must still fail");
    assert_eq!(
        missing_err.code(),
        tonic::Code::FailedPrecondition,
        "{missing_err}"
    );
    assert!(
        missing_err.message().contains(
            pplx_space_rpc_contracts::node_drain_signals::REUPLOAD_ARTIFACT_MISSING_MARKER
        ),
        "{missing_err}"
    );
    stop.cancel();
    server.await.unwrap().unwrap();
}
