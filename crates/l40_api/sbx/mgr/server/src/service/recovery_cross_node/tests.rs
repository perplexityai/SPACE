use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::{LocalArtifactId, SnapshotId};

use super::*;
use crate::service::tests::service_tests::service_with_runtime_probe;
use crate::service::write_gate::{UnlockedWriter, WriteAdmission};
use crate::state::SandboxStatus;

/// The reclamation fences wait rather than discarding a finished transfer.
///
/// The reclamation boundary is reached only after the whole staging transfer has
/// completed — up to two three-hour volume-manager waits plus a rootfs pull. A
/// non-blocking acquisition here turned any momentary lock holder into a
/// `RestoreOperationBusy` for the user-facing `Start` RPC, throwing that work away
/// with no retry of either fence.
#[tokio::test]
async fn the_reclamation_fences_wait_instead_of_discarding_a_finished_transfer() {
    let canonical_id = SandboxId::new().to_string();
    let cleanup_locks = Arc::new(std::sync::Mutex::new(std::collections::BTreeMap::new()));
    let cleanup_lock = Arc::new(tokio::sync::Mutex::new(()));
    let staging_lock =
        crate::auto_lifecycle::AutoLifecycleCoordinator::default().staging_lock(&canonical_id);

    let held_cleanup = Arc::clone(&cleanup_lock).lock_owned().await;
    let cleanup_owner = crate::service::cleanup_support::CleanupLockGuard::new(
        Arc::clone(&cleanup_locks),
        canonical_id.clone(),
        Arc::clone(&cleanup_lock),
    );
    let mut acquisition = Box::pin(acquire_canonical_reclamation_fences(
        cleanup_owner,
        Arc::clone(&staging_lock),
    ));
    assert!(
        futures_util::poll!(&mut acquisition).is_pending(),
        "a held cleanup lock must make the reclamation wait, not fail"
    );
    drop(held_cleanup);
    let (cleanup_fence, staging_guard) = acquisition.await;

    // And both are held afterwards, so the destructive boundary below the call
    // site runs under cleanup-then-staging ownership.
    Arc::clone(&cleanup_lock)
        .try_lock_owned()
        .expect_err("the reclamation must hold the cleanup fence it acquired");
    Arc::clone(&staging_lock)
        .try_lock_owned()
        .expect_err("the reclamation must hold the staging lock it acquired");
    drop((cleanup_fence, staging_guard));

    // The staging half separately. Asserting only the cleanup half leaves the
    // regression this exists to catch — a non-blocking staging acquisition —
    // invisible: the future is `Pending` because cleanup is held, and both guards
    // genuinely are held at the end, so a green test would ship a discarded
    // multi-hour transfer.
    let held_staging = Arc::clone(&staging_lock).lock_owned().await;
    let cleanup_owner = crate::service::cleanup_support::CleanupLockGuard::new(
        cleanup_locks,
        canonical_id,
        Arc::clone(&cleanup_lock),
    );
    let mut acquisition = Box::pin(acquire_canonical_reclamation_fences(
        cleanup_owner,
        Arc::clone(&staging_lock),
    ));
    assert!(
        futures_util::poll!(&mut acquisition).is_pending(),
        "a held staging lock must make the reclamation wait, not fail"
    );
    drop(held_staging);
    drop(acquisition.await);
}

#[test]
fn interrupted_restore_uses_the_incoming_authoritative_source() {
    let persisted: ExactStorageUri =
        "s3://test-bucket/suspend_snapshots/persisted?region=us-east-1"
            .parse()
            .unwrap();
    let incoming = "s3://test-bucket/suspend_snapshots/incoming?region=us-east-1";

    let selected = select_interrupted_restore_source(Some(incoming), Some(persisted))
        .unwrap()
        .unwrap();
    assert_eq!(selected.as_wire(), incoming);
}

#[test]
fn interrupted_restore_persists_new_source_for_uri_less_retry() {
    let conn = crate::db::test_conn();
    let sandbox_id = SandboxId::new();
    let persisted: ExactStorageUri = "s3://test-bucket/suspend_snapshots/source-a?region=us-east-1"
        .parse()
        .unwrap();
    let selected: ExactStorageUri = "s3://test-bucket/suspend_snapshots/source-b?region=us-east-1"
        .parse()
        .unwrap();
    insert_remote_restoring_row(
        &conn,
        &sandbox_id.to_string(),
        &crate::restore_operation::RemoteRestoreOperation::metadata_staging(persisted.clone()),
    );

    persist_selected_interrupted_restore_source(&conn, sandbox_id, &persisted, &selected).unwrap();

    let durable_source: ExactStorageUri = crate::db::read::sandbox(&conn, &sandbox_id.to_string())
        .unwrap()
        .unwrap()
        .restore_operation
        .unwrap()
        .remote_source()
        .unwrap()
        .clone();
    let next_retry = select_interrupted_restore_source(None, Some(durable_source))
        .unwrap()
        .unwrap();
    assert_eq!(next_retry, selected);
}

#[test]
fn canonical_root_reclaim_requires_unchanged_provenance() {
    let source_a: ExactStorageUri = "s3://test-bucket/suspend/source-a?region=us-east-1"
        .parse()
        .unwrap();
    let source_b: ExactStorageUri = "s3://test-bucket/suspend/source-b?region=us-east-1"
        .parse()
        .unwrap();

    assert_eq!(
        canonical_root_reclaim_decision(&source_a, Some(&source_a), true).unwrap(),
        CanonicalRootReclaimDecision::Reclaim
    );
    canonical_root_reclaim_decision(&source_a, Some(&source_b), true).unwrap_err();
    canonical_root_reclaim_decision(&source_a, None, true).unwrap_err();
    assert_eq!(
        canonical_root_reclaim_decision(&source_a, None, false).unwrap(),
        CanonicalRootReclaimDecision::AlreadyVacant
    );
}

#[test]
fn canonical_root_reclaim_requires_the_staged_source_to_remain_exact() {
    let source_b: ExactStorageUri = "s3://test-bucket/suspend/source-b?region=us-east-1"
        .parse()
        .unwrap();
    let source_c: ExactStorageUri = "s3://test-bucket/suspend/source-c?region=us-east-1"
        .parse()
        .unwrap();

    ensure_staged_restore_source(&source_b, Some(&source_b)).unwrap();
    ensure_staged_restore_source(&source_b, Some(&source_c)).unwrap_err();
    ensure_staged_restore_source(&source_b, None).unwrap_err();
}

#[test]
fn canonical_conflict_failure_does_not_change_transfer_scope() {
    let conn = crate::db::test_conn();
    let sandbox_id = SandboxId::new();
    insert_restoring_row(&conn, &sandbox_id.to_string());
    let scope = pplx_space_snapshot_model::TransferScopeId::new();
    assert!(
        crate::db::insert_restore_transfer_scope(
            &conn,
            &sandbox_id.to_string(),
            scope,
            None,
            None,
            "/space/cache/.restore-scope",
        )
        .unwrap()
    );

    persist_cross_node_staging_failure(
        &conn,
        sandbox_id,
        "canonical-root classification",
        &crate::snapshot_restore::RestoreError::CanonicalRootConflict { sandbox_id },
        // No recovery claim: this is the ordinary restore path.
        None,
    )
    .unwrap();

    let retained = crate::db::restore_transfer_scope(&conn, &sandbox_id.to_string())
        .unwrap()
        .unwrap();
    assert_eq!(retained.transfer_scope_id, scope);
    let failure_reason: String = crate::db::read::sandbox(&conn, &sandbox_id.to_string())
        .unwrap()
        .unwrap()
        .failure_reason
        .unwrap();
    assert!(failure_reason.contains("canonical cache root"));
}

#[tokio::test]
async fn exchanged_restore_cleanup_failure_retains_scope_until_retry() {
    let conn = crate::db::test_conn();
    let sandbox_id = SandboxId::new().to_string();
    insert_remote_restoring_row(
        &conn,
        &sandbox_id,
        &crate::restore_operation::RemoteRestoreOperation::artifact_staging(
            "s3://test-bucket/suspend/source?region=us-east-1"
                .parse()
                .unwrap(),
        ),
    );
    let generation = pplx_space_sandbox_model::ExecutionGeneration::new(7).unwrap();
    let attempt_a = pplx_space_sandbox_model::SandboxActivationAttemptId::from_uuid(
        uuid::Uuid::parse_str("019c0000-0000-7000-8000-000000000001").unwrap(),
    );
    let attempt_b = pplx_space_sandbox_model::SandboxActivationAttemptId::from_uuid(
        uuid::Uuid::parse_str("019c0000-0000-7000-8000-000000000002").unwrap(),
    );
    let attempt_c = pplx_space_sandbox_model::SandboxActivationAttemptId::from_uuid(
        uuid::Uuid::parse_str("019c0000-0000-7000-8000-000000000003").unwrap(),
    );
    let transfer_scope_id = pplx_space_snapshot_model::TransferScopeId::new();
    assert!(
        crate::db::insert_restore_transfer_scope(
            &conn,
            &sandbox_id,
            transfer_scope_id,
            Some(generation),
            Some(attempt_b),
            "/space/cache/restore-staging/exchanged",
        )
        .unwrap()
    );
    let db = crate::db::SharedConnection::new(conn);

    let failed = finalize_exchanged_restore_after_cleanup(
        &db,
        std::future::ready(Err(crate::snapshot_restore::RestoreError::Other(
            "injected remnant cleanup failure".to_string(),
        ))),
        |conn| {
            crate::db::publish_restored_suspended_without_artifact(conn, &sandbox_id).map_err(
                |error| {
                    crate::snapshot_restore::RestoreError::Other(format!(
                        "finalize restored sandbox: {error}"
                    ))
                },
            )
        },
    )
    .await;
    assert!(failed.is_err());
    {
        let conn = db.lock().unwrap();
        assert_eq!(
            crate::service::recovery::tests::status_label(&conn, &sandbox_id)
                .unwrap()
                .as_str(),
            SandboxState::Restoring.as_str(),
        );
        assert_eq!(
            crate::db::restore_transfer_scope(&conn, &sandbox_id)
                .unwrap()
                .unwrap()
                .transfer_scope_id,
            transfer_scope_id,
            "failed physical cleanup must retain the exact durable retry owner"
        );
    }

    let retained_b = {
        let conn = db.lock().unwrap();
        crate::db::restore_transfer_scope(&conn, &sandbox_id)
            .unwrap()
            .unwrap()
    };
    let retained_c =
        claim_exchanged_restore_cleanup(&db, &sandbox_id, &retained_b, generation, attempt_c)
            .unwrap();
    assert_eq!(retained_c.transfer_scope_id, transfer_scope_id);
    assert_eq!(retained_c.staging_dir, retained_b.staging_dir);
    assert_eq!(retained_c.activation_attempt_id, Some(attempt_c));
    assert!(
        claim_exchanged_restore_cleanup(&db, &sandbox_id, &retained_c, generation, attempt_a,)
            .is_err(),
        "delayed A must remain fenced after C takes over B's failed cleanup"
    );

    finalize_exchanged_restore_after_cleanup(&db, std::future::ready(Ok(())), |conn| {
        crate::db::publish_restored_suspended_without_artifact(conn, &sandbox_id).map_err(|error| {
            crate::snapshot_restore::RestoreError::Other(format!(
                "finalize restored sandbox: {error}"
            ))
        })
    })
    .await
    .unwrap();
    let conn = db.lock().unwrap();
    assert_eq!(
        crate::service::recovery::tests::status_label(&conn, &sandbox_id)
            .unwrap()
            .as_str(),
        SandboxState::Suspended.as_str(),
    );
    assert!(
        crate::db::restore_transfer_scope(&conn, &sandbox_id)
            .unwrap()
            .is_none(),
        "successful retry must retire the durable scope with lifecycle finalization"
    );
}

fn restore_artifact_as_new_context(
    artifact_snapshot_id: SnapshotId,
    artifact_kind: pplx_space_snapshot_model::ArtifactKind,
) -> RestoreArtifactAsNewContext {
    RestoreArtifactAsNewContext {
        source_sandbox_id: SandboxId::new(),
        artifact_snapshot_id,
        target_owner: format!("user:{}", uuid::Uuid::now_v7()).parse().unwrap(),
        artifact_kind,
        target_disk_io_limits: None,
        volume_encryption: false,
        target_network_policy: None,
    }
}

#[test]
fn interrupted_restore_as_new_reuses_published_canonical_staging() {
    assert_eq!(
        restore_as_new_metadata_destination(true, true),
        RestoreAsNewMetadataDestination::Canonical,
    );
}

#[test]
fn interrupted_restore_as_new_publishes_metadata_and_finalizes_as_stopped() {
    let sandbox_dir = tempfile::tempdir().unwrap();
    let conn = crate::db::test_conn();
    let sandbox_id = SandboxId::new().to_string();
    insert_restoring_row(&conn, &sandbox_id);
    let (mut meta, _) = disk_artifact_meta();
    rebind_artifact_snapshot_identity(
        &mut meta,
        &sandbox_id,
        &"user:019f8000-0000-7000-8000-000000000005".parse().unwrap(),
    )
    .unwrap();

    let result = finalize_recovered_published_restore(
        &conn,
        &sandbox_id,
        sandbox_dir.path(),
        &meta,
        true,
        CrossNodeRestoreTarget::SuspendedCheckpoint,
    );

    assert!(
        result.is_ok(),
        "disk restore-as-new must finalize: {result:?}"
    );
    assert_eq!(
        crate::service::recovery::tests::status_label(&conn, &sandbox_id).unwrap(),
        SandboxState::Stopped.as_str(),
    );
    let published: pplx_space_artifact_model::SandboxArtifactMetadata = serde_json::from_slice(
        &std::fs::read(sandbox_dir.path().join("metadata.json"))
            .expect("restore-as-new recovery must publish sandbox metadata"),
    )
    .unwrap();
    assert_eq!(published.sandbox_id.to_string(), sandbox_id);
}

pub(in crate::service) fn disk_artifact_meta() -> (
    crate::snapshot_upload::SnapshotMeta,
    pplx_space_snapshot_model::SnapshotName,
) {
    let capture_name: pplx_space_snapshot_model::SnapshotName =
        "d-operation-019f8000-0000-7000-8000-000000000006"
            .parse()
            .unwrap();
    let execution = pplx_space_execution_spec::SnapshotExecutionMetadata::new(
        pplx_space_execution_spec::ExecutionMetadata::initial_firecracker(
            std::env::consts::ARCH.parse().unwrap(),
            vec![],
        ),
    )
    .unwrap();
    (
        crate::snapshot_upload::SnapshotMeta {
            version: crate::snapshot_upload::SNAPSHOT_METADATA_VERSION,
            execution: Some(execution),
            sandbox_id: "019f8000-0000-7000-8000-000000000002".to_string(),
            size_bytes: 0,
            rootfs_size_bytes: None,
            created_at: "2026-07-31T00:00:00Z".to_string(),
            source: crate::snapshot_upload::SnapshotSource {
                runtime: pplx_space_execution_spec::RUNTIME_FIRECRACKER_ALIAS.to_string(),
                runtime_version: None,
                state_format_version: None,
                template_id: "seed".to_string(),
                content_hash: None,
                rootfs_size_mib: None,
                rootfs_version: None,
                kernel_version: None,
                kernel_digest: None,
                disk_io_max_operations_per_sec: None,
                disk_io_max_bandwidth_mib_per_sec: None,
            },
            sandbox: Some(crate::snapshot_upload::SnapshotSandbox {
                owner: "user:019f8000-0000-7000-8000-000000000003".to_string(),
                snapshots_enabled: true,
                process_env: std::collections::BTreeMap::new(),
                auto_lifecycle: pplx_space_auto_lifecycle::AutoLifecyclePolicy::disabled(),
            }),
            rootfs_diff_format: None,
            rootfs_send_source_id: None,
            encrypted: false,
            rootfs_encryption_source: None,
            local_artifact_id: Some(LocalArtifactId::new()),
            artifact_kind: Some(pplx_space_snapshot_model::ArtifactKind::Disk),
            artifact_origin: Some(pplx_space_snapshot_model::ArtifactOrigin::Snapshot),
            artifact_snapshot_name: Some(capture_name.clone()),
        },
        capture_name,
    )
}

/// A `stop`-origin disk artifact: what a drained node publishes for a stopped
/// resident, and the only artifact shape a stopped materialization may pin.
fn evacuated_stop_disk_meta() -> crate::snapshot_upload::SnapshotMeta {
    let (mut meta, _) = disk_artifact_meta();
    meta.artifact_origin = Some(pplx_space_snapshot_model::ArtifactOrigin::Stop);
    meta.artifact_snapshot_name = None;
    meta
}

fn insert_restoring_row(conn: &crate::db::Connection, sandbox_id: &str) {
    crate::db::fixture::insert_test_sandbox(conn, sandbox_id, SandboxState::Restoring);
}

/// A `restoring` row as the cross-node restore inserts it, staging
/// `operation`.
pub(in crate::service) fn insert_remote_restoring_row(
    conn: &crate::db::Connection,
    sandbox_id: &str,
    operation: &crate::restore_operation::RemoteRestoreOperation,
) {
    let uuid8 = pplx_space_sandbox_model::SandboxRuntimeLabel::parse("sandbox1").unwrap();
    let user = pplx_space_accounts::SandboxOwner::parse("user").unwrap();
    crate::db::restore_adopt_orphan_or_insert_sandbox_in_transaction(
        conn,
        crate::db::InsertSandboxParams {
            guest_image: Default::default(),
            id: sandbox_id,
            uuid8: &uuid8,
            state: SandboxState::Restoring.into(),
            template: "seed",
            template_hash: None,
            user: &user,
            runtime: "fc",
            snapshots_enabled: false,
            rootfs_size_mb: None,
            disk_io_limits: Default::default(),
            pool_template: None,
            volume_encryption: false,
            process_env: &std::collections::BTreeMap::new(),
            auto_lifecycle: &pplx_space_auto_lifecycle::AutoLifecyclePolicy::disabled(),
            network_policy_override: None,
            network_policy_generation: 0,
            network_policy_authority: crate::db::PolicyAuthority::Cluster,
            auto_lifecycle_authority: crate::db::PolicyAuthority::Cluster,
        },
        operation,
    )
    .unwrap();
}

fn current_pin(
    conn: &crate::db::Connection,
    sandbox_id: &str,
) -> Option<pplx_space_snapshot_model::LocalArtifactId> {
    let Ok(Some(row)) = crate::db::read::sandbox(conn, sandbox_id) else {
        panic!("sandbox {sandbox_id} must have a readable row");
    };
    row.current_local_artifact_id
}

#[test]
fn a_stop_origin_disk_artifact_is_the_pin_a_stopped_materialization_takes() {
    let meta = evacuated_stop_disk_meta();

    assert_eq!(
        stopped_materialization_pin(&meta, meta.local_artifact_id.unwrap()).unwrap(),
        meta.local_artifact_id.unwrap()
    );
}

/// Every artifact shape that is *not* an evacuated stopped disk, refused.
///
/// Each of these is a real artifact the selector could hand this path if it
/// picked the wrong row, and each would leave the sandbox pinned to bytes that
/// are not the disk it was evacuated with: a fork's immutable source, a
/// suspend checkpoint that also carries VM memory, a user's named snapshot, or
/// a legacy sidecar from before typed artifacts existed.
#[test]
fn a_stopped_materialization_refuses_every_artifact_that_is_not_its_own_disk() {
    use pplx_space_snapshot_model::{ArtifactKind, ArtifactOrigin};

    type MetaMutation = Box<dyn Fn(&mut crate::snapshot_upload::SnapshotMeta)>;
    let cases: Vec<(&str, MetaMutation)> = vec![
        (
            "a fork's immutable source disk",
            Box::new(|meta: &mut crate::snapshot_upload::SnapshotMeta| {
                meta.artifact_origin = Some(ArtifactOrigin::Fork);
            }),
        ),
        (
            "a named user snapshot",
            Box::new(|meta: &mut crate::snapshot_upload::SnapshotMeta| {
                meta.artifact_origin = Some(ArtifactOrigin::Snapshot);
            }),
        ),
        (
            "a suspend checkpoint carrying VM memory",
            Box::new(|meta: &mut crate::snapshot_upload::SnapshotMeta| {
                meta.artifact_kind = Some(ArtifactKind::Full);
                meta.artifact_origin = Some(ArtifactOrigin::Suspend);
            }),
        ),
        (
            "a disk artifact whose sidecar names no local artifact",
            Box::new(|meta: &mut crate::snapshot_upload::SnapshotMeta| {
                meta.local_artifact_id = None;
            }),
        ),
        (
            "an encrypted capture, which stages no plaintext rootfs",
            Box::new(|meta: &mut crate::snapshot_upload::SnapshotMeta| {
                meta.encrypted = true;
            }),
        ),
        (
            "a legacy sidecar from before typed artifacts",
            Box::new(|meta: &mut crate::snapshot_upload::SnapshotMeta| {
                meta.artifact_kind = None;
                meta.artifact_origin = None;
            }),
        ),
    ];

    for (description, mutate) in cases {
        let mut meta = evacuated_stop_disk_meta();
        mutate(&mut meta);
        let expected = meta.local_artifact_id.unwrap_or_default();
        let error = stopped_materialization_pin(&meta, expected).expect_err(&format!(
            "{description} must not be pinned as an evacuated stopped disk"
        ));
        assert!(
            matches!(
                error,
                crate::snapshot_restore::RestoreError::StoppedMaterializationArtifactUnsuitable { .. }
            ),
            "{description} produced the wrong refusal: {error:?}"
        );
    }
}

/// `stopped_materialization_pin` refuses a sidecar naming a different artifact
/// than the caller expects.
///
/// It is the check `run_cross_node_restore` runs on the sidecar as soon as it
/// lands, ahead of the rootfs transfer and ahead of the finalize; that ordering
/// is only exercised end to end, since driving the restore needs object
/// storage. This test pins the comparison itself.
/// Putting the comparison here rather than at the reply is what keeps a
/// disagreement from costing a multi-gigabyte pull and leaving a committed row
/// pinned to an artifact the boundary then refuses to vouch for — recoverable
/// only by a caller that corrects its request.
#[test]
fn the_stopped_pin_refuses_an_unexpected_artifact() {
    let meta = evacuated_stop_disk_meta();
    let staged = meta.local_artifact_id.unwrap();
    let asked_for = pplx_space_snapshot_model::LocalArtifactId::new();

    let error = stopped_materialization_pin(&meta, asked_for)
        .expect_err("a sidecar naming a different artifact must not be pinned");

    match error {
        crate::snapshot_restore::RestoreError::StoppedMaterializationArtifactMismatch {
            expected,
            staged: got,
        } => {
            assert_eq!(expected, asked_for);
            assert_eq!(got, staged);
        }
        other => panic!("expected a mismatch refusal, got {other:?}"),
    }
}

/// The row is left untouched by that refusal — the point of catching it early.
#[test]
fn an_unexpected_artifact_leaves_the_row_alone() {
    let conn = crate::db::test_conn();
    let sandbox_id = SandboxId::new().to_string();
    insert_restoring_row(&conn, &sandbox_id);
    let meta = evacuated_stop_disk_meta();

    transition_restored_sandbox_to_stopped(
        &conn,
        &sandbox_id,
        &meta,
        pplx_space_snapshot_model::LocalArtifactId::new(),
    )
    .expect_err("a mismatch must not publish");

    assert_eq!(
        crate::service::recovery::tests::status_label(&conn, &sandbox_id).unwrap(),
        SandboxState::Restoring.as_str(),
        "the row must still be restoring, not committed to the wrong artifact"
    );
    assert_eq!(
        current_pin(&conn, &sandbox_id),
        None,
        "and it must not have been pinned"
    );
}

#[test]
fn materializing_a_stopped_sandbox_lands_stopped_with_its_pin() {
    let conn = crate::db::test_conn();
    let sandbox_id = SandboxId::new().to_string();
    insert_restoring_row(&conn, &sandbox_id);
    let meta = evacuated_stop_disk_meta();

    transition_restored_sandbox_to_stopped(
        &conn,
        &sandbox_id,
        &meta,
        meta.local_artifact_id.unwrap(),
    )
    .unwrap();

    assert_eq!(
        crate::service::recovery::tests::status_label(&conn, &sandbox_id).unwrap(),
        SandboxState::Stopped.as_str(),
    );
    assert_eq!(current_pin(&conn, &sandbox_id), meta.local_artifact_id,);
    // The pin row never shares the suspend checkpoint's path, so nothing that
    // later stamps or reaps it can reach `{id}/snapshot`.
    let row = crate::db::get_local_artifact(&conn, meta.local_artifact_id.unwrap())
        .unwrap()
        .expect("the pin names a local artifact row");
    assert_eq!(
        row.local_path,
        pplx_space_host_layout::paths::sandbox_snapshot_dir(
            &sandbox_id,
            &format!("d-stop-{}", meta.local_artifact_id.unwrap()),
        ),
    );
    assert_ne!(
        row.local_path,
        format!("{CACHE_DIR}/{sandbox_id}/snapshot"),
        "the pin must not sit on the suspend checkpoint's path"
    );
}

/// The three finalize arms, selected on one fixture.
///
/// The same staged disk sidecar reaches all three; what differs is the
/// request. A fork takes the restore-as-new arm and drops the pin, a stopped
/// target takes the evacuation arm and keeps it, and the historical
/// suspend-checkpoint arm refuses the disk outright because a checkpoint
/// restore has to carry VM memory. Driving them from one fixture is what makes
/// a mis-wired dispatch visible: pick the wrong arm and the assertion for the
/// arm you meant fails.
#[test]
fn each_finalize_arm_is_selected_by_the_request_not_by_the_artifact() {
    let conn = crate::db::test_conn();
    let sandbox_dir = tempfile::tempdir().unwrap();
    let meta = evacuated_stop_disk_meta();

    let forked = SandboxId::new().to_string();
    insert_restoring_row(&conn, &forked);
    let mut forked_meta = meta.clone();
    rebind_artifact_snapshot_identity(
        &mut forked_meta,
        &forked,
        &"user:019f8000-0000-7000-8000-000000000005".parse().unwrap(),
    )
    .unwrap();
    finalize_recovered_published_restore(
        &conn,
        &forked,
        sandbox_dir.path(),
        &forked_meta,
        true,
        CrossNodeRestoreTarget::SuspendedCheckpoint,
    )
    .expect("a fork request must still take the restore-as-new arm");
    assert_eq!(
        current_pin(&conn, &forked),
        None,
        "the fork arm must leave the staged disk unpinned"
    );

    let evacuated = SandboxId::new().to_string();
    insert_restoring_row(&conn, &evacuated);
    finalize_recovered_published_restore(
        &conn,
        &evacuated,
        sandbox_dir.path(),
        &meta,
        false,
        CrossNodeRestoreTarget::StoppedDiskArtifact {
            expected: meta.local_artifact_id.unwrap(),
        },
    )
    .expect("a stopped target must take the evacuation arm");
    assert_eq!(
        current_pin(&conn, &evacuated),
        meta.local_artifact_id,
        "the evacuation arm must keep the pin"
    );

    let checkpointed = SandboxId::new().to_string();
    insert_restoring_row(&conn, &checkpointed);
    let error = finalize_recovered_published_restore(
        &conn,
        &checkpointed,
        sandbox_dir.path(),
        &meta,
        false,
        CrossNodeRestoreTarget::SuspendedCheckpoint,
    )
    .expect_err("the checkpoint arm must not accept a disk artifact");
    assert!(
        error.to_string().contains("must identify a full artifact"),
        "unexpected checkpoint-arm refusal: {error}"
    );
    assert_eq!(
        crate::service::recovery::tests::status_label(&conn, &checkpointed).unwrap(),
        SandboxState::Restoring.as_str(),
    );
}

#[derive(Clone, Default)]
struct EventFieldCapture {
    fields: std::sync::Arc<std::sync::Mutex<Vec<(String, String)>>>,
}

impl<S> tracing_subscriber::Layer<S> for EventFieldCapture
where
    S: tracing::Subscriber,
{
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _context: tracing_subscriber::layer::Context<'_, S>,
    ) {
        let mut visitor = pplx_space_observability::test_capture::RecordingVisitor::default();
        event.record(&mut visitor);
        self.fields
            .lock()
            .expect("capture mutex poisoned")
            .extend(visitor.into_fields());
    }
}

#[test]
fn interrupted_restore_completion_log_redacts_storage_uri() {
    use tracing_subscriber::layer::SubscriberExt as _;

    let storage_uri =
        "s3://bucket/snapshot?endpoint=https%3A%2F%2Faccess%3Asecret%40storage.example";
    let capture = EventFieldCapture::default();
    let subscriber = tracing_subscriber::registry().with(capture.clone());

    tracing::subscriber::with_default(subscriber, || {
        log_interrupted_restore_completion("sandbox", storage_uri);
    });

    let expected_len = storage_uri.len().to_string();
    let fields = capture.fields.lock().expect("capture mutex poisoned");
    assert_eq!(
        fields
            .iter()
            .find(|(name, _)| name == "storage_uri_len")
            .map(|(_, value)| value.as_str()),
        Some(expected_len.as_str())
    );
    assert!(fields.iter().all(|(name, _)| name != "storage_uri"));
    assert!(fields.iter().all(|(_, value)| !value.contains("secret")));
}

#[test]
fn quarantine_recovery_requires_matching_artifact_identity_shape() {
    let artifact_id = LocalArtifactId::new();
    assert_eq!(
        validate_quarantine_recovery_artifact_identity(
            "sandbox",
            Some(artifact_id),
            Some(artifact_id),
        )
        .unwrap(),
        Some(artifact_id)
    );
    assert_eq!(
        validate_quarantine_recovery_artifact_identity("sandbox", None, None).unwrap(),
        None
    );

    validate_quarantine_recovery_artifact_identity("sandbox", Some(artifact_id), None).unwrap_err();
    validate_quarantine_recovery_artifact_identity("sandbox", None, Some(artifact_id)).unwrap_err();
    validate_quarantine_recovery_artifact_identity(
        "sandbox",
        Some(artifact_id),
        Some(LocalArtifactId::new()),
    )
    .unwrap_err();
}

#[test]
fn restore_artifact_as_new_context_requires_the_exact_snapshot_uri() {
    let snapshot_id = SnapshotId::new();
    let context =
        restore_artifact_as_new_context(snapshot_id, pplx_space_snapshot_model::ArtifactKind::Disk);
    let matching_uri = format!(
        "s3://space-test/suspend_snapshots/00/{}/{snapshot_id}?region=us-east-1",
        context.source_sandbox_id
    );
    validate_restore_artifact_as_new_context(&context, &matching_uri).unwrap();

    let mismatched_uri = format!(
        "s3://space-test/suspend_snapshots/00/{}/{}?region=us-east-1",
        context.source_sandbox_id,
        uuid::Uuid::now_v7(),
    );
    let error = validate_restore_artifact_as_new_context(&context, &mismatched_uri)
        .expect_err("mismatched URI must be rejected");
    assert!(matches!(
        error,
        crate::snapshot_restore::RestoreError::ArtifactSnapshotUriMismatch {
            expected,
            ..
        } if expected == snapshot_id
    ));

    let mismatched_source_uri = format!(
        "s3://space-test/suspend_snapshots/00/{}/{snapshot_id}?region=us-east-1",
        SandboxId::new()
    );
    let error = validate_restore_artifact_as_new_context(&context, &mismatched_source_uri)
        .expect_err("mismatched source sandbox URI must be rejected");
    assert!(matches!(
        error,
        crate::snapshot_restore::RestoreError::ArtifactSourceUriMismatch {
            expected,
            ..
        } if expected == context.source_sandbox_id
    ));
}

#[test]
fn full_artifact_restore_as_new_is_reserved_but_not_routed_through_disk_restore() {
    let (meta, _) = disk_artifact_meta();
    let context = restore_artifact_as_new_context(
        SnapshotId::new(),
        pplx_space_snapshot_model::ArtifactKind::Full,
    );
    let error = validate_artifact_restore_as_new(&meta, &context, &context.source_sandbox_id)
        .expect_err("full restore semantics are not implemented in the disk PR");
    assert!(error.to_string().contains("not implemented"));
}

#[test]
fn restore_artifact_as_new_rejects_legacy_metadata_without_owner_fields() {
    let owner = "user:019f8000-0000-7000-8000-000000000004".parse().unwrap();
    let error = rebind_artifact_snapshot_owner(None, &owner)
        .expect_err("artifact restore must not silently substitute the guest owner");
    assert!(matches!(
        error,
        crate::snapshot_restore::RestoreError::MissingSandboxOwnershipMetadata
    ));
}

#[test]
fn restore_artifact_as_new_rebind_clears_source_snapshot_identity() {
    let (mut meta, _) = disk_artifact_meta();
    let source_execution = meta.execution.clone();

    rebind_artifact_snapshot_identity(
        &mut meta,
        "019f8000-0000-7000-8000-000000000004",
        &"user:019f8000-0000-7000-8000-000000000005".parse().unwrap(),
    )
    .unwrap();

    assert_eq!(meta.sandbox_id, "019f8000-0000-7000-8000-000000000004");
    assert_eq!(meta.execution, source_execution);
    assert_eq!(meta.local_artifact_id, None);
    assert_eq!(
        meta.artifact_origin,
        Some(pplx_space_snapshot_model::ArtifactOrigin::Snapshot)
    );
    assert_eq!(meta.artifact_snapshot_name, None);
    assert_eq!(
        meta.sandbox.as_ref().map(|sandbox| sandbox.owner.as_str()),
        Some("user:019f8000-0000-7000-8000-000000000005")
    );
}

#[test]
fn restore_artifact_as_new_rebind_keeps_source_sidecar_until_artifacts_are_staged() {
    let temp = tempfile::tempdir().unwrap();
    let metadata_path = temp.path().join("snapshot.json");
    let (mut meta, _) = disk_artifact_meta();
    std::fs::write(&metadata_path, serde_json::to_vec_pretty(&meta).unwrap()).unwrap();

    rebind_artifact_snapshot_identity(
        &mut meta,
        "019f8000-0000-7000-8000-000000000004",
        &"user:019f8000-0000-7000-8000-000000000005".parse().unwrap(),
    )
    .unwrap();

    let preserved: crate::snapshot_upload::SnapshotMeta =
        serde_json::from_slice(&std::fs::read(&metadata_path).unwrap()).unwrap();
    assert_eq!(preserved.sandbox_id, "019f8000-0000-7000-8000-000000000002");

    publish_rebound_artifact_snapshot_metadata(&meta, temp.path()).unwrap();
    let published: crate::snapshot_upload::SnapshotMeta =
        serde_json::from_slice(&std::fs::read(&metadata_path).unwrap()).unwrap();
    assert_eq!(published.sandbox_id, "019f8000-0000-7000-8000-000000000004");
    assert_eq!(published.local_artifact_id, None);
}

#[test]
fn restore_artifact_as_new_accepts_only_bound_disk_artifacts() {
    let (mut meta, _) = disk_artifact_meta();
    let mut context = restore_artifact_as_new_context(
        SnapshotId::new(),
        pplx_space_snapshot_model::ArtifactKind::Disk,
    );
    context.source_sandbox_id = meta.sandbox_id.parse().unwrap();
    validate_artifact_restore_as_new(&meta, &context, &context.source_sandbox_id)
        .expect("disk artifact is accepted");
    context.volume_encryption = true;
    validate_artifact_restore_as_new(&meta, &context, &context.source_sandbox_id)
        .expect_err("a plaintext artifact must not downgrade an encrypted target");
    meta.encrypted = true;
    validate_artifact_restore_as_new(&meta, &context, &context.source_sandbox_id)
        .expect("encrypted disk matches the frozen target assignment");
    context.volume_encryption = false;
    validate_artifact_restore_as_new(&meta, &context, &context.source_sandbox_id)
        .expect_err("encrypted disk must not select a plaintext target");
    meta.encrypted = false;

    meta.artifact_kind = Some(pplx_space_snapshot_model::ArtifactKind::Full);
    let error = validate_artifact_restore_as_new(&meta, &context, &context.source_sandbox_id)
        .expect_err("full checkpoint must not enter the disk-only restore path");
    assert!(error.to_string().contains("does not match requested disk"));

    meta.artifact_kind = Some(pplx_space_snapshot_model::ArtifactKind::Disk);
    meta.artifact_origin = Some(pplx_space_snapshot_model::ArtifactOrigin::Suspend);
    let error = validate_artifact_restore_as_new(&meta, &context, &context.source_sandbox_id)
        .expect_err("suspend checkpoints are not disk-only fork artifacts");
    assert!(error.to_string().contains("snapshot or fork disk artifact"));

    meta.artifact_origin = Some(pplx_space_snapshot_model::ArtifactOrigin::Fork);
    meta.sandbox_id = SandboxId::new().to_string();
    let error = validate_artifact_restore_as_new(&meta, &context, &context.source_sandbox_id)
        .expect_err("projected fork identity must stay bound to the target");
    assert!(matches!(
        error,
        crate::snapshot_restore::RestoreError::SnapshotIdentityMismatch { .. }
    ));
}

#[test]
fn projected_fork_metadata_is_validated_against_the_target_identity() {
    let (mut meta, _) = disk_artifact_meta();
    let context = restore_artifact_as_new_context(
        SnapshotId::new(),
        pplx_space_snapshot_model::ArtifactKind::Disk,
    );
    let target_sandbox_id = SandboxId::new();
    meta.artifact_origin = Some(pplx_space_snapshot_model::ArtifactOrigin::Fork);
    meta.sandbox_id = target_sandbox_id.to_string();

    validate_artifact_restore_as_new(&meta, &context, &target_sandbox_id)
        .expect("a projected fork artifact belongs to the restore target");
}

#[test]
fn restore_artifact_as_new_projects_suspended_full_source_to_disk_only() {
    let (mut meta, _) = disk_artifact_meta();
    let source_sandbox_id: SandboxId = meta.sandbox_id.parse().unwrap();
    let target_sandbox_id = SandboxId::new();
    let mut context = restore_artifact_as_new_context(
        SnapshotId::new(),
        pplx_space_snapshot_model::ArtifactKind::Disk,
    );
    context.source_sandbox_id = source_sandbox_id;

    meta.artifact_kind = Some(pplx_space_snapshot_model::ArtifactKind::Full);
    meta.artifact_origin = Some(pplx_space_snapshot_model::ArtifactOrigin::Suspend);
    meta.size_bytes = 512 * 1024 * 1024;
    meta.rootfs_size_bytes = Some(48 * 1024 * 1024);

    validate_artifact_restore_as_new(&meta, &context, &target_sandbox_id)
        .expect("published suspended full artifact is accepted for disk-only restore-as-new");

    // Legacy suspend snapshots without explicit artifact_origin also work.
    meta.artifact_origin = None;
    validate_artifact_restore_as_new(&meta, &context, &target_sandbox_id)
        .expect("legacy suspend full artifact without origin is accepted for disk-only restore");

    // Identity mismatch is still refused.
    meta.sandbox_id = SandboxId::new().to_string();
    validate_artifact_restore_as_new(&meta, &context, &target_sandbox_id)
        .expect_err("wrong source sandbox identity must be rejected");
    meta.sandbox_id = source_sandbox_id.to_string();
    meta.artifact_origin = Some(pplx_space_snapshot_model::ArtifactOrigin::Suspend);

    // Encryption mismatch is still refused.
    context.volume_encryption = true;
    validate_artifact_restore_as_new(&meta, &context, &target_sandbox_id)
        .expect_err("plaintext suspend artifact must not satisfy encrypted target");
    meta.encrypted = true;
    validate_artifact_restore_as_new(&meta, &context, &target_sandbox_id)
        .expect("encrypted suspend artifact matches encrypted target");

    let target_owner = "user:019f8000-0000-7000-8000-000000000005".parse().unwrap();
    rebind_artifact_snapshot_identity(&mut meta, &target_sandbox_id.to_string(), &target_owner)
        .unwrap();

    assert_eq!(meta.sandbox_id, target_sandbox_id.to_string());
    assert_eq!(
        meta.artifact_kind,
        Some(pplx_space_snapshot_model::ArtifactKind::Disk)
    );
    assert_eq!(
        meta.artifact_origin,
        Some(pplx_space_snapshot_model::ArtifactOrigin::Fork)
    );
    assert_eq!(meta.size_bytes, 48 * 1024 * 1024);
    assert_eq!(meta.local_artifact_id, None);
    assert_eq!(meta.artifact_snapshot_name, None);
    assert_eq!(meta.rootfs_send_source_id, None);
    assert_eq!(meta.rootfs_encryption_source, Some(source_sandbox_id));
    assert_eq!(
        meta.sandbox.as_ref().map(|sandbox| sandbox.owner.as_str()),
        Some("user:019f8000-0000-7000-8000-000000000005")
    );
}

#[test]
fn restore_artifact_as_new_keeps_unnamed_fork_metadata_for_child_publication() {
    let (mut meta, _) = disk_artifact_meta();
    meta.artifact_origin = Some(pplx_space_snapshot_model::ArtifactOrigin::Fork);
    meta.artifact_snapshot_name = None;
    let target = "019f8000-0000-7000-8000-000000000004";

    rebind_artifact_snapshot_identity(
        &mut meta,
        target,
        &"user:019f8000-0000-7000-8000-000000000005".parse().unwrap(),
    )
    .unwrap();

    assert_eq!(
        meta.artifact_origin,
        Some(pplx_space_snapshot_model::ArtifactOrigin::Fork)
    );
    assert_eq!(meta.artifact_snapshot_name, None);
}

#[test]
fn restore_artifact_as_new_publishes_execution_metadata_for_cold_start() {
    let temp = tempfile::tempdir().unwrap();
    let (mut meta, _) = disk_artifact_meta();
    let expected_execution = meta
        .execution
        .as_ref()
        .expect("test artifact has execution metadata")
        .execution()
        .clone();

    rebind_artifact_snapshot_identity(
        &mut meta,
        "019f8000-0000-7000-8000-000000000004",
        &"user:019f8000-0000-7000-8000-000000000005".parse().unwrap(),
    )
    .unwrap();
    publish_rebound_sandbox_artifact_metadata(&meta, temp.path()).unwrap();

    let published: pplx_space_artifact_model::SandboxArtifactMetadata =
        serde_json::from_slice(&std::fs::read(temp.path().join("metadata.json")).unwrap()).unwrap();
    assert_eq!(
        published.sandbox_id.to_string(),
        "019f8000-0000-7000-8000-000000000004"
    );
    assert_eq!(published.execution, expected_execution);
}

/// A renewal closure that reports how many heartbeats it saw and can be told to
/// lose the claim or fail against SQLite.
struct RenewalStub {
    calls: std::sync::atomic::AtomicUsize,
    verdict: Result<bool, crate::db::Error>,
    fail_first: u32,
}

impl RenewalStub {
    fn new(verdict: Result<bool, crate::db::Error>) -> Self {
        Self {
            calls: std::sync::atomic::AtomicUsize::new(0),
            verdict,
            fail_first: 0,
        }
    }

    /// Fails its first `times` renewals, then reports the claim still held.
    fn failing_times(times: u32) -> Self {
        Self {
            calls: std::sync::atomic::AtomicUsize::new(0),
            verdict: Ok(true),
            fail_first: times,
        }
    }

    fn renew(&self) -> Result<bool, crate::snapshot_restore::RestoreError> {
        let call = self
            .calls
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if u32::try_from(call).unwrap_or(u32::MAX) < self.fail_first {
            return Err(
                crate::snapshot_restore::RestoreError::RenewQuarantineRecoveryClaim {
                    source: crate::db::Error::no_rows(),
                },
            );
        }
        match &self.verdict {
            Ok(renewed) => Ok(*renewed),
            Err(_) => Err(
                crate::snapshot_restore::RestoreError::RenewQuarantineRecoveryClaim {
                    source: crate::db::Error::no_rows(),
                },
            ),
        }
    }

    fn calls(&self) -> usize {
        self.calls.load(std::sync::atomic::Ordering::Relaxed)
    }
}

#[tokio::test(start_paused = true)]
async fn claimed_operation_renews_across_heartbeats_until_it_completes() {
    let sandbox_id = SandboxId::new();
    let renewal = RenewalStub::new(Ok(true));
    let provenance = drive_under_quarantine_recovery_claim(
        async {
            tokio::time::sleep(std::time::Duration::from_secs(11 * 60)).await;
            Ok(Some(()))
        },
        sandbox_id,
        std::time::Duration::from_secs(5 * 60),
        std::time::Duration::from_secs(60 * 60),
        tokio_util::sync::CancellationToken::new(),
        || renewal.renew(),
    )
    .await
    .unwrap();

    assert_eq!(provenance, Some(()));
    // The immediate first tick is consumed before the loop, so an eleven-minute
    // operation sees the five- and ten-minute renewals and nothing else.
    assert_eq!(renewal.calls(), 2);
}

#[tokio::test(start_paused = true)]
async fn claimed_operation_stops_at_the_operation_deadline() {
    let sandbox_id = SandboxId::new();
    let renewal = RenewalStub::new(Ok(true));
    let timeout = std::time::Duration::from_secs(30 * 60);
    let error = drive_under_quarantine_recovery_claim(
        async {
            std::future::pending::<()>().await;
            Ok(Some(()))
        },
        sandbox_id,
        std::time::Duration::from_secs(5 * 60),
        timeout,
        tokio_util::sync::CancellationToken::new(),
        || renewal.renew(),
    )
    .await
    .expect_err("a stalled operation must stop at its deadline");

    assert!(matches!(
        error,
        crate::snapshot_restore::RestoreError::QuarantineRecoveryTimedOut {
            sandbox_id: timed_out,
            timeout: reported,
        } if timed_out == sandbox_id && reported == timeout
    ));
}

#[tokio::test(start_paused = true)]
async fn claimed_operation_aborts_when_the_claim_is_lost() {
    let sandbox_id = SandboxId::new();
    let renewal = RenewalStub::new(Ok(false));
    let error = drive_under_quarantine_recovery_claim(
        async {
            std::future::pending::<()>().await;
            Ok(Some(()))
        },
        sandbox_id,
        std::time::Duration::from_secs(5 * 60),
        std::time::Duration::from_secs(60 * 60),
        tokio_util::sync::CancellationToken::new(),
        || renewal.renew(),
    )
    .await
    .expect_err("a lost claim must abort the operation");

    assert!(matches!(
        error,
        crate::snapshot_restore::RestoreError::QuarantineRecoveryClaimSuperseded {
            sandbox_id: superseded,
        } if superseded == sandbox_id
    ));
    assert_eq!(renewal.calls(), 1);
}

#[tokio::test(start_paused = true)]
async fn claimed_operation_propagates_a_failed_renewal_as_a_typed_error() {
    let sandbox_id = SandboxId::new();
    let renewal = RenewalStub::new(Err(crate::db::Error::no_rows()));
    let error = drive_under_quarantine_recovery_claim(
        async {
            std::future::pending::<()>().await;
            Ok(Some(()))
        },
        sandbox_id,
        std::time::Duration::from_secs(5 * 60),
        std::time::Duration::from_secs(60 * 60),
        tokio_util::sync::CancellationToken::new(),
        || renewal.renew(),
    )
    .await
    .expect_err("a failed renewal must not be reported as a lost claim");

    assert!(
        matches!(
            error,
            crate::snapshot_restore::RestoreError::RenewQuarantineRecoveryClaim { .. }
        ),
        "renewal failure must stay distinguishable from supersession, got {error:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn claimed_operation_abandons_itself_at_shutdown() {
    let sandbox_id = SandboxId::new();
    let renewal = RenewalStub::new(Ok(true));
    let shutdown = tokio_util::sync::CancellationToken::new();
    let trigger = shutdown.clone();
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_secs(90)).await;
        trigger.cancel();
    });

    let error = drive_under_quarantine_recovery_claim(
        async {
            std::future::pending::<()>().await;
            Ok(Some(()))
        },
        sandbox_id,
        std::time::Duration::from_secs(5 * 60),
        std::time::Duration::from_secs(8 * 60 * 60),
        shutdown,
        || renewal.renew(),
    )
    .await
    .expect_err("shutdown must end the operation instead of running to its deadline");

    assert!(
        matches!(
            error,
            crate::snapshot_restore::RestoreError::QuarantineRecoveryAbandonedAtShutdown {
                sandbox_id: abandoned,
            } if abandoned == sandbox_id
        ),
        "expected an abandoned-at-shutdown verdict, got {error:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn claimed_operation_survives_transient_renewal_failures() {
    let sandbox_id = SandboxId::new();
    // Fails the first renewal, then succeeds. A multi-hour transfer must not be
    // thrown away for a transient SQLITE_BUSY on a shared database.
    //
    // One, not two: the budget is two consecutive failures, and at a 300s
    // heartbeat two of them is a 600s outage rather than a blip. Aborting there
    // is deliberate — it keeps the abort a full heartbeat inside the 900s lease,
    // so the operation can never continue with no lease at all.
    let renewal = RenewalStub::failing_times(1);
    let provenance = drive_under_quarantine_recovery_claim(
        async {
            tokio::time::sleep(std::time::Duration::from_secs(21 * 60)).await;
            Ok(Some(()))
        },
        sandbox_id,
        std::time::Duration::from_secs(5 * 60),
        std::time::Duration::from_secs(8 * 60 * 60),
        tokio_util::sync::CancellationToken::new(),
        || renewal.renew(),
    )
    .await
    .expect("transient renewal failures must not abort the operation");

    assert_eq!(provenance, Some(()));
    assert!(renewal.calls() >= 3, "expected renewals to be retried");
}

#[tokio::test(start_paused = true)]
async fn claimed_operation_gives_up_after_repeated_renewal_failures() {
    let sandbox_id = SandboxId::new();
    let renewal = RenewalStub::failing_times(u32::MAX);
    let error = drive_under_quarantine_recovery_claim(
        async {
            std::future::pending::<()>().await;
            Ok(Some(()))
        },
        sandbox_id,
        std::time::Duration::from_secs(5 * 60),
        std::time::Duration::from_secs(8 * 60 * 60),
        tokio_util::sync::CancellationToken::new(),
        || renewal.renew(),
    )
    .await
    .expect_err("a database that never answers must eventually end the operation");

    assert!(
        matches!(
            error,
            crate::snapshot_restore::RestoreError::RenewQuarantineRecoveryClaim { .. }
        ),
        "the underlying renewal error must be preserved, got {error:?}"
    );
    assert_eq!(
        renewal.calls(),
        QUARANTINE_RECOVERY_RENEWAL_FAILURES_BEFORE_ABORT as usize
    );
}

/// The episode's claim lease and retry backoff lapse, and the next pass claims
/// it, minting a fresh claim token.
fn reclaim_after_lease_lapses(conn: &crate::db::Connection, sandbox_id: SandboxId) {
    crate::db::test_fixtures::aged::quarantine_claim_and_backoff_lapsed_at_epoch(conn, sandbox_id);
    let candidate = crate::db::scan_quarantine_recovery_candidates(conn)
        .unwrap()
        .candidates
        .into_iter()
        .find(|candidate| candidate.sandbox_id == sandbox_id)
        .expect("the lapsed episode should be admissible again");
    crate::db::claim_quarantine_recovery_candidate(
        conn,
        &candidate,
        crate::db::PlanRejectionRunEffect::Leaves,
    )
    .unwrap()
    .expect("the next pass should claim the lapsed episode");
}

/// A superseded claim must leave no adopted sandbox row behind.
///
/// The adoption used to insert the orphan's sandbox row through a function that
/// opened and committed a transaction of its own, and only then run the
/// generation CAS. A task whose lease had lapsed and been re-claimed by another
/// pass would therefore materialize a `restoring` row for an episode it no
/// longer owned, fail the CAS, and leave that row behind. Both writes are now one
/// transaction, so the refusal rolls the insert back with it.
///
/// The adopted id differs from the episode's here, which keeps this on the plain
/// insert branch. Adoption of an existing synthetic-orphan row has its own
/// preconditions and is not covered by this test.
#[test]
fn a_superseded_recovery_claim_leaves_no_adopted_row() {
    let conn = crate::db::test_conn();
    let reason_code =
        pplx_space_sandbox_model::SandboxQuarantineReasonCode::OrphanedSandboxRowMissing;
    let sandbox_id =
        crate::db::test_fixtures::setup_quarantine_recovery_episode(&conn, reason_code);
    let candidate = crate::db::scan_quarantine_recovery_candidates(&conn)
        .unwrap()
        .candidates
        .into_iter()
        .find(|candidate| candidate.sandbox_id == sandbox_id)
        .expect("the seeded episode should be admissible");
    let stale = crate::db::claim_quarantine_recovery_candidate(
        &conn,
        &candidate,
        crate::db::PlanRejectionRunEffect::Leaves,
    )
    .unwrap()
    .expect("the first claim should succeed");

    // Supersede it the way production does: the lease lapses and the next pass
    // takes the episode, minting a fresh claim token.
    reclaim_after_lease_lapses(&conn, sandbox_id);

    let orphan_id = SandboxId::new();
    let (mut meta, _) = disk_artifact_meta();
    meta.sandbox_id = orphan_id.to_string();
    let restore_source = pplx_space_artifact_model::ExactStorageUri::parse(
        "s3://bucket/snapshots/orphan/vmstate?region=us-east-1",
    )
    .expect("the fixture URI should parse");
    let plan = crate::snapshot_restore::QuarantineRecoveryPlan {
        recovery_id: pplx_space_sandbox_model::SandboxCleanupEpisodeId::new(),
        snapshot_id: SnapshotId::new(),
        storage_uri: "s3://bucket/snapshots/orphan/vmstate?region=us-east-1".to_string(),
        local_artifact_id: None,
        execution_generation: pplx_space_sandbox_model::ExecutionGeneration::new(7).unwrap(),
        reason_code,
    };
    let recovery = super::QuarantineRecoveryContext {
        plan: &plan,
        claim: &stale,
    };

    let outcome = super::adopt_restoring_row_under_recovery_claim(
        &conn,
        orphan_id,
        &orphan_id.to_string(),
        super::RestoringRowInput::new(&meta, &restore_source, None, None),
        Some(&recovery),
        false,
    );
    assert!(
        matches!(
            outcome,
            Err(crate::snapshot_restore::RestoreError::QuarantineRecoveryClaimSuperseded { .. })
        ),
        "a stale claim must be refused, got {outcome:?}"
    );
    let adopted = crate::db::read::sandbox_view(&conn, &orphan_id.to_string())
        .exists()
        .unwrap();
    assert!(
        !adopted,
        "the refused CAS must roll the adoption back; before this was one \
         transaction the row committed on its own and outlived the failure"
    );
}

/// The committing path of the same helper, which is what proves the transaction
/// is usable rather than merely present.
///
/// The row insert underneath used to open a transaction of its own. Nesting that
/// inside the claim transaction fails on the committing path and on no other, so
/// a refusal-only test would have passed over an adoption that could never
/// succeed.
#[test]
fn an_adoption_inside_the_claim_transaction_commits_the_row() {
    let conn = crate::db::test_conn();
    let orphan_id = SandboxId::new();
    let (mut meta, _) = disk_artifact_meta();
    meta.sandbox_id = orphan_id.to_string();
    let restore_source = pplx_space_artifact_model::ExactStorageUri::parse(
        "s3://bucket/snapshots/orphan/vmstate?region=us-east-1",
    )
    .expect("the fixture URI should parse");

    // No recovery context: this is the insert-and-commit half, isolated from the
    // claim CAS so a nested transaction would surface as a failure here.
    super::adopt_restoring_row_under_recovery_claim(
        &conn,
        orphan_id,
        &orphan_id.to_string(),
        super::RestoringRowInput::new(&meta, &restore_source, None, None),
        None,
        false,
    )
    .expect("the adoption should commit inside the claim transaction");

    let state: String =
        crate::service::recovery::tests::status_label(&conn, &orphan_id.to_string())
            .expect("the adopted row should exist after the commit");
    assert_eq!(state, "restoring");
}

/// The ordinary cross-node retry must not take the node database's write lock.
///
/// With `retrying_interrupted_restore` and no recovery context the call writes
/// nothing — no insert, no CAS — so all it needs is an identity comparison.
/// Wrapping it in `BEGIN IMMEDIATE` took the write lock and committed empty,
/// which serializes every ordinary retry behind a no-op.
///
/// The oracle is a second connection holding the write lock: the no-write path
/// has to succeed anyway, and would fail with `SQLITE_BUSY` if it still asked
/// for a transaction.
#[test]
fn an_ordinary_cross_node_retry_takes_no_write_lock() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sbxmgr.db");
    crate::db::create_test_schema_on_disk(&path);
    let conn = crate::db::Connection::open_at(&path).unwrap();
    conn.busy_timeout(std::time::Duration::ZERO).unwrap();

    let blocker = crate::db::Connection::open_at(&path).unwrap();
    blocker.busy_timeout(std::time::Duration::ZERO).unwrap();
    blocker.execute_batch("BEGIN EXCLUSIVE").unwrap();

    let sandbox_id = SandboxId::new();
    let (mut meta, _) = disk_artifact_meta();
    meta.sandbox_id = sandbox_id.to_string();
    let restore_source = pplx_space_artifact_model::ExactStorageUri::parse(
        "s3://bucket/snapshots/orphan/vmstate?region=us-east-1",
    )
    .expect("the fixture URI should parse");

    super::adopt_restoring_row_under_recovery_claim(
        &conn,
        sandbox_id,
        &sandbox_id.to_string(),
        super::RestoringRowInput::new(&meta, &restore_source, None, None),
        None,
        true,
    )
    .expect("a retry that writes nothing must not need the write lock");

    blocker.execute_batch("ROLLBACK").unwrap();
}

/// A sandbox that left an activatable state after the claim must be refused
/// before the adoption rewrites it back.
///
/// The state is read before the upsert, so a sandbox that is no longer
/// quarantined or restoring is refused as a superseded claim rather than
/// failing in the upsert. The row leaves in two ways after the recovery claim
/// was taken: the eviction sweep claims the quarantined row for deletion, or
/// it is `failed`, a lifecycle the initial public release wrote.
#[test]
fn a_sandbox_that_left_an_activatable_state_is_refused_before_adoption() {
    for left in ["deleting", "failed"] {
        let conn = crate::db::test_conn();
        let reason_code =
            pplx_space_sandbox_model::SandboxQuarantineReasonCode::OrphanedSandboxRowMissing;
        let sandbox_id =
            crate::db::test_fixtures::setup_quarantine_recovery_episode(&conn, reason_code);
        let candidate = crate::db::scan_quarantine_recovery_candidates(&conn)
            .unwrap()
            .candidates
            .into_iter()
            .find(|candidate| candidate.sandbox_id == sandbox_id)
            .expect("the seeded episode should be admissible");
        let claim = crate::db::claim_quarantine_recovery_candidate(
            &conn,
            &candidate,
            crate::db::PlanRejectionRunEffect::Leaves,
        )
        .unwrap()
        .expect("claiming a fresh episode should succeed");

        if left == "deleting" {
            // The eviction sweep claims the quarantined row for deletion.
            let observed = crate::db::read::sandbox(&conn, &sandbox_id.to_string())
                .unwrap()
                .unwrap();
            let evicted = crate::db::claim_quarantined_sandbox_for_eviction(
                &conn,
                &sandbox_id.to_string(),
                &observed.updated_at,
            )
            .unwrap();
            let crate::db::QuarantinedEvictionClaim::Claimed = evicted else {
                panic!("the eviction sweep must claim the quarantined row: {evicted:?}");
            };
        } else {
            // The row is `failed`, which the initial public release wrote and
            // the lifecycle validators still admit; no current writer does.
            let failed = crate::db::test_fixtures::other_release::failed_lifecycle(
                &conn,
                &sandbox_id.to_string(),
            );
            assert_eq!(failed, 1, "the seed must write the row");
        }

        let (mut meta, _) = disk_artifact_meta();
        meta.sandbox_id = sandbox_id.to_string();
        let restore_source = pplx_space_artifact_model::ExactStorageUri::parse(
            "s3://bucket/snapshots/orphan/vmstate?region=us-east-1",
        )
        .expect("the fixture URI should parse");
        let plan = crate::snapshot_restore::QuarantineRecoveryPlan {
            recovery_id: pplx_space_sandbox_model::SandboxCleanupEpisodeId::new(),
            snapshot_id: SnapshotId::new(),
            storage_uri: "s3://bucket/snapshots/orphan/vmstate?region=us-east-1".to_string(),
            local_artifact_id: None,
            execution_generation: pplx_space_sandbox_model::ExecutionGeneration::new(7).unwrap(),
            reason_code,
        };
        let recovery = super::QuarantineRecoveryContext {
            plan: &plan,
            claim: &claim,
        };

        let outcome = super::adopt_restoring_row_under_recovery_claim(
            &conn,
            sandbox_id,
            &sandbox_id.to_string(),
            super::RestoringRowInput::new(&meta, &restore_source, None, None),
            Some(&recovery),
            false,
        );
        assert!(
            matches!(
                outcome,
                Err(
                    crate::snapshot_restore::RestoreError::QuarantineRecoveryClaimSuperseded { .. }
                )
            ),
            "a non-activatable sandbox must be refused, got {outcome:?}"
        );
        let state: String =
            crate::service::recovery::tests::status_label(&conn, &sandbox_id.to_string()).unwrap();
        assert_eq!(
            state, left,
            "and the refusal must happen before anything rewrites the state back to \
             restoring, which is what made the CAS's own conjunct self-satisfying"
        );
    }
}

/// The renewal budget must abort before the lease can lapse, whatever the
/// constants are set to.
///
/// The existing count assertion computes its expectation from the constant, so it
/// holds for any value — reverting the budget to 3 broke nothing. This asserts the
/// property the choice was made for, directly against the three constants: the
/// deciding strike lands at `budget × heartbeat`, the first tick is consumed at
/// t=0, and that has to leave at least one heartbeat of lease.
#[test]
fn the_renewal_budget_aborts_a_full_heartbeat_inside_the_lease() {
    let heartbeat = QUARANTINE_RECOVERY_CLAIM_HEARTBEAT.as_secs();
    let lease = crate::db::QUARANTINE_RECOVERY_CLAIM_LEASE.as_secs();
    let budget = u64::from(QUARANTINE_RECOVERY_RENEWAL_FAILURES_BEFORE_ABORT);
    let abort_at = budget * heartbeat;
    assert!(
        abort_at + heartbeat <= lease,
        "the deciding renewal strike lands at {abort_at}s (budget {budget} × \
         heartbeat {heartbeat}s) and must leave at least one heartbeat of the \
         {lease}s lease. Otherwise a late tick — the interval is Delay-behaved and \
         renewal is a blocking write on a shared mutex — decides after expiry, and \
         the operation keeps running with no lease at all, which is the overlap the \
         Ok(false) arm refuses to allow for even one heartbeat."
    );
}

/// An orphan episode a recovery pass claimed and adopted, as the orphan restore
/// does before it stages: the synthetic row orphan materialization quarantined,
/// claimed, and rewritten to `restoring` under the claim.
fn adopt_orphan_under_fresh_claim(
    conn: &crate::db::Connection,
) -> (SandboxId, crate::db::ClaimedQuarantineRecoveryCandidate) {
    use crate::db::test_fixtures::state_write_fixtures::{
        as_synthetic_orphan, with_sandbox_params,
    };
    let reason_code =
        pplx_space_sandbox_model::SandboxQuarantineReasonCode::OrphanedSandboxRowMissing;
    let sandbox_id = SandboxId::new();
    let id = sandbox_id.to_string();
    with_sandbox_params(
        &id,
        SandboxState::Quarantined,
        as_synthetic_orphan,
        |params| {
            crate::db::insert_quarantined_sandbox_in_transaction(
                conn,
                params,
                pplx_space_sandbox_model::SandboxQuarantineSource::SbxManager,
                reason_code,
                "sandbox cache exists without an sbx-manager metadata row",
                pplx_space_sandbox_model::SandboxQuarantineNextAction::RequiresOperatorAttention,
            )
        },
    )
    .unwrap();
    let candidate = crate::db::scan_quarantine_recovery_candidates(conn)
        .unwrap()
        .candidates
        .into_iter()
        .find(|candidate| candidate.sandbox_id == sandbox_id)
        .expect("the orphan episode should be admissible");
    let claimed = crate::db::claim_quarantine_recovery_candidate(
        conn,
        &candidate,
        crate::db::PlanRejectionRunEffect::Leaves,
    )
    .unwrap()
    .expect("claiming a fresh episode should succeed");
    let (mut meta, _) = disk_artifact_meta();
    meta.sandbox_id = id.clone();
    let restore_source = pplx_space_artifact_model::ExactStorageUri::parse(
        "s3://bucket/snapshots/orphan/vmstate?region=us-east-1",
    )
    .expect("the fixture URI should parse");
    let plan = orphan_plan(reason_code);
    super::adopt_restoring_row_under_recovery_claim(
        conn,
        sandbox_id,
        &id,
        super::RestoringRowInput::new(&meta, &restore_source, None, None),
        Some(&super::QuarantineRecoveryContext {
            plan: &plan,
            claim: &claimed,
        }),
        false,
    )
    .expect("the claim should adopt the orphan's row");
    (sandbox_id, claimed)
}

/// A staging failure recorded under a superseded claim must not land.
///
/// Every caller of this helper runs after a transfer that can outlive the claim that
/// authorized it. The state guard alone does not protect the row, because a new owner
/// that reclaimed the episode has put it back in `restoring` — which is exactly the
/// state the unfenced statement matches on.
#[test]
fn a_superseded_claim_cannot_persist_a_canonical_publication_failure() {
    let conn = crate::db::test_conn();
    let (sandbox_id, claimed) = adopt_orphan_under_fresh_claim(&conn);

    // Control: the live claim can record its own failure, so the refusal below is the
    // fence and not a statement that never matches.
    persist_cross_node_staging_failure(
        &conn,
        sandbox_id,
        "canonical-root publication",
        &crate::snapshot_restore::RestoreError::CanonicalRootConflict { sandbox_id },
        Some(&claimed),
    )
    .unwrap();
    let owned: Option<String> = crate::db::read::sandbox(&conn, &sandbox_id.to_string())
        .unwrap()
        .unwrap()
        .failure_reason;
    assert!(owned.is_some(), "a live claim must record its own failure");

    // The episode moves to another claimant while the transfer is still running.
    reclaim_after_lease_lapses(&conn, sandbox_id);
    // A different stage, so the two writes are distinguishable. With the same stage the
    // text is byte-identical and the comparison below cannot tell a write that was
    // refused from a write that landed and was then reported as refused — which is what
    // a write-then-check implementation would do, and is the defect this fences.
    let error = persist_cross_node_staging_failure(
        &conn,
        sandbox_id,
        "artifact staging",
        &crate::snapshot_restore::RestoreError::CanonicalRootConflict { sandbox_id },
        Some(&claimed),
    )
    .expect_err("a superseded claim must not be able to record a failure");
    assert!(
        matches!(
            error,
            crate::snapshot_restore::RestoreError::RestorePhaseTransitionLost { .. }
        ),
        "the refusal must be reported as a lost transition, not as success: {error}"
    );
    let after: Option<String> = crate::db::read::sandbox(&conn, &sandbox_id.to_string())
        .unwrap()
        .unwrap()
        .failure_reason;
    assert_eq!(
        after, owned,
        "the superseded write must leave the reason the owning claim wrote"
    );
}

/// Every staging-failure write in this file has to be able to fence, and every caller
/// that holds a claim has to pass it.
///
/// The fenced variant was introduced for one of the two call sites and the other kept
/// the unfenced one — same function, same post-transfer window, one protected and one
/// not. Two invariants keep that from returning: the unfenced statement has exactly one
/// use, inside the helper's `None` arm, and no caller inside a function that has
/// `recovery` in scope passes a literal `None` for the claim. The second is the one
/// that matters now: after the refactor a new site cannot reach the unfenced statement
/// directly, but it can still hardcode `None` and be exactly as wrong.
#[test]
fn the_only_unfenced_staging_failure_write_is_the_no_claim_arm() {
    let source = include_str!("../recovery_cross_node.rs");
    let lines: Vec<&str> = source.lines().collect();
    let mut unfenced = Vec::new();
    for (index, line) in lines.iter().enumerate() {
        if !line.contains("mark_cross_node_restore_staging_failed(") {
            continue;
        }
        // The `None =>` arm selecting it is on the call's own line, or the line above
        // it when rustfmt has split the arm.
        let selected_by_no_claim = line.trim_start().starts_with("None =>")
            || (index > 0 && lines[index - 1].trim_start().starts_with("None =>"));
        if !selected_by_no_claim {
            unfenced.push(format!(
                "recovery_cross_node.rs:{}: {}",
                index + 1,
                line.trim()
            ));
        }
    }
    assert!(
        unfenced.is_empty(),
        "these use the unfenced staging-failure write outside the no-claim arm, so a \
         claim that moved during the transfer can still stamp a failure on the row its \
         new owner is restoring:\n{}",
        unfenced.join("\n")
    );

    // A call that hardcodes `None` inside a function that has a claim available is the
    // same defect reached without touching the unfenced statement at all.
    let mut claimless = Vec::new();
    let mut recovery_in_scope = false;
    for (index, line) in lines.iter().enumerate() {
        if let Some(name) = line
            .strip_prefix("    async fn ")
            .or(line.strip_prefix("    fn "))
        {
            let _ = name;
            recovery_in_scope = false;
        }
        if line.contains("recovery: Option<") || line.contains("recovery.map(|context|") {
            recovery_in_scope = true;
        }
        if !line.contains("persist_cross_node_staging_failure(") || line.starts_with("fn ") {
            continue;
        }
        // The claim is the last argument, within a few lines of the call.
        let passes_none = lines[index..(index + 8).min(lines.len())]
            .iter()
            .any(|argument| argument.trim() == "None,");
        if passes_none && recovery_in_scope {
            claimless.push(format!(
                "recovery_cross_node.rs:{}: passes None for the claim",
                index + 1
            ));
        }
    }
    assert!(
        claimless.is_empty(),
        "these call the staging-failure helper with no claim from a function that has \
         one, so the write is unfenced in exactly the window the fence exists for:\n{}",
        claimless.join("\n")
    );
}

// ---------------------------------------------------------------------------
// `run_cross_node_restore` refusal arms.
//
// Every case below is refused before the restore reads node paths or connects to
// volume-manager, node-manager or cluster-api. Each asserts the caller-visible
// outcome and what the refusal left in `sandboxes` and
// `sandbox_restore_transfer_scopes`. The fixtures also make the regression each
// test guards against stop at a database refusal, a live-runtime refusal or the
// staging-path string compare, so a broken guard fails the test without reaching
// the host either.
// ---------------------------------------------------------------------------

fn attempt(sequence: u8) -> pplx_space_sandbox_model::SandboxActivationAttemptId {
    pplx_space_sandbox_model::SandboxActivationAttemptId::from_uuid(
        uuid::Uuid::parse_str(&format!("019c0000-0000-7000-8000-0000000000{sequence:02x}"))
            .unwrap(),
    )
}

fn generation(value: i64) -> pplx_space_sandbox_model::ExecutionGeneration {
    pplx_space_sandbox_model::ExecutionGeneration::new(value).unwrap()
}

fn first_materialization(service: &SandboxManagerService, id: &str) -> WriteAdmission {
    service
        .write_gate
        .admit(id, UnlockedWriter::FirstMaterialization)
        .unwrap()
}

/// A staging path that `remote_restore_metadata_staging_dir` never produces, so
/// scope cleanup refuses it before any volume-manager or node-manager call.
pub(in crate::service) const UNOWNED_STAGING_DIR: &str =
    "/space/cache/restore-staging/not-owned-by-this-scope";

/// Persist the row an interrupted remote restore leaves behind: `restoring`,
/// remote origin, metadata staging, no runtime fields and no artifact.
fn insert_interrupted_remote_restore(conn: &crate::db::Connection) -> (String, ExactStorageUri) {
    let sandbox_id = SandboxId::new().to_string();
    let (mut meta, _) = disk_artifact_meta();
    meta.sandbox_id = sandbox_id.clone();
    meta.local_artifact_id = None;
    meta.artifact_kind = None;
    meta.artifact_origin = None;
    meta.artifact_snapshot_name = None;
    let source = ExactStorageUri::parse(&format!(
        "s3://snapshots/suspend/{sandbox_id}/attempt-1?region=us-east-1"
    ))
    .unwrap();
    super::insert_restoring_sandbox_row_from_snapshot(conn, &sandbox_id, &meta, &source, None)
        .unwrap();
    let row = crate::db::get_sandbox(conn, &sandbox_id).unwrap().unwrap();
    assert!(
        crate::db::sandbox_is_retryable_interrupted_restore(&row),
        "fixture must be a retryable interrupted restore"
    );
    (sandbox_id, source)
}

/// Model the point after all pulls and receive have returned, before
/// sandbox-manager seals and publishes the private root.
pub(in crate::service) fn reconstructed_checkpoint(
    conn: &crate::db::Connection,
    root: &std::path::Path,
) -> (String, crate::service::restore_preparation::Preparation) {
    let (meta, _, prepared) = received_checkpoint(conn, root, Checkpoint::Current);
    (meta.sandbox_id, prepared)
}

pub(in crate::service) const RESTORE_ROUTE: &str = "019f8000-0000-7000-8000-000000000007";

pub(in crate::service) enum Checkpoint {
    Current,
    VersionOne,
    WithoutArtifactId,
}

pub(in crate::service) fn received_checkpoint(
    conn: &crate::db::Connection,
    root: &std::path::Path,
    shape: Checkpoint,
) -> (
    crate::snapshot_upload::SnapshotMeta,
    pplx_space_sandbox_model::SpaceApiRouteIdentity,
    crate::service::restore_preparation::Preparation,
) {
    use pplx_space_snapshot_model::{ArtifactKind, ArtifactOrigin, TransferScopeId};

    let sandbox_id = SandboxId::new();
    let id = sandbox_id.to_string();
    let uri = ExactStorageUri::parse(&format!(
        "s3://snapshots/suspend/{id}/{}?region=us-east-1",
        SnapshotId::new()
    ))
    .unwrap();
    let (mut meta, _) = disk_artifact_meta();
    meta.sandbox_id = id.clone();
    meta.artifact_kind = Some(ArtifactKind::Full);
    meta.artifact_origin = Some(ArtifactOrigin::Suspend);
    meta.artifact_snapshot_name = None;
    meta.rootfs_diff_format =
        Some(crate::snapshot_upload::ROOTFS_DIFF_FORMAT_BTRFS_SEND_V1.to_owned());
    meta.source.content_hash = Some(format!("sha256:{}", "ab".repeat(32)));
    let artifact = meta.local_artifact_id.unwrap();
    match shape {
        Checkpoint::Current => {}
        Checkpoint::VersionOne => {
            meta.version = 1;
            meta.execution = None;
        }
        Checkpoint::WithoutArtifactId => meta.local_artifact_id = None,
    }
    super::insert_restoring_sandbox_row_from_snapshot(conn, &id, &meta, &uri, None).unwrap();
    assert!(crate::db::record_remote_restore_artifact_staging(conn, &id).unwrap());
    let row = crate::db::get_sandbox(conn, &id).unwrap().unwrap();
    let route = restore_route(sandbox_id);
    let claim =
        crate::db::route_activation_claims::OpenRouteActivationClaim::for_cluster_fenced_identity(
            &route,
            crate::auto_lifecycle_delete_receipts::RouteIdentityProvenance::ClusterFenced,
        )
        .unwrap();
    let prepared = crate::service::restore_preparation::Preparation::new(
        sandbox_id,
        TransferScopeId::new(),
        &claim,
        row.node_execution_id.unwrap(),
        uri,
        artifact,
    );
    assert!(
        crate::db::insert_restore_transfer_scope(
            conn,
            &id,
            prepared.scope.transfer_scope_id,
            route.execution_generation,
            route.activation_attempt_id,
            &prepared.scope.staging_dir
        )
        .unwrap()
    );
    write_received(root, &prepared.source, &meta);
    (meta, route, prepared)
}

pub(in crate::service) fn restore_route(
    sandbox_id: SandboxId,
) -> pplx_space_sandbox_model::SpaceApiRouteIdentity {
    pplx_space_sandbox_model::SpaceApiRouteIdentity {
        sandbox_id: Some(sandbox_id),
        route_generation: Some(pplx_space_sandbox_model::RouteGeneration::new(3).unwrap()),
        execution_generation: Some(generation(3)),
        current_node_id: Some(crate::service::test_options::test_node_id()),
        substrate_kind: Some(pplx_space_node_model::NodeManagedBy::Kubernetes),
        activation_attempt_id: Some(RESTORE_ROUTE.parse().unwrap()),
        pod_uid: Some("restore-pod".parse().unwrap()),
    }
}

pub(in crate::service) fn write_received(
    root: &std::path::Path,
    uri: &ExactStorageUri,
    meta: &crate::snapshot_upload::SnapshotMeta,
) {
    use pplx_space_artifact_model::SnapshotArtifact;
    let sandbox_id = meta.sandbox_id.parse().unwrap();
    let config = crate::snapshot_upload::SnapshotUploadConfig::from_uri(uri.as_wire()).unwrap();
    let snapshot = root.join("snapshot");
    std::fs::create_dir_all(&snapshot).unwrap();
    std::fs::create_dir_all(root.join("instance")).unwrap();
    std::fs::write(root.join("instance/rootfs.ext4"), b"disk").unwrap();
    for (name, kind, bytes) in [
        (
            "snapshot.json",
            SnapshotArtifact::Metadata,
            serde_json::to_vec(&meta).unwrap(),
        ),
        ("vmstate", SnapshotArtifact::VmState, b"state".to_vec()),
        (
            "memory",
            SnapshotArtifact::Memory,
            meta.local_artifact_id
                .map_or_else(|| b"memory".to_vec(), |id| id.to_string().into_bytes()),
        ),
        (
            "rootfs.btrfs-send",
            SnapshotArtifact::RootfsBtrfsSend,
            b"stream".to_vec(),
        ),
    ] {
        let path = snapshot.join(name);
        std::fs::write(&path, bytes).unwrap();
        crate::snapshot_restore::tests::write_test_replica_provenance(
            &path, sandbox_id, &config, kind,
        );
    }
}

#[test]
fn prepared_restore_survives_publication_crashes_but_not_a_writer_or_a_new_owner() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("sandbox.sqlite");
    crate::db::create_test_schema_on_disk(&path);
    let open = || crate::db::Connection::open_at(&path).unwrap();
    let staging = temp.path().join("staging");
    let (id, prepared) = reconstructed_checkpoint(&open(), &staging);
    let root = temp.path().join(&id);
    assert!(
        !prepared.matches(&staging),
        "files without completion are partial"
    );
    prepared
        .check_owner(&open(), SandboxState::Restoring)
        .unwrap();
    prepared.seal(&staging, || Ok(())).unwrap();
    std::fs::remove_file(staging.join("snapshot/rootfs.btrfs-send")).unwrap();
    assert!(
        prepared.matches(&staging),
        "a discarded receive input is not a dependency"
    );
    crate::snapshot_restore::publish_staged_root(&staging, &root).unwrap();
    assert!(prepared.matches(&root));
    prepared
        .publish(&open(), &root, CrossNodeRestoreTarget::SuspendedCheckpoint)
        .unwrap();
    prepared
        .check_owner(&open(), SandboxState::Suspended)
        .unwrap();
    let mut other = prepared.clone();
    other.source = ExactStorageUri::parse(&format!(
        "s3://snapshots/suspend/{id}/{}?region=us-east-1",
        SnapshotId::new()
    ))
    .unwrap();
    assert!(!other.matches(&root));
    let mut successor = prepared.clone();
    successor.scope.execution_generation =
        Some(pplx_space_sandbox_model::ExecutionGeneration::new(4).unwrap());
    assert!(successor.consume(&open()).is_err());
    successor.scope.execution_generation = prepared.scope.execution_generation;
    successor.scope.activation_attempt_id =
        Some(pplx_space_sandbox_model::SandboxActivationAttemptId::new());
    assert!(successor.consume(&open()).is_err());
    let disk = root.join("instance/rootfs.ext4");
    std::fs::write(disk, b"other").unwrap();
    assert!(
        !prepared.matches(&root),
        "a concurrent writer invalidates completion"
    );
    crate::db::mark_cleanup_required(
        &open(),
        &id,
        false,
        crate::db::CleanupCompletion::DeleteRow,
        "delete",
    )
    .unwrap();
    assert!(prepared.consume(&open()).is_err());
    assert_eq!(
        crate::db::restore_transfer_scope(&open(), &id).unwrap(),
        Some(prepared.scope)
    );
}

#[test]
fn prepared_restore_consumption_precedes_guest_writes_and_survives_restart() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("sandbox.sqlite");
    crate::db::create_test_schema_on_disk(&path);
    let conn = crate::db::Connection::open_at(&path).unwrap();
    let root = temp.path().join("prepared");
    let (_, prepared) = reconstructed_checkpoint(&conn, &root);
    prepared.seal(&root, || Ok(())).unwrap();
    prepared
        .publish(&conn, &root, CrossNodeRestoreTarget::SuspendedCheckpoint)
        .unwrap();
    prepared.consume(&conn).unwrap();
    drop(conn);
    let reopened = crate::db::Connection::open_at(&path).unwrap();
    assert!(prepared.matches(&root));
    assert!(
        prepared.consume(&reopened).is_err(),
        "even unchanged files cannot be launched twice"
    );
}

fn transfer_scope(
    service: &SandboxManagerService,
    sandbox_id: &str,
) -> Option<crate::db::RestoreTransferScopeRow> {
    crate::db::restore_transfer_scope(&service.db.lock().unwrap(), sandbox_id).unwrap()
}

/// Every persisted column of every `sandboxes` row, so "untouched" means the
/// whole row and not only the fields a test thought to name.
fn sandbox_columns(conn: &crate::db::Connection) -> Option<Vec<String>> {
    crate::db::test_fixtures::database_rows(conn).remove("sandboxes")
}

/// A launched runtime's fields, as an activation records them once its VM
/// runs.
fn record_runtime_fields(conn: &crate::db::Connection, sandbox_id: &str) {
    crate::db::update_runtime_fields(
        conn,
        sandbox_id.parse().unwrap(),
        crate::db::RuntimeFields {
            uid: 10_000,
            slot: 0,
            guest_cid: 3,
            pid: 4242,
            spaced_host_pid: None,
            netgtw_pid: 4244,
            vsock_uds_path: "vsock.sock",
            api_socket_path: "api.sock",
            spaced_endpoint_proof: None,
            space_api_route_identity: Default::default(),
            route_identity_provenance:
                crate::auto_lifecycle_delete_receipts::RouteIdentityProvenance::Unfenced,
        },
    )
    .unwrap();
}

fn restore_error(
    result: Result<Option<CrossNodeRestoreProvenance>, crate::snapshot_restore::RestoreError>,
) -> crate::snapshot_restore::RestoreError {
    match result {
        Err(error) => error,
        Ok(provenance) => panic!(
            "expected a refusal, got Ok({:?})",
            provenance.map(|provenance| provenance.storage_uri)
        ),
    }
}

#[tokio::test]
async fn cross_node_restore_rejects_malformed_identity_and_source_before_any_write() {
    let service = service_with_runtime_probe(crate::db::test_conn(), false);
    let valid_id = SandboxId::new().to_string();

    let error = restore_error(
        service
            .run_cross_node_restore(CrossNodeRestoreRequest {
                preparation_claim: None,
                sandbox_id: "not-a-sandbox-id",
                storage_uri: Some("s3://snapshots/suspend/x?region=us-east-1"),
                execution_generation: None,
                activation_attempt_id: None,
                first_materialization: None,
                recovery: None,
                restore_artifact_as_new: None,
                target: CrossNodeRestoreTarget::SuspendedCheckpoint,
                staging_admission: CrossNodeRestoreStagingAdmission::Foreground,
            })
            .await,
    );
    assert!(
        matches!(
            &error,
            crate::snapshot_restore::RestoreError::InvalidSandboxId { value, .. }
                if value == "not-a-sandbox-id"
        ),
        "got {error:?}"
    );
    assert!(transfer_scope(&service, "not-a-sandbox-id").is_none());

    let error = restore_error(
        service
            .run_cross_node_restore(CrossNodeRestoreRequest {
                preparation_claim: None,
                sandbox_id: &valid_id,
                storage_uri: Some("not a storage uri"),
                execution_generation: None,
                activation_attempt_id: None,
                first_materialization: Some(&first_materialization(&service, &valid_id)),
                recovery: None,
                restore_artifact_as_new: None,
                target: CrossNodeRestoreTarget::SuspendedCheckpoint,
                staging_admission: CrossNodeRestoreStagingAdmission::Foreground,
            })
            .await,
    );
    assert!(
        matches!(
            &error,
            crate::snapshot_restore::RestoreError::InvalidRestoreSource { uri, .. }
                if uri == "not a storage uri"
        ),
        "got {error:?}"
    );
    assert!(
        transfer_scope(&service, &valid_id).is_none(),
        "a malformed source must be refused before a transfer scope is minted"
    );
    assert!(
        crate::db::get_sandbox(&service.db.lock().unwrap(), &valid_id)
            .unwrap()
            .is_none()
    );
}

/// Only a retryable interrupted remote restore may be restored over. Any other
/// existing row owns the sandbox, and the request is declined without touching
/// the row or its transfer scope.
///
/// Every row also carries a transfer scope owned by another attempt. Declining
/// never reads it. A regression that stopped declining would try to retire it as
/// a rowless scope, which refuses because the row exists, so that regression
/// fails here on a database refusal before any metadata pull.
#[tokio::test]
async fn cross_node_restore_declines_an_existing_row_that_is_not_an_interrupted_remote_restore() {
    let mut cases = Vec::new();
    // `Restoring` is excluded: whether it is declined depends on the row's restore
    // fields, which the table below varies one condition at a time.
    for state in SandboxStatus::sweep()
        .into_iter()
        .filter(|state| !state.is_unowned(SandboxState::Restoring))
    {
        let conn = crate::db::test_conn();
        let sandbox_id = SandboxId::new().to_string();
        crate::service::tests::service_tests::insert_test_sandbox(&conn, &sandbox_id, state);
        cases.push((state.to_string(), conn, sandbox_id));
    }
    // A `restoring` row that fails a condition of a retryable interrupted remote
    // restore, each as the writer that leaves it does. A local restore's claim
    // writes its origin and its cleanup intent in one statement.
    type Seed = fn(&crate::db::Connection) -> (String, bool);
    let restoring: [(&str, Seed); 4] = [
        ("restoring: local activation", |conn| {
            let sandbox_id = SandboxId::new().to_string();
            crate::service::tests::service_tests::insert_test_sandbox(
                conn,
                &sandbox_id,
                SandboxState::Suspended,
            );
            let claimed = crate::db::test_fixtures::begin_activation(
                conn,
                &sandbox_id,
                SandboxState::Suspended,
                crate::db::ActivationKind::Restore,
                None,
                None,
            )
            .unwrap()
            .is_some();
            (sandbox_id, claimed)
        }),
        ("restoring: no restore operation", |conn| {
            let sandbox_id = SandboxId::new().to_string();
            crate::service::tests::service_tests::insert_test_sandbox(
                conn,
                &sandbox_id,
                SandboxState::Restoring,
            );
            (sandbox_id, true)
        }),
        ("restoring: runtime fields", |conn| {
            let (sandbox_id, _) = insert_interrupted_remote_restore(conn);
            record_runtime_fields(conn, &sandbox_id);
            (sandbox_id, true)
        }),
        ("restoring: cleanup intent", |conn| {
            let (sandbox_id, _) = insert_interrupted_remote_restore(conn);
            let persisted = crate::db::set_cleanup_intent(
                conn,
                &sandbox_id,
                true,
                crate::db::CleanupCompletion::MarkSuspended,
            )
            .unwrap();
            (sandbox_id, persisted)
        }),
    ];
    for (name, seed) in restoring {
        let conn = crate::db::test_conn();
        let (sandbox_id, seeded) = seed(&conn);
        assert!(seeded, "{name}");
        let row = crate::db::get_sandbox(&conn, &sandbox_id).unwrap().unwrap();
        assert_eq!(
            row.state,
            SandboxStatus::from(SandboxState::Restoring),
            "{name}"
        );
        assert!(
            !crate::db::sandbox_is_retryable_interrupted_restore(&row),
            "{name}: fixture must not be a retryable interrupted restore"
        );
        cases.push((name.to_string(), conn, sandbox_id));
    }

    let mut mismatches = Vec::new();
    for (name, conn, sandbox_id) in cases {
        assert!(
            crate::db::insert_restore_transfer_scope(
                &conn,
                &sandbox_id,
                pplx_space_snapshot_model::TransferScopeId::new(),
                Some(generation(7)),
                Some(attempt(2)),
                UNOWNED_STAGING_DIR,
            )
            .unwrap(),
            "{name}"
        );
        let row_before = sandbox_columns(&conn);
        let scope_before = crate::db::restore_transfer_scope(&conn, &sandbox_id).unwrap();
        let service = service_with_runtime_probe(conn, false);

        let outcome = service
            .run_cross_node_restore(CrossNodeRestoreRequest {
                preparation_claim: None,
                sandbox_id: &sandbox_id,
                storage_uri: Some("s3://snapshots/suspend/x?region=us-east-1"),
                execution_generation: Some(generation(7)),
                activation_attempt_id: Some(attempt(3)),
                first_materialization: None,
                recovery: None,
                restore_artifact_as_new: None,
                target: CrossNodeRestoreTarget::SuspendedCheckpoint,
                staging_admission: CrossNodeRestoreStagingAdmission::Foreground,
            })
            .await;

        if !matches!(outcome, Ok(None)) {
            mismatches.push(format!("{name}: expected Ok(None), got {outcome:?}"));
        }
        let db = service.db.lock().unwrap();
        if sandbox_columns(&db) != row_before {
            mismatches.push(format!("{name}: the sandbox row changed"));
        }
        if crate::db::restore_transfer_scope(&db, &sandbox_id).unwrap() != scope_before {
            mismatches.push(format!("{name}: the transfer scope changed"));
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
}

/// A user-facing restore waits a bounded time for the per-sandbox staging lock,
/// then refuses as a retryable `Unavailable` rather than queueing indefinitely.
#[tokio::test(start_paused = true)]
async fn foreground_cross_node_restore_refuses_while_staging_is_held() {
    let service = service_with_runtime_probe(crate::db::test_conn(), false);
    let sandbox_id = SandboxId::new().to_string();
    let _held = Arc::clone(&service.auto_lifecycle.staging_lock(&sandbox_id))
        .lock_owned()
        .await;

    let result = tokio::time::timeout(
        std::time::Duration::from_secs(3600),
        service.run_cross_node_restore(CrossNodeRestoreRequest {
            preparation_claim: None,
            sandbox_id: &sandbox_id,
            storage_uri: Some("s3://snapshots/suspend/x?region=us-east-1"),
            execution_generation: Some(generation(7)),
            activation_attempt_id: Some(attempt(1)),
            first_materialization: Some(&first_materialization(&service, &sandbox_id)),
            recovery: None,
            restore_artifact_as_new: None,
            target: CrossNodeRestoreTarget::SuspendedCheckpoint,
            staging_admission: CrossNodeRestoreStagingAdmission::Foreground,
        }),
    )
    .await
    .expect("foreground admission must be bounded");

    let error = restore_error(result);
    let crate::snapshot_restore::RestoreError::AdmissionRejected(status) = &error else {
        panic!("expected an admission refusal, got {error:?}");
    };
    assert_eq!(status.code(), tonic::Code::Unavailable);
    assert!(
        status
            .message()
            .contains("activation admission is busy; retry"),
        "{status:?}"
    );
    assert!(transfer_scope(&service, &sandbox_id).is_none());
}

/// Ownership of a retained interrupted-restore transfer scope, at the service
/// layer.
///
/// The attempt-ordering CAS itself is pinned in `db/tests.rs`
/// (`retryable_restore_scope_handoff_rejects_a_after_b_and_admits_c`,
/// `authoritative_restore_attempt_claims_legacy_unowned_retryable_scope`); this
/// table adds generation ordering, the same-attempt resume, and that the takeover
/// is persisted before cleanup runs while the scope id and staging path are
/// retained until it succeeds. Cleanup here always refuses the unowned staging path before any
/// remote call, so a takeover surfaces as that refusal with the new owner
/// already recorded.
#[tokio::test]
async fn retryable_scope_takeover_requires_a_current_or_newer_attempt() {
    // (case, incoming generation and attempt, taken over); the scope is owned by
    // generation 7, attempt 2.
    let cases: [(&str, (i64, u8), bool); 4] = [
        ("older generation", (6, 3), false),
        ("same attempt", (7, 2), true),
        ("newer attempt", (7, 3), true),
        ("newer generation", (8, 1), true),
    ];
    for (name, (incoming_generation, incoming_attempt), taken_over) in cases {
        let conn = crate::db::test_conn();
        let (sandbox_id, _) = insert_interrupted_remote_restore(&conn);
        let scope_id = pplx_space_snapshot_model::TransferScopeId::new();
        assert!(
            crate::db::insert_restore_transfer_scope(
                &conn,
                &sandbox_id,
                scope_id,
                Some(generation(7)),
                Some(attempt(2)),
                UNOWNED_STAGING_DIR,
            )
            .unwrap()
        );
        let service = service_with_runtime_probe(conn, false);
        let observed = transfer_scope(&service, &sandbox_id).unwrap();

        let result = service
            .claim_and_clean_retryable_restore_transfer_scope(
                &sandbox_id,
                &observed,
                generation(incoming_generation),
                attempt(incoming_attempt),
            )
            .await;

        let expected_owner = if taken_over {
            assert!(
                matches!(
                    &result,
                    Err(crate::snapshot_restore::RestoreError::Other(_))
                ),
                "{name}: got {result:?}"
            );
            (
                Some(generation(incoming_generation)),
                Some(attempt(incoming_attempt)),
            )
        } else {
            assert!(matches!(result, Ok(None)), "{name}: got {result:?}");
            (Some(generation(7)), Some(attempt(2)))
        };
        let scope = transfer_scope(&service, &sandbox_id).expect("scope is retained");
        assert_eq!(scope.transfer_scope_id, scope_id, "{name}");
        assert_eq!(scope.staging_dir, UNOWNED_STAGING_DIR, "{name}");
        assert_eq!(
            (scope.execution_generation, scope.activation_attempt_id),
            expected_owner,
            "{name}"
        );
        assert_eq!(
            crate::db::get_sandbox(&service.db.lock().unwrap(), &sandbox_id)
                .unwrap()
                .unwrap()
                .state,
            SandboxStatus::from(SandboxState::Restoring),
            "{name}"
        );
    }
}

/// Whether a volume-manager admits new pulls for a scope it cancelled. Current
/// releases refuse them; releases without that rule admit them.
#[derive(Clone, Copy, Debug)]
enum CancelledScope {
    Refused,
    Admitted,
}

/// A volume-manager that applies the scope rule of
/// `StreamReceiveScopeRegistry`, served on the service's own socket.
struct ScopeVolumeManager {
    cancelled: std::sync::Arc<std::sync::Mutex<std::collections::HashSet<String>>>,
    teardown_confirmed: std::sync::Arc<std::sync::atomic::AtomicBool>,
    client: pplx_space_volmgr_client::ConnectedVolumeManagerClient,
    server: tokio::task::JoinHandle<()>,
}

impl Drop for ScopeVolumeManager {
    fn drop(&mut self) {
        self.server.abort();
    }
}

impl ScopeVolumeManager {
    fn serve(socket: &std::path::Path, rule: CancelledScope) -> Self {
        use pplx_space_volmgr_client::proto as vol;

        let cancelled = std::sync::Arc::new(std::sync::Mutex::new(std::collections::HashSet::<
            String,
        >::new()));
        let teardown_confirmed = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
        let listener = tokio::net::UnixListener::bind(socket).unwrap();
        let (scopes, confirmed) = (cancelled.clone(), teardown_confirmed.clone());
        let rpc = tower::service_fn(move |request: http::Request<tonic::body::Body>| {
            let (scopes, confirmed) = (scopes.clone(), confirmed.clone());
            async move {
                let method = request.uri().path().rsplit('/').next().unwrap().to_owned();
                let response = match method.as_str() {
                    "CancelTransfer" => {
                        crate::service::grpc_lifecycle::answer(
                            request,
                            move |req: vol::CancelTransferRequest| {
                                let Some(vol::cancel_transfer_request::Selector::TransferScopeId(
                                    scope,
                                )) = req.selector
                                else {
                                    panic!("restore cleanup cancels by scope");
                                };
                                scopes.lock().unwrap().insert(scope);
                                if confirmed.load(std::sync::atomic::Ordering::SeqCst) {
                                    Ok(vol::CancelTransferResponse::default())
                                } else {
                                    Err(tonic::Status::aborted("teardown is not confirmed"))
                                }
                            },
                        )
                        .await
                    }
                    "PullBtrfsReceive" => {
                        crate::service::grpc_lifecycle::answer(
                            request,
                            move |req: vol::PullBtrfsReceiveRequest| {
                                let scope = req.restore_scope_id;
                                if matches!(rule, CancelledScope::Refused)
                                    && scopes.lock().unwrap().contains(&scope)
                                {
                                    return Err(tonic::Status::cancelled(format!(
                                        "transfer scope {scope} was cancelled"
                                    )));
                                }
                                Ok(vol::PullBtrfsReceiveResponse::default())
                            },
                        )
                        .await
                    }
                    other => panic!("unexpected volume-manager call {other}"),
                };
                Ok::<_, std::convert::Infallible>(response)
            }
        });
        let server = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .serve_with_incoming(
                    rpc,
                    tokio_stream::wrappers::UnixListenerStream::new(listener),
                )
                .await
                .unwrap();
        });
        Self {
            cancelled,
            teardown_confirmed,
            client: pplx_space_volmgr_client::lazy(socket),
            server,
        }
    }

    async fn pull(
        &self,
        scope: pplx_space_snapshot_model::TransferScopeId,
    ) -> Result<(), tonic::Status> {
        self.client
            .clone()
            .pull_btrfs_receive(pplx_space_volmgr_client::proto::PullBtrfsReceiveRequest {
                restore_scope_id: scope.to_string(),
                ..Default::default()
            })
            .await
            .map(|_| ())
    }

    fn has_cancelled(&self, scope: pplx_space_snapshot_model::TransferScopeId) -> bool {
        self.cancelled.lock().unwrap().contains(&scope.to_string())
    }
}

/// A node-manager that deletes any restore scope it is asked to, after calling
/// `before_delete`.
fn deleting_node_manager(
    before_delete: impl Fn() + Send + Sync + 'static,
) -> crate::node_manager_transport::fake::ServedNodeManager {
    use pplx_space_node_mgr_client::proto as node;
    crate::node_manager_transport::fake::FakeNodeManager::default()
        .unary(
            "BtrfsDeleteSandboxInstance",
            move |_: node::BtrfsDeleteSandboxInstanceRequest| {
                before_delete();
                Ok(node::BtrfsDeleteSandboxInstanceResponse {})
            },
        )
        .serve()
}

/// A service holding the row and scope of a restore whose first attempt,
/// generation 7 attempt 1, was interrupted.
struct InterruptedRestore {
    service: SandboxManagerService,
    volume_manager: ScopeVolumeManager,
    sandbox_id: String,
    _scratch: tempfile::TempDir,
}

impl InterruptedRestore {
    fn new(rule: CancelledScope) -> Self {
        let scratch = tempfile::tempdir().unwrap();
        let conn = crate::db::test_conn();
        let (sandbox_id, _) = insert_interrupted_remote_restore(&conn);
        let mut options = crate::service::SandboxManagerServiceOptions::for_test_in(scratch.path());
        options.volume_manager_socket_path = scratch.path().join("volume-manager.sock");
        let service = SandboxManagerService::new_with_options(conn, options);
        service
            .create_restore_transfer_scope(&sandbox_id, Some(generation(7)), Some(attempt(1)))
            .unwrap();
        Self {
            volume_manager: ScopeVolumeManager::serve(&service.volume_manager_socket_path, rule),
            service,
            sandbox_id,
            _scratch: scratch,
        }
    }

    fn scope(&self) -> crate::db::RestoreTransferScopeRow {
        transfer_scope(&self.service, &self.sandbox_id).expect("the restore owns a scope")
    }

    fn staging(&self, scope: &crate::db::RestoreTransferScopeRow) -> std::path::PathBuf {
        self.service
            .restore_staging_root(self.sandbox_id.parse().unwrap(), scope.transfer_scope_id)
    }

    /// Leave `files` in the scope's staging, as an interrupted transfer does.
    fn stage(&self, scope: &crate::db::RestoreTransferScopeRow, files: &[&str]) {
        for file in files {
            let path = self.staging(scope).join(file);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, b"received").unwrap();
        }
    }

    async fn retry(
        &self,
        next_attempt: u8,
    ) -> Result<
        Option<pplx_space_snapshot_model::TransferScopeId>,
        crate::snapshot_restore::RestoreError,
    > {
        self.service
            .claim_and_clean_retryable_restore_transfer_scope(
                &self.sandbox_id,
                &self.scope(),
                generation(7),
                attempt(next_attempt),
            )
            .await
    }
}

/// Each retry cancels its predecessor's scope before it pulls, so it must pull
/// into another one: volume-manager refuses a cancelled scope. Covers a transfer
/// interrupted before anything arrived, during and after the receive, and a retry
/// that stopped between taking its scope and pulling into it.
#[tokio::test]
async fn every_restore_retry_pulls_into_a_scope_volume_manager_admits() {
    for rule in [CancelledScope::Refused, CancelledScope::Admitted] {
        let mut restore = InterruptedRestore::new(rule);
        let node = deleting_node_manager(|| {});
        restore.service.node_manager = node.connector();
        restore
            .volume_manager
            .pull(restore.scope().transfer_scope_id)
            .await
            .expect("the first attempt is admitted");

        // (attempt, what its predecessor left in staging, whether it pulls)
        let retries: [(u8, &[&str], bool); 5] = [
            (2, &["snapshot/snapshot.json"], true),
            (
                3,
                &["snapshot/snapshot.json", "instance/rootfs.ext4"],
                false,
            ),
            (4, &[], true),
            // The same attempt can come back after a restart.
            (4, &["snapshot/snapshot.json"], true),
            (5, &["snapshot/snapshot.json"], true),
        ];
        for (next_attempt, left_behind, pulls) in retries {
            let case = format!("{rule:?}, attempt {next_attempt}");
            let previous = restore.scope();
            restore.stage(&previous, left_behind);

            let scope = restore
                .retry(next_attempt)
                .await
                .unwrap()
                .unwrap_or_else(|| panic!("{case}: must take over the scope"));

            let current = restore.scope();
            assert_eq!(current.transfer_scope_id, scope, "{case}");
            assert_ne!(scope, previous.transfer_scope_id, "{case}");
            assert_eq!(
                (current.execution_generation, current.activation_attempt_id),
                (Some(generation(7)), Some(attempt(next_attempt))),
                "{case}"
            );
            assert!(!restore.staging(&previous).exists(), "{case}");
            if pulls {
                restore
                    .volume_manager
                    .pull(scope)
                    .await
                    .unwrap_or_else(|error| panic!("{case}: must pull: {error}"));
            }
        }
    }
}

/// The predecessor's delayed work names the old scope, so it can neither start a
/// pull nor remove what the replacement received.
#[tokio::test]
async fn delayed_work_on_a_replaced_scope_cannot_reach_its_replacement() {
    let mut restore = InterruptedRestore::new(CancelledScope::Refused);
    let node = deleting_node_manager(|| {});
    restore.service.node_manager = node.connector();
    let previous = restore.scope();
    restore.retry(2).await.unwrap().unwrap();
    let current = restore.scope();
    restore.stage(&current, &["snapshot/snapshot.json"]);

    assert_eq!(
        restore
            .volume_manager
            .pull(previous.transfer_scope_id)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::Cancelled
    );
    restore
        .service
        .cancel_restore_transfer_scope_and_remove_staging(&restore.sandbox_id, &previous)
        .await
        .unwrap();
    let late = restore
        .service
        .claim_and_clean_retryable_restore_transfer_scope(
            &restore.sandbox_id,
            &previous,
            generation(7),
            attempt(3),
        )
        .await
        .unwrap();

    assert_eq!(late, None, "a scope read before the swap claims nothing");
    assert_eq!(restore.scope(), current);
    assert!(
        restore
            .staging(&current)
            .join("snapshot/snapshot.json")
            .is_file()
    );
    restore
        .volume_manager
        .pull(current.transfer_scope_id)
        .await
        .unwrap();
}

/// A row can hold a scope volume-manager already cancelled: the retry stopped
/// after cleanup and before the swap, or an earlier release never swapped. The
/// next retry, of the same attempt or a newer one, replaces it.
#[tokio::test]
async fn a_retry_replaces_a_scope_that_was_already_cancelled() {
    for next_attempt in [1, 2] {
        let mut restore = InterruptedRestore::new(CancelledScope::Refused);
        let node = deleting_node_manager(|| {});
        restore.service.node_manager = node.connector();
        let retained = restore.scope();
        restore
            .service
            .cancel_restore_transfer_scope_and_remove_staging(&restore.sandbox_id, &retained)
            .await
            .unwrap();
        assert_eq!(restore.scope(), retained);
        restore
            .volume_manager
            .pull(retained.transfer_scope_id)
            .await
            .expect_err("the retained scope is refused");

        let scope = restore.retry(next_attempt).await.unwrap().unwrap();

        restore.volume_manager.pull(scope).await.unwrap();
    }
}

/// Until both services confirm teardown, the old row stays: it is the only
/// reference to a scope whose writers may still run. The retry succeeds once
/// they answer.
#[tokio::test]
async fn an_unconfirmed_teardown_keeps_the_scope_for_the_next_retry() {
    for node_manager_down in [false, true] {
        let mut restore = InterruptedRestore::new(CancelledScope::Refused);
        let node = deleting_node_manager(|| {});
        if !node_manager_down {
            restore.service.node_manager = node.connector();
        }
        let confirmed = restore.volume_manager.teardown_confirmed.clone();
        confirmed.store(node_manager_down, std::sync::atomic::Ordering::SeqCst);
        let previous = restore.scope();
        restore.stage(&previous, &["snapshot/snapshot.json"]);

        for refused_attempt in [2, 3] {
            restore
                .retry(refused_attempt)
                .await
                .expect_err("cleanup is not confirmed");
            let retained = restore.scope();
            assert_eq!(retained.transfer_scope_id, previous.transfer_scope_id);
            assert_eq!(retained.staging_dir, previous.staging_dir);
            assert!(restore.staging(&previous).exists());
        }

        restore.service.node_manager = node.connector();
        confirmed.store(true, std::sync::atomic::Ordering::SeqCst);
        let scope = restore.retry(4).await.unwrap().unwrap();
        assert!(!restore.staging(&previous).exists());
        restore.volume_manager.pull(scope).await.unwrap();
    }
}

/// Cleanup runs without the database lock, so the row can change under it. The
/// swap then writes nothing and the attempt stops.
#[tokio::test]
async fn a_retry_that_loses_the_row_during_cleanup_does_not_replace_the_scope() {
    type Change = fn(&crate::db::Connection, &str, pplx_space_snapshot_model::TransferScopeId);
    let changes: [(&str, Change); 2] = [
        ("newer owner", |conn, sandbox_id, scope| {
            assert!(
                crate::db::claim_retryable_restore_transfer_scope_if_current_or_newer(
                    conn,
                    sandbox_id,
                    scope,
                    generation(7),
                    attempt(9),
                )
                .unwrap()
            );
        }),
        ("runtime state", |conn, sandbox_id, _| {
            record_runtime_fields(conn, sandbox_id);
        }),
    ];
    for (name, change) in changes {
        let mut restore = InterruptedRestore::new(CancelledScope::Refused);
        let previous = restore.scope();
        let (db, sandbox_id) = (restore.service.db.clone(), restore.sandbox_id.clone());
        let after_change = std::sync::Arc::new(std::sync::Mutex::new(None));
        let changed = after_change.clone();
        let node = deleting_node_manager(move || {
            let conn = db.lock().unwrap();
            change(&conn, &sandbox_id, previous.transfer_scope_id);
            *changed.lock().unwrap() =
                crate::db::restore_transfer_scope(&conn, &sandbox_id).unwrap();
        });
        restore.service.node_manager = node.connector();

        restore
            .retry(2)
            .await
            .expect_err("the attempt no longer owns the row");

        assert_eq!(
            Some(restore.scope()),
            *after_change.lock().unwrap(),
            "{name}"
        );
        assert_eq!(
            restore.scope().transfer_scope_id,
            previous.transfer_scope_id,
            "{name}"
        );
    }
}

/// Whole restores, with only the object downloads substituted.
struct WholeRestore {
    service: SandboxManagerService,
    volume_manager: ScopeVolumeManager,
    sandbox_id: String,
    source: ExactStorageUri,
    scopes: std::sync::Arc<std::sync::Mutex<Vec<pplx_space_snapshot_model::TransferScopeId>>>,
    scratch: tempfile::TempDir,
}

impl WholeRestore {
    fn new() -> Self {
        let scratch = tempfile::tempdir().unwrap();
        // The row a received checkpoint would restore lives in a database of its
        // own, so this service starts without one.
        let download = scratch.path().join("download");
        let (meta, _, prepared) =
            received_checkpoint(&crate::db::test_conn(), &download, Checkpoint::Current);
        let mut options = crate::service::SandboxManagerServiceOptions::for_test_in(scratch.path());
        options.volume_manager_socket_path = scratch.path().join("volume-manager.sock");
        let service = SandboxManagerService::new_with_options(crate::db::test_conn(), options);
        std::fs::create_dir_all(service.cache_root()).unwrap();
        Self {
            volume_manager: ScopeVolumeManager::serve(
                &service.volume_manager_socket_path,
                CancelledScope::Refused,
            ),
            service,
            sandbox_id: meta.sandbox_id,
            source: prepared.source,
            scopes: Default::default(),
            scratch,
        }
    }

    async fn run(
        &self,
        attempt_sequence: u8,
        first: Option<&WriteAdmission>,
    ) -> Result<Option<CrossNodeRestoreProvenance>, crate::snapshot_restore::RestoreError> {
        use crate::snapshot_restore::tests::{SCOPED_RECEIVE, ScopedReceive};
        let restore = self
            .service
            .run_cross_node_restore(CrossNodeRestoreRequest {
                preparation_claim: None,
                sandbox_id: &self.sandbox_id,
                storage_uri: Some(self.source.as_wire()),
                execution_generation: Some(generation(7)),
                activation_attempt_id: Some(attempt(attempt_sequence)),
                first_materialization: first,
                recovery: None,
                restore_artifact_as_new: None,
                target: CrossNodeRestoreTarget::SuspendedCheckpoint,
                staging_admission: CrossNodeRestoreStagingAdmission::Foreground,
            });
        let transfer = ScopedReceive {
            canonical: self.service.cache_root().join(&self.sandbox_id),
            download: self.scratch.path().join("download"),
            scopes: self.scopes.clone(),
        };
        SCOPED_RECEIVE.scope(transfer, Box::pin(restore)).await
    }

    fn last_scope(&self) -> pplx_space_snapshot_model::TransferScopeId {
        *self.scopes.lock().unwrap().last().unwrap()
    }

    fn assert_restored(&self) {
        let row = self.service.lookup_sandbox(&self.sandbox_id).unwrap();
        assert!(row.state.is_unowned(SandboxState::Suspended));
        assert!(row.current_local_artifact_id.is_some());
    }
}

/// Node-manager refuses connections while the first attempt receives the root
/// filesystem. Retries fail at cleanup without pulling while it is still down,
/// and the first retry after it returns restores the sandbox.
#[tokio::test]
async fn a_restore_recovers_after_node_manager_was_down_for_its_first_pull() {
    let mut restore = WholeRestore::new();
    let first = first_materialization(&restore.service, &restore.sandbox_id);
    restore
        .run(1, Some(&first))
        .await
        .expect_err("node-manager is down");
    let interrupted = restore.last_scope();

    restore
        .run(2, None)
        .await
        .expect_err("node-manager is still down");
    assert_eq!(restore.scopes.lock().unwrap().len(), 1);
    assert_eq!(
        transfer_scope(&restore.service, &restore.sandbox_id)
            .unwrap()
            .transfer_scope_id,
        interrupted
    );
    assert!(restore.volume_manager.has_cancelled(interrupted));

    let node = deleting_node_manager(|| {});
    restore.service.node_manager = node.connector();
    restore.run(3, None).await.unwrap().unwrap();

    restore
        .volume_manager
        .pull(restore.last_scope())
        .await
        .expect("the retry pulled into a scope volume-manager admits");
    restore.assert_restored();
}

/// Background cleanup can cancel the scope of a restore that has no row yet and
/// then fail to delete its staging, which keeps the scope. The same attempt must
/// not pull into it when it comes back.
#[tokio::test]
async fn a_rowless_restore_does_not_reuse_a_scope_that_cleanup_cancelled() {
    let mut restore = WholeRestore::new();
    let interrupted = restore
        .service
        .create_restore_transfer_scope(&restore.sandbox_id, Some(generation(7)), Some(attempt(1)))
        .unwrap();
    restore
        .service
        .retire_rowless_restore_transfer_scopes()
        .await;
    assert!(restore.volume_manager.has_cancelled(interrupted));
    assert!(transfer_scope(&restore.service, &restore.sandbox_id).is_some());

    let node = deleting_node_manager(|| {});
    restore.service.node_manager = node.connector();
    let first = first_materialization(&restore.service, &restore.sandbox_id);
    restore.run(1, Some(&first)).await.unwrap().unwrap();

    restore
        .volume_manager
        .pull(restore.last_scope())
        .await
        .expect("the retry pulled into a scope volume-manager admits");
    restore.assert_restored();
}

/// The takeover CAS re-checks the row, so a row that gained runtime state after
/// the caller read the scope is not cleaned underneath it.
#[tokio::test]
async fn retryable_scope_takeover_refuses_a_row_that_gained_runtime_state() {
    let conn = crate::db::test_conn();
    let (sandbox_id, _) = insert_interrupted_remote_restore(&conn);
    let scope_id = pplx_space_snapshot_model::TransferScopeId::new();
    assert!(
        crate::db::insert_restore_transfer_scope(
            &conn,
            &sandbox_id,
            scope_id,
            Some(generation(7)),
            Some(attempt(2)),
            UNOWNED_STAGING_DIR,
        )
        .unwrap()
    );
    let service = service_with_runtime_probe(conn, false);
    let observed = transfer_scope(&service, &sandbox_id).unwrap();
    record_runtime_fields(&service.db.lock().unwrap(), &sandbox_id);

    let claimed = service
        .claim_and_clean_retryable_restore_transfer_scope(
            &sandbox_id,
            &observed,
            generation(7),
            attempt(3),
        )
        .await
        .unwrap();

    assert_eq!(claimed, None);
    let scope = transfer_scope(&service, &sandbox_id).unwrap();
    assert_eq!(scope.transfer_scope_id, scope_id);
    assert_eq!(scope.activation_attempt_id, Some(attempt(2)));
}

/// A rowless scope owned by another attempt must be retired before a new one is
/// minted. When its cleanup cannot be confirmed, the old scope stays as the
/// durable reference to the predecessor's staging and the restore is refused.
///
/// If the retire failure were swallowed, `insert_restore_transfer_scope`'s
/// `ON CONFLICT DO NOTHING` would still refuse to mint over the retained scope,
/// with the same outcome. That conflict guard, not the error propagation, is what
/// keeps the old scope in that case, so this test pins only that the reference
/// outlives a cleanup that did not happen.
#[tokio::test]
async fn rowless_restore_keeps_a_superseded_scope_it_cannot_retire() {
    let conn = crate::db::test_conn();
    let sandbox_id = SandboxId::new().to_string();
    let scope_id = pplx_space_snapshot_model::TransferScopeId::new();
    assert!(
        crate::db::insert_restore_transfer_scope(
            &conn,
            &sandbox_id,
            scope_id,
            Some(generation(7)),
            Some(attempt(2)),
            UNOWNED_STAGING_DIR,
        )
        .unwrap()
    );
    let scope_before = crate::db::restore_transfer_scope(&conn, &sandbox_id).unwrap();
    let service = service_with_runtime_probe(conn, false);

    let error = restore_error(
        service
            .run_cross_node_restore(CrossNodeRestoreRequest {
                preparation_claim: None,
                sandbox_id: &sandbox_id,
                storage_uri: Some("s3://snapshots/suspend/x?region=us-east-1"),
                execution_generation: Some(generation(7)),
                activation_attempt_id: Some(attempt(3)),
                first_materialization: Some(&first_materialization(&service, &sandbox_id)),
                recovery: None,
                restore_artifact_as_new: None,
                target: CrossNodeRestoreTarget::SuspendedCheckpoint,
                staging_admission: CrossNodeRestoreStagingAdmission::Foreground,
            })
            .await,
    );

    assert!(
        matches!(&error, crate::snapshot_restore::RestoreError::Other(_)),
        "got {error:?}"
    );
    assert_eq!(transfer_scope(&service, &sandbox_id), scope_before);
    assert!(
        crate::db::get_sandbox(&service.db.lock().unwrap(), &sandbox_id)
            .unwrap()
            .is_none()
    );
}

fn claim_orphan_episode(
    conn: &crate::db::Connection,
) -> (SandboxId, crate::db::ClaimedQuarantineRecoveryCandidate) {
    let sandbox_id = crate::db::test_fixtures::setup_quarantine_recovery_episode(
        conn,
        pplx_space_sandbox_model::SandboxQuarantineReasonCode::OrphanedSandboxRowMissing,
    );
    let candidate = crate::db::scan_quarantine_recovery_candidates(conn)
        .unwrap()
        .candidates
        .into_iter()
        .find(|candidate| candidate.sandbox_id == sandbox_id)
        .expect("the seeded episode should be admissible");
    let claimed = crate::db::claim_quarantine_recovery_candidate(
        conn,
        &candidate,
        crate::db::PlanRejectionRunEffect::Leaves,
    )
    .unwrap()
    .expect("the claim should succeed");
    (sandbox_id, claimed)
}

fn orphan_plan(
    reason_code: pplx_space_sandbox_model::SandboxQuarantineReasonCode,
) -> crate::snapshot_restore::QuarantineRecoveryPlan {
    crate::snapshot_restore::QuarantineRecoveryPlan {
        recovery_id: pplx_space_sandbox_model::SandboxCleanupEpisodeId::new(),
        snapshot_id: SnapshotId::new(),
        storage_uri: "s3://bucket/snapshots/orphan/vmstate?region=us-east-1".to_string(),
        local_artifact_id: None,
        execution_generation: generation(7),
        reason_code,
    }
}

/// Fails to compile when a reason code is added, until the sweep below lists it.
fn _all_reasons_listed(reason: pplx_space_sandbox_model::SandboxQuarantineReasonCode) {
    use pplx_space_sandbox_model::SandboxQuarantineReasonCode as Reason;
    match reason {
        Reason::Unspecified
        | Reason::RuntimeProbeInconsistent
        | Reason::SuspendSnapshotPublicationFailed
        | Reason::OrphanedSandboxRowMissing
        | Reason::CreateInterrupted
        | Reason::ColdActivationInterrupted
        | Reason::RestoreActivationInterrupted
        | Reason::ColdActivationPrepareFailed
        | Reason::ColdActivationMetadataFailed
        | Reason::ColdActivationEncryptedRootfsPrepareFailed
        | Reason::ColdActivationFirecrackerLaunchFailed
        | Reason::ColdActivationSidecarLaunchFailed
        | Reason::RestorePrepareFailed
        | Reason::RestoreMetadataFailed
        | Reason::RestoreEncryptedDevicesPrepareFailed
        | Reason::RestoreFirecrackerLaunchFailed
        | Reason::RestoreNetGatewayLaunchFailed
        | Reason::RestoreSnapshotLoadFailed
        | Reason::RestoreSpacedHostLaunchFailed
        | Reason::RestoreResumeFailed
        | Reason::PauseFailed
        | Reason::CheckpointResumeFailed
        | Reason::ResidentResumeFailed
        | Reason::SnapshotRollbackCleanupFailed
        | Reason::NodePublishedQuarantined
        | Reason::OrphanedExecutionMissingArtifact
        | Reason::OrphanedExecutionLegacyDeletingState => {}
    }
}

/// Only an orphaned-row plan may restore over a quarantined row; a plan for any
/// other reason is declined without staging, even when the local episode is an
/// orphan.
///
/// The service reports every runtime as live, which these declines never
/// consult. A regression that admitted the plan would stop at the live-runtime
/// refusal before probing the canonical cache root.
#[tokio::test]
async fn orphan_restore_declines_a_plan_for_a_different_quarantine_reason() {
    use pplx_space_sandbox_model::SandboxQuarantineReasonCode as Reason;
    // Written out because the enum has no `all()`; `_all_reasons_listed` keeps
    // the list complete. `OrphanedSandboxRowMissing` is excluded because it is the
    // plan reason that proceeds.
    let reasons = [
        Reason::Unspecified,
        Reason::RuntimeProbeInconsistent,
        Reason::SuspendSnapshotPublicationFailed,
        Reason::CreateInterrupted,
        Reason::ColdActivationInterrupted,
        Reason::RestoreActivationInterrupted,
        Reason::ColdActivationPrepareFailed,
        Reason::ColdActivationMetadataFailed,
        Reason::ColdActivationEncryptedRootfsPrepareFailed,
        Reason::ColdActivationFirecrackerLaunchFailed,
        Reason::ColdActivationSidecarLaunchFailed,
        Reason::RestorePrepareFailed,
        Reason::RestoreMetadataFailed,
        Reason::RestoreEncryptedDevicesPrepareFailed,
        Reason::RestoreFirecrackerLaunchFailed,
        Reason::RestoreNetGatewayLaunchFailed,
        Reason::RestoreSnapshotLoadFailed,
        Reason::RestoreSpacedHostLaunchFailed,
        Reason::RestoreResumeFailed,
        Reason::PauseFailed,
        Reason::CheckpointResumeFailed,
        Reason::ResidentResumeFailed,
        Reason::SnapshotRollbackCleanupFailed,
        Reason::NodePublishedQuarantined,
        Reason::OrphanedExecutionMissingArtifact,
        Reason::OrphanedExecutionLegacyDeletingState,
    ];
    let mut mismatches = Vec::new();
    for reason in reasons {
        let conn = crate::db::test_conn();
        let (sandbox_id, claimed) = claim_orphan_episode(&conn);
        let sandbox_id = sandbox_id.to_string();
        let row_before = sandbox_columns(&conn);
        let service = service_with_runtime_probe(conn, true);

        let outcome = service
            .run_quarantined_orphan_restore(&claimed, &orphan_plan(reason))
            .await;

        if !matches!(outcome, Ok(None)) {
            mismatches.push(format!("{reason:?}: expected Ok(None), got {outcome:?}"));
        }
        let db = service.db.lock().unwrap();
        if sandbox_columns(&db) != row_before {
            mismatches.push(format!("{reason:?}: the sandbox row changed"));
        }
        if crate::db::restore_transfer_scope(&db, &sandbox_id)
            .unwrap()
            .is_some()
        {
            mismatches.push(format!("{reason:?}: a transfer scope was minted"));
        }
        if !crate::db::quarantine_recovery_claim_is_current(&db, &claimed).unwrap() {
            mismatches.push(format!("{reason:?}: the recovery claim was lost"));
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
}

/// A snapshot restored on another node publishes the slot count it recorded,
/// so the metadata on the new node describes the VM the snapshot holds.
#[test]
fn restore_artifact_as_new_publishes_the_empty_disk_slots_of_its_snapshot() {
    use pplx_space_execution_spec::EmptyDiskSlots;

    for count in [0, 3] {
        let temp = tempfile::tempdir().unwrap();
        let (mut meta, _) = disk_artifact_meta();
        let slots = EmptyDiskSlots::new(count).unwrap();
        meta.execution = meta
            .execution
            .map(|execution| execution.with_empty_disk_slots(slots));
        assert!(
            meta.execution.is_some(),
            "test artifact has execution metadata"
        );

        publish_rebound_sandbox_artifact_metadata(&meta, temp.path()).unwrap();

        let published: pplx_space_artifact_model::SandboxArtifactMetadata =
            serde_json::from_slice(&std::fs::read(temp.path().join("metadata.json")).unwrap())
                .unwrap();
        assert_eq!(published.empty_disk_slots, slots);
    }
}
