//! The leftover-attempt guard against a test-served node-manager and a
//! temporary cache root: what it deletes, what it holds, and that the E0
//! checkpoint's bytes come through every case unchanged.

use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use pplx_space_execution_spec::{ExecutionMetadata, SnapshotExecutionMetadata};
use pplx_space_node_mgr_client::proto::{
    AttemptDiskState, CommitAttemptDiskRequest, CommitAttemptDiskResponse,
    DeleteBtrfsSnapshotRequest, DeleteBtrfsSnapshotResponse, InspectAttemptDiskRequest,
    InspectAttemptDiskResponse,
};
use pplx_space_sandbox_model::{SandboxActivationAttemptId, SandboxId};
use pplx_space_snapshot_model::LocalArtifactId;

use super::super::restore_upgrade::attempt_disk_name;
use super::*;
use crate::db::ActivationKind;
use crate::node_manager_transport::fake::{FakeNodeManager, ServedNodeManager};
use crate::service::SandboxManagerServiceOptions;
use crate::service::suspend_snapshot_publication::LOCAL_SNAPSHOT_DIR;
use crate::service::tests::service_tests::insert_test_sandbox;

const E0_DISK: &[u8] = b"the checkpoint's disk";
const E0_MEMORY: &[u8] = b"the checkpoint's memory";
const DISPLACED: &[u8] = b"the displaced disk";

fn executions() -> (ExecutionMetadata, ExecutionMetadata) {
    let compiled = pplx_space_node_runtime_core::catalog::CompiledEnvironment::for_architecture(
        pplx_space_cpu_arch::Arch::X86_64,
    )
    .unwrap();
    (
        compiled[0].definition().execution_requirements().unwrap(),
        compiled[1].definition().execution_requirements().unwrap(),
    )
}

struct Leftover {
    service: SandboxManagerService,
    node: ServedNodeManager,
    id: String,
    attempt: SandboxActivationAttemptId,
    checkpoint: Option<LocalArtifactId>,
    source: ExecutionMetadata,
    /// The attempt disk as node-manager would answer for it.
    disk: Arc<Mutex<AttemptDiskState>>,
    /// Each `DeleteBtrfsSnapshot`'s snapshot name.
    deleted: Arc<Mutex<Vec<String>>>,
    /// Each `CommitAttemptDisk`'s attempt.
    committed: Arc<Mutex<Vec<String>>>,
    cache: tempfile::TempDir,
}

/// Record `attempt` as the one the row's restore upgrade bound, as the
/// target bind does in its transaction.
fn bind_attempt(conn: &crate::db::Connection, id: &str, attempt: SandboxActivationAttemptId) {
    conn.execute(
        "UPDATE sandboxes SET restore_upgrade_bound_attempt_id = ?2 WHERE id = ?1",
        [id.to_string(), attempt.to_string()],
    )
    .unwrap();
}

/// Record `attempt` as the one the row's restore upgrade staged; "" is none.
fn set_staged_attempt(conn: &crate::db::Connection, id: &str, attempt: &str) {
    let sql =
        "UPDATE sandboxes SET restore_upgrade_staged_attempt_id = NULLIF(?2, '') WHERE id = ?1";
    conn.execute(sql, [id, attempt]).unwrap();
}

/// The row is in `state`, binding E0 and pinning its checkpoint when it's
/// `suspended`, or binding E1 with no pin when it's `started`. `disk` is
/// `None` for no attempt snapshot at all.
fn leftover(state: SandboxState, disk: Option<AttemptDiskState>) -> Leftover {
    let (source, target) = executions();
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    insert_test_sandbox(&conn, &id, state);
    let cache = tempfile::tempdir().unwrap();
    let sandbox_dir = cache.path().join(&id);
    let snapshot_dir = sandbox_dir.join(LOCAL_SNAPSHOT_DIR);
    std::fs::create_dir_all(&snapshot_dir).unwrap();
    std::fs::create_dir_all(sandbox_dir.join("instance")).unwrap();
    std::fs::write(sandbox_dir.join("instance/rootfs.ext4"), E0_DISK).unwrap();
    for artifact in crate::snapshot_upload::COMMON_VM_ARTIFACTS {
        std::fs::write(snapshot_dir.join(artifact.local_name), E0_MEMORY).unwrap();
    }
    let checkpoint = if state == SandboxState::Started {
        crate::db::upsert_sandbox_execution_metadata(&conn, &id, &target).unwrap();
        None
    } else {
        crate::db::upsert_sandbox_execution_metadata(&conn, &id, &source).unwrap();
        let checkpoint = LocalArtifactId::new();
        assert!(
            crate::db::adopt_suspended_local_artifact(
                &conn,
                &id,
                checkpoint,
                &snapshot_dir.to_string_lossy()
            )
            .unwrap()
        );
        Some(checkpoint)
    };
    let attempt = SandboxActivationAttemptId::new();
    if state == SandboxState::Started {
        bind_attempt(&conn, &id, attempt);
    }
    let attempt_dir = sandbox_dir
        .join("snapshots")
        .join(attempt_disk_name(attempt));
    if disk.is_some() {
        // The restore records staging before it asks the node to stage.
        set_staged_attempt(&conn, &id, &attempt.to_string());
        std::fs::create_dir_all(&attempt_dir).unwrap();
        std::fs::write(attempt_dir.join("rootfs.ext4"), DISPLACED).unwrap();
    }

    let disk = Arc::new(Mutex::new(disk.unwrap_or(AttemptDiskState::Absent)));
    let deleted = Arc::new(Mutex::new(Vec::new()));
    let (inspected, deleting, recorded) =
        (Arc::clone(&disk), Arc::clone(&disk), Arc::clone(&deleted));
    let committed = Arc::new(Mutex::new(Vec::new()));
    let recommitted = Arc::clone(&committed);
    let node = FakeNodeManager::default()
        .unary(
            "CommitAttemptDisk",
            move |request: CommitAttemptDiskRequest| {
                recommitted.lock().unwrap().push(request.attempt_id);
                Ok(CommitAttemptDiskResponse {
                    already_committed: true,
                })
            },
        )
        .unary(
            "InspectAttemptDisk",
            move |request: InspectAttemptDiskRequest| {
                assert_eq!(
                    request.attempt_id,
                    attempt.as_uuid().hyphenated().to_string()
                );
                Ok(InspectAttemptDiskResponse {
                    state: *inspected.lock().unwrap() as i32,
                })
            },
        )
        .unary(
            "DeleteBtrfsSnapshot",
            move |request: DeleteBtrfsSnapshotRequest| {
                std::fs::remove_dir_all(&attempt_dir).unwrap();
                recorded.lock().unwrap().push(request.snapshot_name);
                *deleting.lock().unwrap() = AttemptDiskState::Absent;
                Ok(DeleteBtrfsSnapshotResponse::default())
            },
        )
        .serve();
    let service = SandboxManagerService::new_with_options(
        conn,
        SandboxManagerServiceOptions {
            node_manager: node.connector(),
            create_cache_dir: Some(cache.path().to_path_buf()),
            ..SandboxManagerServiceOptions::for_test()
        },
    );
    Leftover {
        service,
        node,
        id,
        attempt,
        checkpoint,
        source,
        disk,
        deleted,
        committed,
        cache,
    }
}

impl Leftover {
    fn sandbox_dir(&self) -> PathBuf {
        self.cache.path().join(&self.id)
    }

    fn row(&self) -> crate::db::SandboxRow {
        self.service.lookup_sandbox(&self.id).unwrap()
    }

    fn deleted(&self) -> Vec<String> {
        self.deleted.lock().unwrap().clone()
    }

    /// `instance/` and the checkpoint's memory are byte for byte E0's.
    fn assert_e0_bytes(&self, case: &str) {
        let sandbox_dir = self.sandbox_dir();
        assert_eq!(
            std::fs::read(sandbox_dir.join("instance/rootfs.ext4")).unwrap(),
            E0_DISK,
            "{case}"
        );
        for artifact in crate::snapshot_upload::COMMON_VM_ARTIFACTS {
            assert_eq!(
                std::fs::read(
                    sandbox_dir
                        .join(LOCAL_SNAPSHOT_DIR)
                        .join(artifact.local_name)
                )
                .unwrap(),
                E0_MEMORY,
                "{case}: {}",
                artifact.local_name
            );
        }
    }

    /// The row still pins E0's checkpoint and binds E0.
    fn assert_e0_row(&self, row: &crate::db::SandboxRow, case: &str) {
        assert_eq!(row.current_local_artifact_id, self.checkpoint, "{case}");
        assert_eq!(
            row.execution_metadata.as_ref(),
            Some(&self.source),
            "{case}"
        );
    }

    fn attempt_dir_exists(&self) -> bool {
        self.sandbox_dir()
            .join("snapshots")
            .join(attempt_disk_name(self.attempt))
            .exists()
    }

    async fn shut_down(self) {
        self.service.shutdown_token.cancel();
        self.service.task_tracker.close();
        tokio::time::timeout(
            std::time::Duration::from_secs(30),
            self.service.task_tracker.wait(),
        )
        .await
        .expect("service tasks stop within 30 seconds of shutdown");
        drop(self.node);
    }
}

/// With no attempt snapshot, the guard reads one directory and asks
/// node-manager nothing.
#[tokio::test]
async fn an_ordinary_sandbox_passes_without_a_node_call() {
    let leftover = leftover(SandboxState::Suspended, None);
    // Names node-manager doesn't take for an attempt's are ordinary too.
    let snapshots = leftover.cache.path().join(&leftover.id).join("snapshots");
    let uppercase = SandboxActivationAttemptId::new()
        .as_uuid()
        .hyphenated()
        .to_string();
    for suffix in ["not-an-attempt".to_string(), uppercase.to_uppercase()] {
        std::fs::create_dir_all(snapshots.join(format!("{ATTEMPT_DISK_PREFIX}{suffix}"))).unwrap();
    }
    // Remove the fake's answers: any node call would now fail.
    let unserved = FakeNodeManager::default().serve();
    let service = SandboxManagerService::new_with_options(
        crate::db::test_conn(),
        SandboxManagerServiceOptions {
            node_manager: unserved.connector(),
            create_cache_dir: Some(leftover.cache.path().to_path_buf()),
            ..SandboxManagerServiceOptions::for_test()
        },
    );
    service
        .refuse_unsettled_restore_upgrade_unlocked(&leftover.id)
        .await
        .unwrap();
    leftover
        .service
        .refuse_unsettled_restore_upgrade_unlocked(&leftover.id)
        .await
        .unwrap();
    assert!(leftover.deleted().is_empty());
    leftover.assert_e0_bytes("no attempt");
    drop(unserved);
    leftover.shut_down().await;
}

/// A committed attempt whose row started on the target records the attempt
/// in the same transaction, so its displaced disk is deleted and the guard
/// passes.
#[tokio::test]
async fn a_committed_attempt_the_row_started_on_retires_its_displaced_disk() {
    let leftover = leftover(SandboxState::Started, Some(AttemptDiskState::Committed));
    leftover
        .service
        .refuse_unsettled_restore_upgrade_unlocked(&leftover.id)
        .await
        .unwrap();
    assert_eq!(
        leftover.deleted(),
        vec![attempt_disk_name(leftover.attempt)]
    );
    assert!(!leftover.attempt_dir_exists());
    assert_eq!(leftover.row().state.lifecycle(), SandboxState::Started);
    leftover.shut_down().await;
}

/// The bound attempt outlives a later suspend: a row that bound the attempt
/// and suspended again, so it pins a new checkpoint, still retires the
/// displaced disk instead of being held.
#[tokio::test]
async fn a_bound_attempt_retires_its_displaced_disk_after_a_later_suspend() {
    let leftover = leftover(SandboxState::Suspended, Some(AttemptDiskState::Committed));
    bind_attempt(
        &leftover.service.db_conn().unwrap(),
        &leftover.id,
        leftover.attempt,
    );
    leftover
        .service
        .refuse_unsettled_restore_upgrade_unlocked(&leftover.id)
        .await
        .unwrap();
    assert_eq!(
        leftover.deleted(),
        vec![attempt_disk_name(leftover.attempt)]
    );
    assert!(!leftover.attempt_dir_exists());
    assert_eq!(leftover.row().state.lifecycle(), SandboxState::Suspended);
    leftover.shut_down().await;
}

/// A record naming another attempt proves nothing about this one: a row
/// with no pin that bound an earlier upgrade's attempt is still held.
#[tokio::test]
async fn a_record_of_another_attempt_holds_the_row() {
    let leftover = leftover(SandboxState::Started, Some(AttemptDiskState::Committed));
    bind_attempt(
        &leftover.service.db_conn().unwrap(),
        &leftover.id,
        SandboxActivationAttemptId::new(),
    );
    let refused = leftover
        .service
        .refuse_unsettled_restore_upgrade_unlocked(&leftover.id)
        .await
        .unwrap_err();
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
    assert_eq!(leftover.row().state.lifecycle(), SandboxState::Quarantined);
    assert!(leftover.deleted().is_empty());
    assert!(leftover.attempt_dir_exists());
    leftover.shut_down().await;
}

/// A committed attempt over a row that still pins E0, as after a crash past
/// the exchange that recovery compensated, is held. The displaced disk is
/// the only E0 disk left, so nothing's deleted, and nothing loads E0's
/// memory over the E1 disk.
#[tokio::test]
async fn a_committed_attempt_over_a_pinned_e0_row_is_held_and_nothing_is_deleted() {
    let leftover = leftover(SandboxState::Suspended, Some(AttemptDiskState::Committed));
    let refused = leftover
        .service
        .refuse_unsettled_restore_upgrade_unlocked(&leftover.id)
        .await
        .unwrap_err();
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
    assert!(
        refused
            .message()
            .contains(RESTORE_UPGRADE_UNSETTLED_ATTEMPT_DISK)
    );
    let row = leftover.row();
    assert_eq!(row.state.lifecycle(), SandboxState::Quarantined);
    leftover.assert_e0_row(&row, "held");
    assert!(leftover.deleted().is_empty());
    assert!(leftover.attempt_dir_exists());
    assert_eq!(*leftover.disk.lock().unwrap(), AttemptDiskState::Committed);
    assert_eq!(
        *leftover.committed.lock().unwrap(),
        vec![leftover.attempt.as_uuid().hyphenated().to_string()],
        "the commit is repeated, sealing the displaced copy, before the row is held"
    );
    leftover.shut_down().await;
}

/// An uncommitted copy left after its episode was compensated is discarded,
/// and only that one; the retry then passes with E0 as it was.
#[tokio::test]
async fn an_uncommitted_leftover_copy_is_discarded_and_the_retry_passes() {
    let leftover = leftover(SandboxState::Suspended, Some(AttemptDiskState::Pending));
    let refused = leftover
        .service
        .refuse_unsettled_restore_upgrade_unlocked(&leftover.id)
        .await
        .unwrap_err();
    assert_eq!(refused.code(), tonic::Code::Unavailable);
    assert_eq!(
        leftover.deleted(),
        vec![attempt_disk_name(leftover.attempt)]
    );
    assert!(!leftover.attempt_dir_exists());
    leftover
        .service
        .refuse_unsettled_restore_upgrade_unlocked(&leftover.id)
        .await
        .unwrap();
    let row = leftover.row();
    assert_eq!(row.state.lifecycle(), SandboxState::Suspended);
    leftover.assert_e0_row(&row, "discarded");
    leftover.assert_e0_bytes("discarded");
    leftover.shut_down().await;
}

/// A snapshot under an attempt's exact name that the row never recorded
/// staging, such as a read-only one an operator took through the node API
/// before this release, isn't discarded: the row is held and its bytes
/// survive.
#[tokio::test]
async fn an_unstaged_snapshot_under_an_attempt_name_is_held_not_deleted() {
    let leftover = leftover(SandboxState::Suspended, Some(AttemptDiskState::Pending));
    set_staged_attempt(&leftover.service.db.lock().unwrap(), &leftover.id, "");
    let refused = leftover
        .service
        .refuse_unsettled_restore_upgrade_unlocked(&leftover.id)
        .await
        .unwrap_err();
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition, "{refused}");
    assert_eq!(leftover.deleted(), Vec::<String>::new());
    let disk = format!(
        "snapshots/{}/rootfs.ext4",
        attempt_disk_name(leftover.attempt)
    );
    assert_eq!(
        std::fs::read(leftover.sandbox_dir().join(disk)).unwrap(),
        DISPLACED
    );
    let row = leftover.row();
    assert_eq!(row.state.lifecycle(), SandboxState::Quarantined);
    leftover.assert_e0_bytes("unstaged");
    leftover.shut_down().await;
}

/// While the attempt's own activation owns the row, the guard refuses
/// without settling or deleting anything.
#[tokio::test]
async fn an_attempt_still_activating_is_refused_untouched() {
    for disk in [AttemptDiskState::Pending, AttemptDiskState::Committed] {
        let leftover = leftover(SandboxState::Suspended, Some(disk));
        crate::db::begin_activation(
            &leftover.service.db_conn().unwrap(),
            &leftover.id,
            SandboxState::Suspended,
            ActivationKind::ColdStart,
            None,
            Some(leftover.attempt),
        )
        .unwrap()
        .expect("the upgrading cold boot arms its episode");
        let refused = leftover
            .service
            .refuse_unsettled_restore_upgrade_unlocked(&leftover.id)
            .await
            .unwrap_err();
        assert_eq!(refused.code(), tonic::Code::Unavailable, "{disk:?}");
        assert!(leftover.deleted().is_empty(), "{disk:?}");
        assert!(leftover.attempt_dir_exists(), "{disk:?}");
        assert_eq!(
            leftover.row().state.lifecycle(),
            SandboxState::Starting,
            "{disk:?}"
        );
        leftover.assert_e0_bytes(disk.as_str_name());
        leftover.shut_down().await;
    }
}

/// The auto-lifecycle Stop of a suspended row skips over a leftover attempt
/// after settling it, so the next scan doesn't find the same refusal.
#[tokio::test]
async fn an_auto_lifecycle_stop_over_a_leftover_settles_instead_of_wedging() {
    for (disk, settled) in [
        (AttemptDiskState::Committed, SandboxState::Quarantined),
        (AttemptDiskState::Pending, SandboxState::Suspended),
    ] {
        let leftover = leftover(SandboxState::Suspended, Some(disk));
        let stopped = leftover
            .service
            .stop_suspended_for_auto_lifecycle(&leftover.id)
            .await
            .unwrap();
        assert!(!stopped, "{disk:?}");
        let row = leftover.row();
        assert_eq!(row.state.lifecycle(), settled, "{disk:?}");
        leftover.assert_e0_row(&row, disk.as_str_name());
        leftover.assert_e0_bytes(disk.as_str_name());
        if disk == AttemptDiskState::Pending {
            // The next scan finds no leftover and stops the row.
            assert!(
                leftover
                    .service
                    .stop_suspended_for_auto_lifecycle(&leftover.id)
                    .await
                    .unwrap()
            );
            assert_eq!(leftover.row().state.lifecycle(), SandboxState::Stopped);
        }
        leftover.shut_down().await;
    }
}

/// Arm the attempt's episode and request it, as a failed activation does.
fn interrupt(conn: &crate::db::Connection, leftover: &Leftover) {
    let episode = crate::db::begin_activation(
        conn,
        &leftover.id,
        SandboxState::Suspended,
        ActivationKind::ColdStart,
        None,
        Some(leftover.attempt),
    )
    .unwrap()
    .expect("the upgrading cold boot arms its episode");
    crate::db::request_cleanup_episode(
        conn,
        &leftover.id,
        episode.id,
        pplx_space_sandbox_model::SandboxQuarantineReasonCode::RestoreActivationInterrupted,
        "activation interrupted",
    )
    .unwrap();
}

/// An attempt whose episode a failure already requested belongs to the
/// cleanup executor, so the guard refuses without discarding, settling or
/// holding anything.
#[tokio::test]
async fn an_attempt_whose_episode_is_requested_is_refused_untouched() {
    for disk in [AttemptDiskState::Pending, AttemptDiskState::Committed] {
        let leftover = leftover(SandboxState::Suspended, Some(disk));
        interrupt(&leftover.service.db_conn().unwrap(), &leftover);
        let before = crate::db::test_fixtures::database_rows(&leftover.service.db_conn().unwrap());
        let refused = leftover
            .service
            .refuse_unsettled_restore_upgrade_unlocked(&leftover.id)
            .await
            .unwrap_err();
        assert_eq!(refused.code(), tonic::Code::Unavailable, "{disk:?}");
        assert_eq!(
            crate::db::test_fixtures::database_rows(&leftover.service.db_conn().unwrap()),
            before,
            "{disk:?}"
        );
        assert!(leftover.deleted().is_empty(), "{disk:?}");
        assert!(leftover.attempt_dir_exists(), "{disk:?}");
        leftover.assert_e0_bytes(disk.as_str_name());
        leftover.shut_down().await;
    }
}

/// A crash mid-boot leaves the attempt's episode armed under `starting`.
/// Startup recovery runs it as any interrupted activation's keep-filesystem
/// cleanup, which returns the row to `suspended` with E0 pinned and doesn't
/// look at the attempt disk. The next guard then settles the disk before
/// anything pairs E0's memory with it: a committed one holds the row with
/// nothing deleted, and an uncommitted one is discarded.
#[tokio::test]
async fn a_crash_mid_boot_is_caught_after_startup_recovery_compensates() {
    for disk in [AttemptDiskState::Committed, AttemptDiskState::Pending] {
        let leftover = leftover(SandboxState::Suspended, Some(disk));
        let episode = {
            let conn = leftover.service.db_conn().unwrap();
            let episode = crate::db::begin_activation(
                &conn,
                &leftover.id,
                SandboxState::Suspended,
                ActivationKind::ColdStart,
                None,
                Some(leftover.attempt),
            )
            .unwrap()
            .expect("the upgrading cold boot arms its episode");
            // The restart.
            let recovered = crate::db::recover_interrupted_startup_states(&conn).unwrap();
            let record = recovered
                .iter()
                .find(|record| record.id == leftover.id)
                .expect("startup recovery finds the interrupted activation");
            assert!(
                matches!(
                    record.outcome,
                    crate::db::StartupRecoveryOutcome::CleanupRequired {
                        keep_filesystem: true,
                        ..
                    }
                ),
                "{disk:?}"
            );
            episode
        };
        // While the requested episode owns the row, the guard waits.
        let waiting = leftover
            .service
            .refuse_unsettled_restore_upgrade_unlocked(&leftover.id)
            .await
            .unwrap_err();
        assert_eq!(waiting.code(), tonic::Code::Unavailable, "{disk:?}");
        assert!(leftover.deleted().is_empty(), "{disk:?}");
        // The cleanup the recovery dispatched completes as usual.
        crate::db::test_fixtures::complete_cleanup_episode(
            &leftover.service.db_conn().unwrap(),
            &leftover.id,
            episode.id,
        )
        .unwrap()
        .expect("the episode completes");
        let row = leftover.row();
        assert_eq!(row.state.lifecycle(), SandboxState::Suspended, "{disk:?}");
        leftover.assert_e0_row(&row, disk.as_str_name());

        let refused = leftover
            .service
            .refuse_unsettled_restore_upgrade_unlocked(&leftover.id)
            .await
            .unwrap_err();
        let row = leftover.row();
        leftover.assert_e0_row(&row, disk.as_str_name());
        leftover.assert_e0_bytes(disk.as_str_name());
        if disk == AttemptDiskState::Committed {
            assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
            assert_eq!(row.state.lifecycle(), SandboxState::Quarantined);
            assert!(leftover.deleted().is_empty());
            assert!(leftover.attempt_dir_exists());
        } else {
            assert_eq!(refused.code(), tonic::Code::Unavailable);
            assert!(!leftover.attempt_dir_exists());
            leftover
                .service
                .refuse_unsettled_restore_upgrade_unlocked(&leftover.id)
                .await
                .unwrap();
        }
        leftover.shut_down().await;
    }
}

fn write_runtime(snapshot_dir: &std::path::Path, execution: &ExecutionMetadata) {
    std::fs::create_dir_all(snapshot_dir).unwrap();
    std::fs::write(
        snapshot_dir.join("runtime.json"),
        serde_json::to_vec(&SnapshotExecutionMetadata::new(execution.clone()).unwrap()).unwrap(),
    )
    .unwrap();
}

/// A legacy adoption refuses a stale E0 checkpoint under an E1 row a
/// restore upgrade marked, and adopts one the row's environment produced.
#[test]
fn a_superseded_canonical_checkpoint_is_refused_for_adoption() {
    let (e0, e1) = executions();
    let marked = || Ok(true);
    let dir = tempfile::tempdir().unwrap();
    write_runtime(dir.path(), &e0);
    let refused = refuse_superseded_checkpoint(dir.path(), Some(&e1), marked).unwrap_err();
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
    assert!(
        refused
            .message()
            .contains(RESTORE_UPGRADE_SUPERSEDED_CHECKPOINT)
    );
    // An unmarked row binding another environment holds a compatible
    // consumer an ordinary restore selected, not an upgrade's target.
    refuse_superseded_checkpoint(dir.path(), Some(&e1), || Ok(false)).unwrap();
    let unasked = || -> Result<bool, Status> { panic!("this checkpoint needs no marker") };
    refuse_superseded_checkpoint(dir.path(), Some(&e0), unasked).unwrap();
    refuse_superseded_checkpoint(dir.path(), None, unasked).unwrap();
    let unread = tempfile::tempdir().unwrap();
    refuse_superseded_checkpoint(unread.path(), Some(&e1), unasked).unwrap();
    // A `runtime.json` that can't be read or parsed isn't taken for legacy.
    std::fs::create_dir(unread.path().join("runtime.json")).unwrap();
    let unreadable = refuse_superseded_checkpoint(unread.path(), Some(&e1), marked).unwrap_err();
    assert_eq!(unreadable.code(), tonic::Code::Unavailable, "{unreadable}");
    let corrupt = tempfile::tempdir().unwrap();
    std::fs::write(corrupt.path().join("runtime.json"), b"{").unwrap();
    let refused = refuse_superseded_checkpoint(corrupt.path(), Some(&e1), marked).unwrap_err();
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition, "{refused}");
    // Without `runtime.json`, a `snapshot.json` that can't be read or
    // parsed isn't taken for legacy under a marked row either.
    let sidecar = tempfile::tempdir().unwrap();
    std::fs::write(sidecar.path().join("snapshot.json"), b"{").unwrap();
    let refused = refuse_superseded_checkpoint(sidecar.path(), Some(&e1), marked).unwrap_err();
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition, "{refused}");
    let refused = refuse_superseded_checkpoint(sidecar.path(), None, marked).unwrap_err();
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition, "{refused}");
    // Unmarked, it can't be superseded, so it adopts as before.
    refuse_superseded_checkpoint(sidecar.path(), Some(&e1), || Ok(false)).unwrap();
    let failed = refuse_superseded_checkpoint(sidecar.path(), None, || Err(Status::internal("x")));
    assert_eq!(failed.unwrap_err().code(), tonic::Code::Internal);
    let unreadable_sidecar = tempfile::tempdir().unwrap();
    std::fs::create_dir(unreadable_sidecar.path().join("snapshot.json")).unwrap();
    let unreadable =
        refuse_superseded_checkpoint(unreadable_sidecar.path(), Some(&e1), marked).unwrap_err();
    assert_eq!(unreadable.code(), tonic::Code::Unavailable, "{unreadable}");
    refuse_superseded_checkpoint(unreadable_sidecar.path(), Some(&e1), || Ok(false)).unwrap();
    // A version 2 `snapshot.json` without execution metadata isn't legacy.
    let versioned = tempfile::tempdir().unwrap();
    std::fs::write(
        versioned.path().join("snapshot.json"),
        br#"{"version": 2, "sandbox_id": "sandbox-1", "size_bytes": 0, "created_at": "2026-06-13T00:00:00Z",
            "source": {"runtime": "firecracker", "template_id": "template-1"}}"#,
    )
    .unwrap();
    let refused = refuse_superseded_checkpoint(versioned.path(), Some(&e1), marked).unwrap_err();
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition, "{refused}");
    refuse_superseded_checkpoint(versioned.path(), Some(&e1), || Ok(false)).unwrap();
    // A scheduled legacy sidecar holds only its name, type and timestamp, and
    // reads as the legacy environment, which adopts as before.
    let legacy = tempfile::tempdir().unwrap();
    std::fs::write(
        legacy.path().join("snapshot.json"),
        br#"{
            "sandbox_id": "sandbox-1",
            "name": "f-10m-example",
            "type": "full",
            "retention_tier": "10m",
            "timestamp": "2026-06-13T00:00:00Z"
        }"#,
    )
    .unwrap();
    refuse_superseded_checkpoint(legacy.path(), Some(&e1), unasked).unwrap();
}

/// A backup or eviction reupload that's the first operation on a row an
/// upgrade bound to E1 refuses E0's stale canonical checkpoint, and the row
/// stays unpinned.
#[tokio::test]
async fn backup_and_reupload_refuse_a_superseded_canonical_checkpoint() {
    if !crate::service::tests::enter_route_test_process(&[
        (
            "SPACE_INTERNAL_API_ENDPOINT",
            Some(std::ffi::OsStr::new("http://127.0.0.1:9")),
        ),
        (
            "SPACE_INTERNAL_TOKEN",
            Some(std::ffi::OsStr::new("superseded-checkpoint-test")),
        ),
    ]) {
        return;
    }
    let leftover = leftover(SandboxState::Suspended, None);
    let (service, id) = (&leftover.service, leftover.id.clone());
    unpin_over_e0(&leftover);
    bind_attempt(&service.db_conn().unwrap(), &id, leftover.attempt);
    let backup = enqueue_current_instance_backup(service, &id)
        .await
        .unwrap_err();
    let reupload = service
        .reupload_legacy_sandbox_for_eviction(&id)
        .await
        .unwrap_err();
    for (case, refused) in [("backup", backup), ("reupload", reupload)] {
        assert_eq!(refused.code(), tonic::Code::FailedPrecondition, "{case}");
        assert!(
            refused
                .message()
                .contains(RESTORE_UPGRADE_SUPERSEDED_CHECKPOINT),
            "{case}: {refused}"
        );
        let pin = service
            .lookup_sandbox(&id)
            .unwrap()
            .current_local_artifact_id;
        assert_eq!(pin, None, "{case}");
    }
    leftover.shut_down().await;
}

/// Bind E1 over E0's canonical checkpoint with no pin. An upgrade's bind
/// leaves the row so, and so does an ordinary restore that selected a
/// compatible consumer and then failed after a warm restage.
fn unpin_over_e0(leftover: &Leftover) {
    let (e0, e1) = executions();
    write_runtime(&leftover.sandbox_dir().join(LOCAL_SNAPSHOT_DIR), &e0);
    let conn = leftover.service.db_conn().unwrap();
    crate::db::upsert_sandbox_execution_metadata(&conn, &leftover.id, &e1).unwrap();
    conn.execute(
        "UPDATE sandboxes SET current_local_artifact_id = NULL, \
         current_local_artifact_kind = NULL, current_local_artifact_origin = NULL WHERE id = ?1",
        [&leftover.id],
    )
    .unwrap();
}

async fn enqueue_current_instance_backup(
    service: &SandboxManagerService,
    id: &str,
) -> Result<(), Status> {
    service
        .enqueue_artifact_backup(crate::service::activation_support::internal_request(
            crate::proto::EnqueueArtifactBackupRequest {
                sandbox_id: id.to_string(),
                expected_artifact_kind: crate::proto::ArtifactKind::Full as i32,
                source: Some(
                    crate::proto::enqueue_artifact_backup_request::Source::CurrentInstance(
                        crate::proto::CurrentInstanceSource::default(),
                    ),
                ),
            },
        ))
        .await
        .map(drop)
}

/// Without a restore upgrade's marker, a row binding a compatible consumer
/// over its producer's unpinned checkpoint isn't superseded: Start adopts
/// the checkpoint, and backup and reupload aren't refused for it.
#[tokio::test]
async fn an_unmarked_consumer_over_an_unpinned_checkpoint_isnt_superseded() {
    if !crate::service::tests::enter_route_test_process(&[
        (
            "SPACE_INTERNAL_API_ENDPOINT",
            Some(std::ffi::OsStr::new("http://127.0.0.1:9")),
        ),
        (
            "SPACE_INTERNAL_TOKEN",
            Some(std::ffi::OsStr::new("unmarked-consumer-test")),
        ),
    ]) {
        return;
    }
    for surface in ["start", "backup", "reupload"] {
        let leftover = leftover(SandboxState::Suspended, None);
        let (service, id) = (&leftover.service, leftover.id.clone());
        unpin_over_e0(&leftover);
        let result = match surface {
            "start" => {
                let request = crate::proto::StartRequest {
                    sandbox_id: id.clone(),
                    checkpoint: Some(super::super::SUSPEND_CHECKPOINT.to_string()),
                    route_identity: Some(crate::proto::SpaceApiRouteIdentity {
                        execution_generation: Some(7),
                        ..Default::default()
                    }),
                    ..Default::default()
                };
                let mut ctx = super::super::StartSandboxContext::from_request(&request).unwrap();
                service
                    .restore_suspended_checkpoint_start(
                        &request,
                        leftover.row(),
                        &mut ctx,
                        super::super::RestoredSnapshotProvenance::default(),
                        None,
                    )
                    .await
                    .map(drop)
            }
            "backup" => enqueue_current_instance_backup(service, &id).await,
            _ => service
                .reupload_legacy_sandbox_for_eviction(&id)
                .await
                .map(drop),
        };
        if let Err(status) = &result {
            assert!(
                !status
                    .message()
                    .contains(RESTORE_UPGRADE_SUPERSEDED_CHECKPOINT),
                "{surface}: {status}"
            );
        }
        if surface == "start" {
            assert!(
                leftover.row().current_local_artifact_id.is_some(),
                "start adopts the checkpoint: {result:?}"
            );
        }
        leftover.shut_down().await;
    }
}

/// A row that moves before it's held isn't reported held for an operator,
/// and one something else already quarantined is.
#[tokio::test]
async fn a_row_that_moved_isnt_reported_held() {
    let fixture = leftover(SandboxState::Suspended, Some(AttemptDiskState::Committed));
    crate::db::begin_activation(
        &fixture.service.db_conn().unwrap(),
        &fixture.id,
        SandboxState::Suspended,
        ActivationKind::ColdStart,
        None,
        Some(SandboxActivationAttemptId::new()),
    )
    .unwrap()
    .expect("another start arms its episode");
    let refused = fixture
        .service
        .hold_row_read_in(&fixture.id, SandboxState::Suspended, HELD_REASON)
        .unwrap_err();
    assert_eq!(refused.code(), tonic::Code::Unavailable, "{refused}");
    assert!(
        !refused.message().contains("held for an operator"),
        "{refused}"
    );
    assert!(refused.message().contains("moved"), "{refused}");
    assert_eq!(fixture.row().state.lifecycle(), SandboxState::Starting);
    assert!(fixture.deleted().is_empty());
    fixture.assert_e0_bytes("moved");
    fixture.shut_down().await;

    let fixture = leftover(SandboxState::Suspended, Some(AttemptDiskState::Committed));
    fixture.service.hold_row(&fixture.id, HELD_REASON).unwrap();
    assert_eq!(fixture.row().state.lifecycle(), SandboxState::Quarantined);
    fixture.service.hold_row(&fixture.id, HELD_REASON).unwrap();
    fixture.shut_down().await;
}
