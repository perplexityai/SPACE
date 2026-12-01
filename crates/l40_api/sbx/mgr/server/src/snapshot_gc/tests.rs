use super::*;
use crate::db::Connection;
use crate::db::fixture::params;
use std::fs;
use std::io::Write as _;
use std::sync::{Arc, Mutex};
use tempfile::TempDir;

fn open_test_db() -> Connection {
    crate::db::test_conn()
}

fn test_ownership() -> GcOwnership {
    let coordinator = crate::auto_lifecycle::AutoLifecycleCoordinator::default();
    GcOwnership {
        write_gate: crate::service::write_gate::NodeWriteGate::unsealed_for_test(
            coordinator.clone(),
        ),
        coordinator,
        drain: Arc::new(crate::service::drain::DrainState::default()),
        shutdown: CancellationToken::new(),
        node_manager: crate::node_manager_transport::fake::unbound_in_absent_dir(),
    }
}

const TEST_ART_ID: &str = "01939e3e-0000-7000-8000-000000000001";

/// The sandbox the test artifacts belong to. The reaper reads only an
/// artifact's pins, never its owner's row.
const SANDBOX: &str = "01939e3e-0000-7000-8000-0000000000b1";

fn artifact_id(id: &str) -> LocalArtifactId {
    id.parse().unwrap()
}

/// A `ready` artifact no sandbox pins, published as a named snapshot is,
/// with its backup completed when `backed_up`.
fn publish_unpinned_artifact(
    conn: &Connection,
    id: &str,
    sandbox_id: &str,
    local_path: &str,
    backed_up: bool,
) {
    crate::db::publish_named_local_artifact(
        conn,
        sandbox_id,
        artifact_id(id),
        pplx_space_snapshot_model::ArtifactKind::Full,
        &pplx_space_snapshot_model::SnapshotName::parse(format!("d-{id}")).unwrap(),
        local_path,
    )
    .unwrap();
    if backed_up {
        crate::db::mark_local_artifact_backup_completed(conn, id).unwrap();
    }
}

/// A backed-up artifact the paused sandbox `sandbox_id` pins as its current
/// one, as a suspend that rolls back after publishing its capture leaves it.
fn pin_on_paused_sandbox(conn: &Connection, sandbox_id: &str, id: &str, local_path: &str) {
    crate::db::fixture::insert_test_sandbox(conn, sandbox_id, crate::state::SandboxState::Paused);
    let paused = crate::db::read::sandbox(conn, sandbox_id).unwrap().unwrap();
    let suspending = crate::db::begin_suspend(conn, sandbox_id, artifact_id(id)).unwrap();
    let pinned = suspending
        && crate::db::rollback_published_suspend_to_paused(
            conn,
            &paused,
            artifact_id(id),
            local_path,
        )
        .unwrap();
    pinned
        .then_some(())
        .expect("the paused sandbox pins its rolled-back capture");
    crate::db::mark_local_artifact_backup_completed(conn, id).unwrap();
}

/// A backed-up artifact no sandbox pins, created and last touched at the
/// epoch, so any touch or grace window is measured from a known age.
fn insert_backdated_artifact_row(conn: &Connection, id: &str, sandbox_id: &str, local_path: &str) {
    publish_unpinned_artifact(conn, id, sandbox_id, local_path, true);
    conn.execute(
        "UPDATE local_artifacts SET created_at = '0', last_touched_at = '0'
          WHERE local_artifact_id = ?1",
        params![id],
    )
    .unwrap();
}

/// The number of `local_artifacts` rows, decodable or not: the reaper's
/// first discovery page examines every row of a table this small.
fn artifact_row_count(conn: &Connection) -> usize {
    ArtifactScan::default().next_page(conn).unwrap().examined
}

fn make_artifact_dir(root: &TempDir, name: &str, bytes: usize) -> String {
    let path = root.path().join(name);
    fs::create_dir_all(&path).unwrap();
    fs::write(path.join("memory"), vec![0u8; bytes]).unwrap();
    path.to_string_lossy().into_owned()
}

#[test]
fn artifact_size_counts_allocated_blocks_for_sparse_files() {
    let root = TempDir::new().unwrap();
    let artifact_dir = root.path().join("artifact");
    fs::create_dir(&artifact_dir).unwrap();
    let memory_path = artifact_dir.join("memory");
    let mut memory = fs::File::create(&memory_path).unwrap();
    memory.write_all(&[0xA5; 4096]).unwrap();
    memory.set_len(8 * 1024 * 1024).unwrap();
    memory.sync_all().unwrap();

    let metadata = fs::metadata(&memory_path).unwrap();
    let allocated_bytes = metadata.blocks().saturating_mul(512);
    // Linux exercises sparse allocation; APFS can report the full logical size.
    #[cfg(target_os = "linux")]
    assert!(allocated_bytes < metadata.len(), "fixture must be sparse");
    assert_eq!(dir_size_bytes(&artifact_dir), allocated_bytes);
}

fn test_cfg() -> GcConfig {
    GcConfig {
        enabled: true,
        // Always engaged, drain to empty — the fraction-model
        // equivalent of the old 1-byte budget.
        engage_fraction: 0.0,
        target_fraction: 0.0,
        interval: Duration::from_secs(60),
        grace: Duration::from_secs(0),
        idle: Duration::from_secs(0),
    }
}

/// A fully-occupied filesystem snapshot: with `target_fraction`
/// 0 every byte is over target, so the planner wants everything
/// eligible gone.
fn full_disk() -> crate::disk_usage::DiskUsage {
    crate::disk_usage::DiskUsage {
        used_bytes: 1 << 40,
        total_bytes: 1 << 40,
    }
}

/// One corrupt row can't wedge the discovery page: a `last_touched_at` that
/// isn't a timestamp, which no release writes, is retained while its valid
/// sibling is still reaped. Paused, like the sibling reaper tests. A reaped
/// candidate's staging directory is handed to node-manager, which here is an
/// absent socket dialed once. Nothing here reads elapsed time — eligibility is
/// decided from the `now_secs` this test passes in — so the clock only has to
/// not be real.
#[tokio::test(start_paused = true)]
async fn malformed_artifact_times_are_retained_without_blocking_valid_siblings() {
    let conn = open_test_db();
    let tmp = TempDir::new().unwrap();
    let malformed = make_artifact_dir(&tmp, "malformed", 4096);
    let valid = make_artifact_dir(&tmp, "valid", 4096);
    insert_backdated_artifact_row(&conn, TEST_ART_ID, "sbx1", &malformed);
    insert_backdated_artifact_row(
        &conn,
        "01939e3e-0000-7000-8000-000000000002",
        "sbx1",
        &valid,
    );
    // No release writes a non-timestamp; the corrupt row is seeded raw.
    conn.execute(
        "UPDATE local_artifacts SET last_touched_at = 'invalid' WHERE local_artifact_id = ?1",
        [TEST_ART_ID],
    )
    .unwrap();
    let db = crate::db::SharedConnection::new(conn);
    let artifacts = LocalArtifacts::new(db.clone());
    // A timestamp corrupted between planning and execution must also fail closed.
    execute_one(
        &artifacts,
        TEST_ART_ID,
        "sbx1",
        GcEligibility {
            now_secs: now_secs(),
            idle_secs: 3600,
            grace_secs: 60,
        },
    )
    .unwrap_err();
    let report = gc_tick(
        artifacts,
        db,
        test_cfg(),
        now_secs(),
        full_disk(),
        &test_ownership(),
        &mut ArtifactScan::default(),
    )
    .await
    .unwrap();
    assert_eq!(report.deleted, 1);
    assert!(Path::new(&malformed).exists());
    assert!(!Path::new(&valid).exists());
}

/// Bounds the reaper's served node-manager call on real time. The test's
/// clock is paused and auto-advances while the call waits on its socket, so a
/// tokio timeout would fire early.
const NODE_MANAGER_WAIT: std::time::Duration = std::time::Duration::from_secs(30);

/// `future`'s output, or a panic once [`NODE_MANAGER_WAIT`] of real time has
/// passed. The watchdog thread exits as soon as `future` completes.
async fn within_node_manager_wait<F: std::future::Future>(future: F) -> F::Output {
    let (done, finished) = std::sync::mpsc::channel::<()>();
    let (expired, timed_out) = tokio::sync::oneshot::channel::<()>();
    std::thread::spawn(move || {
        if let Err(std::sync::mpsc::RecvTimeoutError::Timeout) =
            finished.recv_timeout(NODE_MANAGER_WAIT)
        {
            let _ = expired.send(());
        }
    });
    let output = tokio::select! {
        output = future => output,
        _ = timed_out => panic!("waited longer than {NODE_MANAGER_WAIT:?} on node-manager"),
    };
    drop(done);
    output
}

/// Backup-completed + idle + not pinned → reaped. The row is gone, and the
/// artifact directory moves to `.gc-pending-<id>` beside it, which
/// node-manager is asked to delete.
#[tokio::test(start_paused = true)]
async fn reaps_idle_uploaded_unpinned_artifact() {
    use pplx_space_node_mgr_client::proto::{
        DeleteCacheArtifactRequest, DeleteCacheArtifactResponse,
    };

    let conn = open_test_db();
    let tmp = TempDir::new().unwrap();
    let path = make_artifact_dir(&tmp, "art1", 4096);
    publish_unpinned_artifact(&conn, TEST_ART_ID, SANDBOX, &path, true);
    crate::db::fixture::insert_test_sandbox(&conn, SANDBOX, crate::state::SandboxState::Suspended);
    let deletions = Arc::new(Mutex::new(Vec::new()));
    let node_manager = crate::node_manager_transport::fake::FakeNodeManager::default()
        .unary("DeleteCacheArtifact", {
            let deletions = Arc::clone(&deletions);
            move |request: DeleteCacheArtifactRequest| {
                deletions.lock().unwrap().push(request.local_path);
                Ok(DeleteCacheArtifactResponse::default())
            }
        })
        .serve();

    let db = crate::db::SharedConnection::new(conn);
    let artifacts = LocalArtifacts::new(db.clone());
    let ownership = GcOwnership {
        node_manager: node_manager.connector(),
        ..test_ownership()
    };
    let mut scan = ArtifactScan::default();
    let report = within_node_manager_wait(gc_tick(
        artifacts,
        db.clone(),
        test_cfg(),
        now_secs(),
        full_disk(),
        &ownership,
        &mut scan,
    ))
    .await
    .unwrap();
    assert!(report.engaged);
    assert_eq!(report.deleted, 1);
    assert!(report.bytes_freed >= 4096);
    assert!(!std::path::Path::new(&path).exists());
    let staging = format!("{}/.gc-pending-{TEST_ART_ID}", tmp.path().display());
    // The fake acknowledges without deleting, so the staging directory stays.
    assert!(std::path::Path::new(&staging).is_dir());
    assert_eq!(*deletions.lock().unwrap(), vec![staging]);
    assert_eq!(node_manager.calls(), vec!["DeleteCacheArtifact".to_owned()]);
    let conn = db.lock().expect("mutex poisoned");
    assert_eq!(artifact_row_count(&conn), 0);
}

/// Below the engage fraction the tick is a no-op even with a
/// fully eligible artifact present — the disk gate decides
/// whether the reaper acts at all, and the expensive planning
/// walk is skipped entirely.
#[tokio::test]
async fn does_not_reap_below_engage_fraction() {
    let conn = open_test_db();
    let tmp = TempDir::new().unwrap();
    let path = make_artifact_dir(&tmp, "art1", 4096);
    publish_unpinned_artifact(&conn, TEST_ART_ID, SANDBOX, &path, true);
    crate::db::fixture::insert_test_sandbox(&conn, SANDBOX, crate::state::SandboxState::Suspended);

    let db = crate::db::SharedConnection::new(conn);
    let artifacts = LocalArtifacts::new(db.clone());
    let mut cfg = test_cfg();
    cfg.engage_fraction = 0.50;
    cfg.target_fraction = 0.40;
    let disk = crate::disk_usage::DiskUsage {
        used_bytes: 30,
        total_bytes: 100,
    };
    let report = gc_tick(
        artifacts,
        db.clone(),
        cfg,
        now_secs(),
        disk,
        &test_ownership(),
        &mut ArtifactScan::default(),
    )
    .await
    .unwrap();
    assert!(!report.engaged);
    assert_eq!(report.deleted, 0);
    assert_eq!(report.candidates_planned, 0);
    assert!(std::path::Path::new(&path).exists());
}

/// Artifact whose `backup_completed_at` is NULL → never reaped,
/// even when idle + not pinned + over budget. The reaper does
/// not key off `jobs.subject_id` (which is `sandbox.id`, not
/// `local_artifact_id`); only the per-artifact marker decides.
#[tokio::test]
async fn does_not_reap_when_backup_not_completed() {
    let conn = open_test_db();
    let tmp = TempDir::new().unwrap();
    let path = make_artifact_dir(&tmp, "art1", 4096);
    publish_unpinned_artifact(&conn, TEST_ART_ID, SANDBOX, &path, false);
    crate::db::fixture::insert_test_sandbox(&conn, SANDBOX, crate::state::SandboxState::Suspended);

    let db = crate::db::SharedConnection::new(conn);
    let artifacts = LocalArtifacts::new(db.clone());
    let report = gc_tick(
        artifacts,
        db.clone(),
        test_cfg(),
        now_secs(),
        full_disk(),
        &test_ownership(),
        &mut ArtifactScan::default(),
    )
    .await
    .unwrap();
    assert_eq!(report.deleted, 0);
    assert!(std::path::Path::new(&path).exists());
}

/// A committed artifact and a suspend rollback predecessor are both retained,
/// even when idle + uploaded + over budget.
#[tokio::test]
async fn does_not_reap_committed_or_suspend_predecessor_pin() {
    let conn = open_test_db();
    let tmp = TempDir::new().unwrap();
    let path = make_artifact_dir(&tmp, "art1", 4096);
    pin_on_paused_sandbox(&conn, SANDBOX, TEST_ART_ID, &path);

    let db = crate::db::SharedConnection::new(conn);
    let artifacts = LocalArtifacts::new(db.clone());
    let report = gc_tick(
        artifacts,
        db.clone(),
        test_cfg(),
        now_secs(),
        full_disk(),
        &test_ownership(),
        &mut ArtifactScan::default(),
    )
    .await
    .unwrap();
    assert_eq!(report.deleted, 0);
    assert!(std::path::Path::new(&path).exists());

    // A re-suspend moves the pin to its predecessor until it publishes.
    crate::db::begin_suspend(&db.lock().unwrap(), SANDBOX, LocalArtifactId::new())
        .unwrap()
        .then_some(())
        .expect("the paused sandbox begins suspending");
    let page = ArtifactScan::default()
        .next_page(&db.lock().unwrap())
        .unwrap();
    assert_eq!(page.artifacts.len(), 1);
    assert!(page.artifacts[0].pinned_current);
    let artifacts = LocalArtifacts::new(db.clone());
    let report = gc_tick(
        artifacts,
        db.clone(),
        test_cfg(),
        now_secs(),
        full_disk(),
        &test_ownership(),
        &mut ArtifactScan::default(),
    )
    .await
    .unwrap();
    assert_eq!(report.deleted, 0);
    assert!(std::path::Path::new(&path).exists());
}

/// Artifact whose last_touched_at is inside the idle window →
/// never reaped, even when uploaded + not pinned + over budget.
#[tokio::test]
async fn does_not_reap_when_not_idle() {
    let conn = open_test_db();
    let tmp = TempDir::new().unwrap();
    let path = make_artifact_dir(&tmp, "art1", 4096);
    let now = now_secs();
    publish_unpinned_artifact(&conn, TEST_ART_ID, SANDBOX, &path, true);
    crate::db::fixture::insert_test_sandbox(&conn, SANDBOX, crate::state::SandboxState::Suspended);

    let db = crate::db::SharedConnection::new(conn);
    let artifacts = LocalArtifacts::new(db.clone());
    let mut cfg = test_cfg();
    cfg.idle = Duration::from_secs(3600);
    let report = gc_tick(
        artifacts,
        db.clone(),
        cfg,
        now,
        full_disk(),
        &test_ownership(),
        &mut ArtifactScan::default(),
    )
    .await
    .unwrap();
    assert_eq!(report.deleted, 0);
    assert!(std::path::Path::new(&path).exists());
}

/// The reaper loop is spawned after other startup tasks. It must
/// not run stuck-state recovery itself: a restore can acquire a
/// legitimate `RestoreLease` first, and resetting that live
/// `restoring` row to `ready` would let delete/GC race the file
/// read. Stuck-state recovery belongs in synchronous startup
/// before lease acquisition is possible.
#[tokio::test]
async fn run_loop_startup_does_not_reset_live_restore_lease() {
    let conn = open_test_db();
    let tmp = TempDir::new().unwrap();
    let path = make_artifact_dir(&tmp, "art-live-restore", 4096);
    pin_on_paused_sandbox(&conn, SANDBOX, TEST_ART_ID, &path);

    let db = crate::db::SharedConnection::new(conn);
    let artifacts = LocalArtifacts::new(db.clone());
    let artifact_id = TEST_ART_ID.parse::<LocalArtifactId>().unwrap();
    let lease = artifacts.check_out_for_restore(artifact_id).unwrap();

    let mut cfg = test_cfg();
    cfg.enabled = false;
    let ownership = test_ownership();
    let shutdown = ownership.shutdown.clone();
    let reaper = run_loop(
        artifacts.clone(),
        db.clone(),
        Arc::new(crate::service::fork_artifact::CopyOperationReservations::default()),
        cfg,
        ownership,
    );
    tokio::pin!(reaper);
    // Enter startup before cancelling: a spawned-but-unpolled loop would not
    // exercise the live-lease regression. Disabled pressure GC still owns
    // periodic orphan recovery, so it must remain pending until shutdown.
    std::future::poll_fn(|cx| {
        assert!(std::future::Future::poll(reaper.as_mut(), cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(5), reaper)
        .await
        .expect("reaper must finish its bounded discovery page after cancellation");

    let restore_attempt = artifacts.check_out_for_restore(artifact_id);
    assert!(
        matches!(
            restore_attempt,
            Err(CheckoutError::NotReady {
                state: crate::local_artifacts::ArtifactState::Restoring,
                ..
            })
        ),
        "reaper startup must not reset a live restore lease"
    );

    drop(lease);
    let _lease_after_drop = artifacts.check_out_for_restore(artifact_id).unwrap();
}

/// Startup sweep discovers `.gc-pending-<uuid>` directories
/// nested under the cache root and ignores unrelated dirs. The
/// actual delete is routed through node-mgr (so subvolumes work
/// too); this unit test only covers the discovery side.
#[test]
fn sweep_discovers_gc_pending_orphans_and_skips_unrelated() {
    let tmp = TempDir::new().unwrap();
    let sandbox_dir = tmp.path().join("sbx-abc/snapshot");
    std::fs::create_dir_all(&sandbox_dir).unwrap();
    let orphan = tmp
        .path()
        .join(format!("sbx-abc/snapshot.gc-pending-{TEST_ART_ID}"));
    std::fs::create_dir_all(&orphan).unwrap();
    std::fs::write(orphan.join("memory"), b"stale").unwrap();
    let snapshots = tmp.path().join("sbx-abc/snapshots");
    std::fs::create_dir_all(&snapshots).unwrap();
    // Staging is only ever a sibling of an artifact: outside the shapes
    // node-mgr can delete, nothing is a candidate or even read.
    let unrelated = tmp.path().join("sbx-abc/instance");
    std::fs::create_dir_all(&unrelated).unwrap();
    std::fs::create_dir(unrelated.join("stray.gc-pending-held")).unwrap();

    // A wide first directory spans pages without growing retained discovery.
    for _ in 0..270 {
        std::fs::create_dir(snapshots.join(format!("item.gc-pending-{}", LocalArtifactId::new())))
            .unwrap();
    }
    // The marker without an artifact id is part of a snapshot's own name.
    std::fs::create_dir(snapshots.join("run.gc-pending-1")).unwrap();
    let outside = TempDir::new().unwrap();
    std::fs::create_dir(outside.path().join("outside.gc-pending-held")).unwrap();
    std::os::unix::fs::symlink(outside.path(), tmp.path().join("escape")).unwrap();
    let active = crate::service::fork_artifact::CopyOperationReservations::default();
    let mut scan = OrphanScan::default();
    let mut found = std::collections::HashSet::new();
    for _ in 0..4 {
        let page = scan
            .next_page(tmp.path(), OrphanKind::GcPending, &active, now_secs())
            .unwrap();
        assert!(page.len() <= crate::db::snapshot_gc::PAGE_SIZE);
        found.extend(page);
    }
    assert_eq!(found.len(), 271);
    assert!(found.contains(&orphan));
    assert!(found.iter().all(|path| path.starts_with(tmp.path())));
}

#[test]
fn gc_pending_reaping_requires_absent_registry_and_pin() {
    let db = crate::db::SharedConnection::new(open_test_db());
    let artifacts = LocalArtifacts::new(db.clone());
    let root = TempDir::new().unwrap();
    let path = root
        .path()
        .join(format!("snapshot.gc-pending-{TEST_ART_ID}"));
    fs::create_dir(&path).unwrap();
    assert!(gc_pending_is_unowned(&artifacts, &path));
    assert!(!gc_pending_is_unowned(
        &artifacts,
        &root.path().join("snapshot.gc-pending-invalid")
    ));
    publish_unpinned_artifact(&db.lock().unwrap(), TEST_ART_ID, SANDBOX, "/missing", false);
    for state in ["ready", "restoring", "deleting"] {
        let lease: Option<Box<dyn std::any::Any>> = match state {
            "restoring" => Some(Box::new(
                artifacts
                    .check_out_for_restore(artifact_id(TEST_ART_ID))
                    .unwrap(),
            )),
            "deleting" => Some(Box::new(
                artifacts
                    .check_out_for_delete(artifact_id(TEST_ART_ID))
                    .unwrap(),
            )),
            _ => None,
        };
        assert!(!gc_pending_is_unowned(&artifacts, &path), "{state}");
        drop(lease);
    }
    artifacts
        .check_out_for_delete(artifact_id(TEST_ART_ID))
        .unwrap()
        .commit()
        .unwrap();
    // A pin whose row is gone retains the staging.
    pin_on_paused_sandbox(&db.lock().unwrap(), SANDBOX, TEST_ART_ID, "/missing");
    db.lock()
        .unwrap()
        .execute(
            "DELETE FROM local_artifacts WHERE local_artifact_id = ?1",
            [TEST_ART_ID],
        )
        .unwrap();
    assert!(
        !gc_pending_is_unowned(&artifacts, &path),
        "dangling pin retains evidence"
    );
    crate::db::delete_sandbox(&db.lock().unwrap(), SANDBOX).unwrap();
    assert!(
        gc_pending_is_unowned(&artifacts, &path),
        "completed cleanup releases evidence"
    );
    db.lock()
        .unwrap()
        .execute("DROP TABLE local_artifacts", [])
        .unwrap();
    assert!(
        !gc_pending_is_unowned(&artifacts, &path),
        "database errors retain evidence"
    );
    assert!(path.exists());
}

/// Race re-check: candidate selected by the planner with stale
/// last_touched_at, then bumped to "now" between plan and
/// execute. The execute_one re-check inside the txn must skip
/// the delete and surface the not_idle reason.
#[test]
fn sweep_discovers_stale_fork_copy_operations_in_the_produced_layout() {
    let tmp = TempDir::new().unwrap();
    let sandbox_cache_root = tmp.path().join("firecracker/sandboxes");
    let current = crate::service::fork_artifact::copy_staging_root_under(&sandbox_cache_root)
        .join("current-operation");
    let wrong_anchor = crate::service::fork_artifact::copy_staging_root_under(tmp.path())
        .join("wrong-anchor-operation");
    let unrelated = tmp.path().join("keep/current-operation");
    let misleading = tmp.path().join("keep/.fork-copies/unrelated-operation");
    std::fs::create_dir_all(&current).unwrap();
    std::fs::create_dir_all(&wrong_anchor).unwrap();
    std::fs::create_dir_all(&unrelated).unwrap();
    std::fs::create_dir_all(&misleading).unwrap();
    let now = now_secs().saturating_add(FORK_COPY_ORPHAN_MIN_AGE_SECS + 1);

    let mut orphans = OrphanScan::default()
        .next_page(
            &crate::service::fork_artifact::copy_staging_root_under(&sandbox_cache_root),
            OrphanKind::ForkCopy,
            &crate::service::fork_artifact::CopyOperationReservations::default(),
            now,
        )
        .unwrap();
    orphans.sort();
    assert_eq!(orphans.len(), 1);
    assert!(
        orphans
            .iter()
            .any(|path| path.ends_with("current-operation"))
    );
    assert!(
        !orphans
            .iter()
            .any(|path| path.to_string_lossy().contains("wrong-anchor"))
    );
    assert!(
        !orphans
            .iter()
            .any(|path| path.to_string_lossy().contains("/keep/"))
    );
}

#[test]
fn stale_fork_copy_is_rechecked_for_activity_before_delete() {
    let active = Arc::new(crate::service::fork_artifact::CopyOperationReservations::default());
    let path = std::path::PathBuf::from("/space/cache/.fork-copies/operation");

    let guard = crate::service::fork_artifact::ActiveCopyOperation::register(
        Arc::clone(&active),
        path.clone(),
    )
    .unwrap();
    assert!(
        crate::service::fork_artifact::CopyOperationDeleteLease::acquire(
            Arc::clone(&active),
            path.clone(),
        )
        .is_none()
    );
    drop(guard);
    assert!(
        crate::service::fork_artifact::CopyOperationDeleteLease::acquire(active, path).is_some()
    );
}

#[tokio::test]
async fn completed_restore_after_planning_still_honors_grace_when_idle_is_zero() {
    let conn = open_test_db();
    let tmp = TempDir::new().unwrap();
    let path = make_artifact_dir(&tmp, "art1", 4096);
    insert_backdated_artifact_row(&conn, TEST_ART_ID, SANDBOX, &path);
    crate::db::fixture::insert_test_sandbox(&conn, SANDBOX, crate::state::SandboxState::Suspended);
    let now = now_secs();
    let observed = ArtifactScan::default().next_page(&conn).unwrap();
    assert_eq!(observed.artifacts[0].last_touched_at_secs, 0);
    let db = crate::db::SharedConnection::new(conn);
    let artifacts = LocalArtifacts::new(db.clone());
    artifacts
        .check_out_for_restore(TEST_ART_ID.parse().unwrap())
        .unwrap()
        .release()
        .unwrap();
    let (outcome, staging) = execute_one(
        &artifacts,
        TEST_ART_ID,
        SANDBOX,
        GcEligibility {
            now_secs: now,
            idle_secs: 0,
            grace_secs: 3600,
        },
    )
    .unwrap();
    assert_eq!(outcome, EvictionOutcome::SkippedNotIdleAtExecute);
    assert!(staging.is_none(), "skip path must not return a staging dir");
    assert!(std::path::Path::new(&path).exists());
}

#[tokio::test(start_paused = true)]
async fn gc_defers_to_publication_staging_drain_and_shutdown_ownership() {
    let conn = open_test_db();
    let tmp = TempDir::new().unwrap();
    let path = make_artifact_dir(&tmp, "artifact", 4096);
    publish_unpinned_artifact(&conn, TEST_ART_ID, SANDBOX, &path, true);
    let db = crate::db::SharedConnection::new(conn);
    let artifacts = LocalArtifacts::new(db.clone());
    let ownership = test_ownership();
    for artifact in [true, false] {
        let guard: Box<dyn Send> = if artifact {
            Box::new(
                ownership
                    .write_gate
                    .lock_for_read(SANDBOX, crate::service::write_gate::Reader::Test)
                    .await,
            )
        } else {
            Box::new(
                ownership
                    .coordinator
                    .staging_lock(SANDBOX)
                    .lock_owned()
                    .await,
            )
        };
        let report = gc_tick(
            artifacts.clone(),
            db.clone(),
            test_cfg(),
            now_secs(),
            full_disk(),
            &ownership,
            &mut ArtifactScan::default(),
        )
        .await
        .unwrap();
        assert_eq!(report.deleted, 0);
        assert_eq!(report.skipped_not_ready, 1);
        assert!(Path::new(&path).exists());
        drop(guard);
    }
    let closed = GcOwnership {
        coordinator: ownership.coordinator.clone(),
        write_gate: ownership.write_gate.clone(),
        drain: crate::service::tests::closed_drain_for_test(),
        shutdown: CancellationToken::new(),
        node_manager: ownership.node_manager.clone(),
    };
    let report = gc_tick(
        artifacts.clone(),
        db.clone(),
        test_cfg(),
        now_secs(),
        full_disk(),
        &closed,
        &mut ArtifactScan::default(),
    )
    .await
    .unwrap();
    assert_eq!(report.deleted, 0);
    assert!(Path::new(&path).exists());
    ownership.shutdown.cancel();
    let report = gc_tick(
        artifacts.clone(),
        db.clone(),
        test_cfg(),
        now_secs(),
        full_disk(),
        &ownership,
        &mut ArtifactScan::default(),
    )
    .await
    .unwrap();
    assert_eq!(report.deleted, 0);
    assert!(Path::new(&path).exists());
    let report = gc_tick(
        artifacts,
        db,
        test_cfg(),
        now_secs(),
        full_disk(),
        &test_ownership(),
        &mut ArtifactScan::default(),
    )
    .await
    .unwrap();
    assert_eq!(report.deleted, 1);
    assert!(!Path::new(&path).exists());
}

/// Once the rename has moved the bytes out of `local_path`, a failed row
/// commit must leave the row `deleting`, never `ready`: a ready row would
/// advertise a missing path while its row keeps the orphan sweep off the
/// staging directory. Startup recovery then finishes the delete. A failure
/// before the rename leaves the bytes in place and must roll back to `ready`.
#[test]
fn row_commit_failure_after_the_rename_is_finished_by_startup_recovery() {
    // (case, bytes at local_path, staging already occupied, bytes still at
    // local_path afterwards, state after the failed attempt, rows startup
    // recovery finishes)
    for (case, present, staging_occupied, kept, expected_state, finished) in [
        ("rename refused", true, true, true, "ready", 0),
        ("renamed, commit failed", true, false, false, "deleting", 1),
        (
            "already gone, commit failed",
            false,
            false,
            false,
            "deleting",
            1,
        ),
    ] {
        let conn = open_test_db();
        let tmp = TempDir::new().unwrap();
        let path = tmp.path().join("art1").to_string_lossy().into_owned();
        if present {
            make_artifact_dir(&tmp, "art1", 4096);
        }
        let staging = format!("{}/.gc-pending-{TEST_ART_ID}", tmp.path().display());
        if staging_occupied {
            fs::create_dir_all(&staging).unwrap();
            fs::write(Path::new(&staging).join("occupant"), b"x").unwrap();
        }
        publish_unpinned_artifact(&conn, TEST_ART_ID, SANDBOX, &path, true);
        crate::db::fixture::insert_test_sandbox(
            &conn,
            SANDBOX,
            crate::state::SandboxState::Suspended,
        );
        conn.execute_batch(
            "CREATE TEMP TRIGGER refuse_artifact_delete BEFORE DELETE ON local_artifacts
             BEGIN SELECT RAISE(ABORT, 'injected row commit failure'); END;",
        )
        .unwrap();
        let db = crate::db::SharedConnection::new(conn);
        let artifacts = LocalArtifacts::new(db.clone());

        execute_one(
            &artifacts,
            TEST_ART_ID,
            SANDBOX,
            GcEligibility {
                now_secs: now_secs(),
                idle_secs: 0,
                grace_secs: 0,
            },
        )
        .unwrap_err();
        let (_, state) = crate::db::local_artifact_leases::artifact_path_and_state(
            &db.lock().unwrap(),
            TEST_ART_ID,
        )
        .unwrap()
        .unwrap();
        assert_eq!(state, expected_state, "{case}");
        assert_eq!(Path::new(&path).exists(), kept, "{case}");

        db.lock()
            .unwrap()
            .execute_batch("DROP TRIGGER refuse_artifact_delete")
            .unwrap();
        let recovery = artifacts.recover_stuck_states().unwrap();
        assert_eq!(recovery.deleting_finished, finished, "{case}");
        assert_eq!(recovery.total(), finished, "{case}");
        let row = artifacts.get(TEST_ART_ID.parse().unwrap()).unwrap();
        assert_eq!(row.is_none(), finished == 1, "{case}");
    }
}

/// Node-manager deletes some snapshot trees entry by entry, so a delete can
/// fail partway. A named delete stages the bytes as the reaper does and hands
/// the staging back, so such a failure in its caller's staging delete (this
/// module's `delete_gc_staging`) leaves part of the tree in
/// `.gc-pending-<id>`, never at `local_path`; with its row gone, this module's
/// orphan sweep reclaims it.
#[tokio::test]
async fn named_delete_failing_partway_leaves_staging_for_the_orphan_sweep() {
    use crate::local_artifacts::NamedSnapshotDelete;
    use pplx_space_node_mgr_client::proto::{
        DeleteCacheArtifactRequest, DeleteCacheArtifactResponse,
    };
    use pplx_space_sandbox_model::SandboxId;
    use pplx_space_snapshot_model::{ArtifactKind, SnapshotName};

    const NAME: &str = "d-user-partial";
    let root = TempDir::new().unwrap();
    let cache_root = root.path().to_str().unwrap().to_owned();
    let sandbox = SandboxId::new().to_string();
    let local_path =
        pplx_space_host_layout::paths::sandbox_snapshot_dir_in(&cache_root, &sandbox, NAME);
    fs::create_dir_all(Path::new(&local_path).join("nested")).unwrap();
    for file in ["memory", "vmstate", "nested/rootfs"] {
        fs::write(Path::new(&local_path).join(file), file).unwrap();
    }
    let conn = open_test_db();
    crate::db::fixture::insert_test_sandbox(&conn, &sandbox, crate::state::SandboxState::Stopped);
    let db = crate::db::SharedConnection::new(conn);
    let artifacts = LocalArtifacts::new(db.clone());
    let id = LocalArtifactId::new();
    artifacts
        .publish_named_snapshot(
            &sandbox,
            id,
            ArtifactKind::Disk,
            &SnapshotName::parse(NAME).unwrap(),
            &local_path,
        )
        .unwrap();
    let staging = format!("{cache_root}/{sandbox}/snapshots/.gc-pending-{id}");
    // The first delete removes one file of the tree and one of its directory,
    // then fails; later ones delete the whole path.
    let deletions = Arc::new(Mutex::new(Vec::new()));
    let node_manager = crate::node_manager_transport::fake::FakeNodeManager::default()
        .unary("DeleteCacheArtifact", {
            let (deletions, root) = (Arc::clone(&deletions), root.path().to_owned());
            move |request: DeleteCacheArtifactRequest| {
                let path = Path::new(&request.local_path);
                assert!(path.starts_with(&root));
                let mut deletions = deletions.lock().unwrap();
                deletions.push(request.local_path.clone());
                if deletions.len() == 1 {
                    fs::remove_file(path.join("memory")).unwrap();
                    fs::remove_file(path.join("nested/rootfs")).unwrap();
                    return Err(tonic::Status::deadline_exceeded("injected partial delete"));
                }
                fs::remove_dir_all(path).unwrap();
                Ok(DeleteCacheArtifactResponse { was_present: true })
            }
        })
        .serve();

    let result = artifacts
        .delete_named_snapshot(&sandbox, NAME, &local_path, async {
            Err(tonic::Status::internal("never deleted in place"))
        })
        .await;
    let NamedSnapshotDelete::Deleted {
        staging: Some(handed),
    } = result
    else {
        panic!("expected the staging back, got {result:?}");
    };
    assert_eq!(handed, staging);
    let mut client = node_manager.connector().lazy();
    delete_gc_staging(&mut client, &handed, "test", NAME)
        .await
        .unwrap_err();

    assert!(artifacts.get(id).unwrap().is_none());
    assert!(!Path::new(&local_path).exists());
    assert_eq!(
        fs::read(Path::new(&staging).join("vmstate")).unwrap(),
        b"vmstate"
    );
    assert!(!Path::new(&staging).join("memory").exists());

    let ownership = GcOwnership {
        node_manager: node_manager.connector(),
        ..test_ownership()
    };
    sweep_orphans(
        &mut OrphanScan::default(),
        OrphanKind::GcPending,
        root.path(),
        &artifacts,
        Arc::new(crate::service::fork_artifact::CopyOperationReservations::default()),
        &ownership,
    )
    .await;

    assert_eq!(
        *deletions.lock().unwrap(),
        vec![staging.clone(), staging.clone()]
    );
    assert!(!Path::new(&staging).exists());
}

/// The sweep reclaims unowned staging in both shapes: the fixed-length
/// `.gc-pending-<id>` and `<name>.gc-pending-<id>`, which an earlier version
/// left, beside a suspend artifact and inside `snapshots/`. Staging whose row
/// still exists is kept, and so is a snapshot whose name contains the marker
/// with no artifact id after it.
#[tokio::test]
async fn orphan_sweep_reclaims_staging_in_either_shape() {
    use pplx_space_node_mgr_client::proto::{
        DeleteCacheArtifactRequest, DeleteCacheArtifactResponse,
    };

    let root = TempDir::new().unwrap();
    let sandbox = root.path().join("01939e3e-0000-7000-8000-0000000000aa");
    fs::create_dir_all(sandbox.join("snapshots")).unwrap();
    let ids: Vec<LocalArtifactId> = (0..5).map(|_| LocalArtifactId::new()).collect();
    let unowned = [
        sandbox.join(format!(".gc-pending-{}", ids[0])),
        sandbox.join(format!("snapshot.gc-pending-{}", ids[1])),
        sandbox.join(format!("snapshots/.gc-pending-{}", ids[2])),
        sandbox.join(format!(
            "snapshots/d-1m-20260101T000000Z.gc-pending-{}",
            ids[3]
        )),
    ];
    let owned = sandbox.join(format!("snapshots/.gc-pending-{}", ids[4]));
    let ordinary = sandbox.join("snapshots/run.gc-pending-1");
    for dir in unowned.iter().chain([&owned, &ordinary]) {
        fs::create_dir(dir).unwrap();
        fs::write(dir.join("memory"), b"staged").unwrap();
    }
    let conn = open_test_db();
    publish_unpinned_artifact(&conn, &ids[4].to_string(), "sbx-owned", "/missing", false);
    let artifacts = LocalArtifacts::new(crate::db::SharedConnection::new(conn));
    let deletions = Arc::new(Mutex::new(Vec::new()));
    let node_manager = crate::node_manager_transport::fake::FakeNodeManager::default()
        .unary("DeleteCacheArtifact", {
            let (deletions, root) = (Arc::clone(&deletions), root.path().to_owned());
            move |request: DeleteCacheArtifactRequest| {
                assert!(Path::new(&request.local_path).starts_with(&root));
                fs::remove_dir_all(&request.local_path).unwrap();
                deletions.lock().unwrap().push(request.local_path);
                Ok(DeleteCacheArtifactResponse { was_present: true })
            }
        })
        .serve();
    let ownership = GcOwnership {
        node_manager: node_manager.connector(),
        ..test_ownership()
    };

    sweep_orphans(
        &mut OrphanScan::default(),
        OrphanKind::GcPending,
        root.path(),
        &artifacts,
        Arc::new(crate::service::fork_artifact::CopyOperationReservations::default()),
        &ownership,
    )
    .await;

    let mut deleted = deletions.lock().unwrap().clone();
    deleted.sort();
    let mut expected: Vec<String> = unowned
        .iter()
        .map(|dir| dir.to_string_lossy().into_owned())
        .collect();
    expected.sort();
    assert_eq!(deleted, expected);
    assert!(unowned.iter().all(|dir| !dir.exists()));
    assert!(owned.join("memory").exists());
    assert!(ordinary.join("memory").exists());
}

/// The reaper evicts artifacts whose names are as long as a filename can be:
/// staging has a fixed-length name, where `<name>.gc-pending-<id>` would fail
/// the rename with ENAMETOOLONG from 208 bytes and leave the artifact
/// unevictable.
#[test]
fn reaper_evicts_artifacts_whose_names_are_long() {
    for length in [207, 208, 255] {
        let conn = open_test_db();
        let tmp = TempDir::new().unwrap();
        let name = format!("d-{}", "x".repeat(length - 2));
        let path = make_artifact_dir(&tmp, &name, 4096);
        publish_unpinned_artifact(&conn, TEST_ART_ID, SANDBOX, &path, true);
        crate::db::fixture::insert_test_sandbox(
            &conn,
            SANDBOX,
            crate::state::SandboxState::Suspended,
        );
        let artifacts = LocalArtifacts::new(crate::db::SharedConnection::new(conn));

        let (outcome, staging) = execute_one(
            &artifacts,
            TEST_ART_ID,
            SANDBOX,
            GcEligibility {
                now_secs: now_secs(),
                idle_secs: 0,
                grace_secs: 0,
            },
        )
        .unwrap_or_else(|error| panic!("{length} bytes: {error}"));

        let expected = format!("{}/.gc-pending-{TEST_ART_ID}", tmp.path().display());
        assert_eq!(outcome, EvictionOutcome::Deleted, "{length} bytes");
        assert_eq!(
            staging.as_deref(),
            Some(expected.as_str()),
            "{length} bytes"
        );
        assert!(!Path::new(&path).exists(), "{length} bytes");
        assert!(
            Path::new(&expected).join("memory").exists(),
            "{length} bytes"
        );
        assert!(
            artifacts
                .get(TEST_ART_ID.parse().unwrap())
                .unwrap()
                .is_none()
        );
    }
}

#[test]
fn orphan_scan_reopens_listings_across_pages_without_stale_enoent_warnings() {
    use std::io::Write;
    use std::sync::{Arc, Mutex};
    use tracing_subscriber::fmt::MakeWriter;

    #[derive(Clone, Default)]
    struct LogBuffer(Arc<Mutex<Vec<u8>>>);
    struct LogWriter(Arc<Mutex<Vec<u8>>>);
    impl Write for LogWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0
                .lock()
                .map_err(|err| std::io::Error::other(err.to_string()))?
                .extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    impl<'a> MakeWriter<'a> for LogBuffer {
        type Writer = LogWriter;
        fn make_writer(&'a self) -> Self::Writer {
            LogWriter(Arc::clone(&self.0))
        }
    }

    let tmp = TempDir::new().unwrap();
    for i in 0..80 {
        let sbx = tmp.path().join(format!("sbx-{i:03}"));
        fs::create_dir_all(sbx.join("instance")).unwrap();
        fs::write(sbx.join("metadata.json"), b"{}").unwrap();
    }
    let surviving_orphan = tmp
        .path()
        .join(format!("sbx-079/.gc-pending-{}", LocalArtifactId::new()));
    fs::create_dir_all(&surviving_orphan).unwrap();

    let fork_root = crate::service::fork_artifact::copy_staging_root_under(tmp.path());
    for i in 0..150 {
        fs::create_dir_all(fork_root.join(format!("op-{i:03}"))).unwrap();
    }

    let logs = LogBuffer::default();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .with_ansi(false)
        .with_writer(logs.clone())
        .finish();
    let active = crate::service::fork_artifact::CopyOperationReservations::default();
    let stale_now = now_secs().saturating_add(FORK_COPY_ORPHAN_MIN_AGE_SECS + 1);

    let (gc_found, fork_found) = tracing::subscriber::with_default(subscriber, || {
        let mut gc_scan = OrphanScan::default();
        let mut gc_found = std::collections::HashSet::new();
        gc_found.extend(
            gc_scan
                .next_page(tmp.path(), OrphanKind::GcPending, &active, stale_now)
                .unwrap(),
        );

        let mut fork_scan = OrphanScan::default();
        let mut fork_found = std::collections::HashSet::new();
        fork_found.extend(
            fork_scan
                .next_page(&fork_root, OrphanKind::ForkCopy, &active, stale_now)
                .unwrap(),
        );

        // Delete directories between pages and create new ones that sort after the cursor.
        for i in 0..79 {
            fs::remove_dir_all(tmp.path().join(format!("sbx-{i:03}"))).unwrap();
        }
        let added_orphan = tmp.path().join(format!(
            "sbx-080/snapshots/.gc-pending-{}",
            LocalArtifactId::new()
        ));
        fs::create_dir_all(&added_orphan).unwrap();

        for i in 0..149 {
            fs::remove_dir_all(fork_root.join(format!("op-{i:03}"))).unwrap();
        }
        let added_fork = fork_root.join("op-150");
        fs::create_dir_all(&added_fork).unwrap();

        let next_gc_page: std::collections::HashSet<_> = gc_scan
            .next_page(tmp.path(), OrphanKind::GcPending, &active, stale_now)
            .unwrap()
            .into_iter()
            .collect();
        let next_fork_page: std::collections::HashSet<_> = fork_scan
            .next_page(&fork_root, OrphanKind::ForkCopy, &active, stale_now)
            .unwrap()
            .into_iter()
            .collect();

        assert_eq!(
            next_gc_page,
            std::collections::HashSet::from([surviving_orphan.clone(), added_orphan])
        );
        assert_eq!(
            next_fork_page,
            std::collections::HashSet::from([fork_root.join("op-149"), added_fork])
        );
        gc_found.extend(next_gc_page);
        fork_found.extend(next_fork_page);
        (gc_found, fork_found)
    });

    assert!(gc_found.contains(&surviving_orphan));
    assert!(fork_found.contains(&fork_root.join("op-149")));
    let output = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
    assert!(
        output.is_empty(),
        "expected no WARN logs for entries removed between pages, got:\n{output}"
    );
}
