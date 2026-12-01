use crate::db::Connection;
use crate::db::fixture::params;
use pplx_space_sandbox_model::SandboxId;

use super::*;

struct GcReadRace {
    started: std::sync::mpsc::Sender<()>,
    finished: std::sync::mpsc::Receiver<()>,
}

thread_local! {
    static GC_READ_RACE: std::cell::RefCell<Option<GcReadRace>> = const { std::cell::RefCell::new(None) };
}

fn race_restore_release_at_gc_read(event: crate::db::fixture::TraceEvent<'_>) {
    if let crate::db::fixture::TraceEvent::Row(statement) = event
        && statement
            .sql()
            .starts_with("SELECT created_at, COALESCE(last_touched_at, created_at)")
    {
        GC_READ_RACE.with(|race| {
            if let Some(race) = race.take() {
                race.started.send(()).unwrap();
                race.finished
                    .recv_timeout(std::time::Duration::from_secs(5))
                    .unwrap();
            }
        });
    }
}

fn open_test_db() -> Connection {
    crate::db::test_conn()
}

/// An unpinned, unbacked artifact of `sandbox_id`, which need not have a
/// sandbox row: a named publication that lost the race with its sandbox's
/// delete is left that way.
fn insert_row(conn: &Connection, id: &str, sandbox_id: &str, local_path: &str) {
    crate::db::publish_named_local_artifact(
        conn,
        sandbox_id,
        artifact_id(id),
        ArtifactKind::Full,
        &SnapshotName::parse(format!("f-{id}")).unwrap(),
        local_path,
    )
    .unwrap();
}

fn artifact_id(s: &str) -> LocalArtifactId {
    s.parse().unwrap()
}

/// A `suspended` sandbox pinning `artifact`, published at `local_path` by
/// its suspend.
fn insert_suspended_pinning(
    conn: &Connection,
    sandbox_id: SandboxId,
    artifact: LocalArtifactId,
    local_path: &str,
) -> String {
    let id = sandbox_id.to_string();
    crate::db::fixture::insert_test_sandbox(conn, &id, crate::state::SandboxState::Paused);
    if !crate::db::begin_suspend(conn, &id, artifact).unwrap() {
        panic!("{id} was not paused to suspend");
    }
    crate::db::complete_row_intent_cleanup_for_job(
        conn,
        &id,
        crate::db::CleanupCompletion::MarkSuspended,
        Some((artifact, local_path)),
        None,
        None,
    )
    .unwrap();
    if crate::db::get_sandbox(conn, &id).unwrap().unwrap().state
        != crate::state::SandboxStatus::from(crate::state::SandboxState::Suspended)
    {
        panic!("{id}: the suspend completion wrote nothing");
    }
    id
}

/// A `stopped` sandbox pinning the disk `artifact` its Stop published at
/// `local_path`.
fn insert_stopped_pinning(
    conn: &Connection,
    sandbox_id: SandboxId,
    artifact: LocalArtifactId,
    local_path: &str,
) -> String {
    let id = sandbox_id.to_string();
    crate::db::fixture::insert_test_sandbox(conn, &id, crate::state::SandboxState::Started);
    crate::db::test_fixtures::state_write_fixtures::admit_stop(conn, &id);
    crate::db::publish_stopped_artifact(
        conn,
        &id,
        sandbox_row(conn, &id).node_execution_id,
        artifact,
        local_path,
    )
    .unwrap();
    id
}

/// The row a Stop reads its execution from before it publishes the disk.
fn sandbox_row(conn: &Connection, id: &str) -> crate::db::SandboxRow {
    crate::db::read::sandbox(conn, id).unwrap().unwrap()
}

/// Replace the disk pin of `stopped` with a freshly published `artifact`, as
/// a snapshot rollback drops the pin and a later Stop publishes the rewritten
/// disk. The earlier artifact keeps its row, unpinned.
fn republish_stopped(
    conn: &Connection,
    stopped: &str,
    artifact: LocalArtifactId,
    local_path: &str,
) {
    if !crate::db::drop_stopped_artifact_pin(conn, stopped).unwrap() {
        panic!("{stopped} pinned nothing to drop");
    }
    crate::db::publish_stopped_artifact(
        conn,
        stopped,
        sandbox_row(conn, stopped).node_execution_id,
        artifact,
        local_path,
    )
    .unwrap();
}

#[test]
fn gc_checkout_serializes_eligibility_with_a_concurrent_restore_release() {
    let root = tempfile::TempDir::new().unwrap();
    let path = root.path().join("artifacts.db");
    crate::db::create_test_schema_on_disk(&path);
    let mut conn = Connection::open_at(&path).unwrap();
    conn.pragma_update(None, "journal_mode", "WAL").unwrap();
    let id = "01939e3e-1111-7000-8000-000000000001";
    insert_row(&conn, id, "sbx", "/artifact");
    crate::db::mark_local_artifact_backup_completed(&conn, id).unwrap();
    let competing = Connection::open_at(&path).unwrap();
    competing.busy_timeout(std::time::Duration::ZERO).unwrap();
    let competing_store = LocalArtifacts::new(crate::db::SharedConnection::new(competing));
    let restore = competing_store
        .check_out_for_restore(artifact_id(id))
        .unwrap();
    let (start_tx, start_rx) = std::sync::mpsc::channel();
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    GC_READ_RACE.with(|race| {
        *race.borrow_mut() = Some(GcReadRace {
            started: start_tx,
            finished: done_rx,
        })
    });
    conn.trace_v2(
        crate::db::fixture::TraceEventCodes::SQLITE_TRACE_ROW,
        Some(race_restore_release_at_gc_read),
    )
    .unwrap();
    let store = LocalArtifacts::new(crate::db::SharedConnection::new(conn));
    let writer = std::thread::spawn(move || {
        start_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .unwrap();
        let result = restore.release();
        done_tx.send(()).unwrap();
        result
    });
    let checkout = store.check_out_for_gc(
        artifact_id(id),
        "sbx",
        // An hour after the publication: old enough for the grace period.
        GcEligibility {
            now_secs: crate::auto_lifecycle::now_secs() + 3600,
            idle_secs: 0,
            grace_secs: 60,
        },
    );
    assert!(matches!(
        checkout,
        Err(CheckoutError::NotReady {
            state: ArtifactState::Restoring,
            ..
        })
    ));
    assert!(matches!(writer.join().unwrap(), Err(error) if error.is_database_busy()));
    assert!(
        GC_READ_RACE.with(|race| race.borrow().is_none()),
        "the competing writer must run at the eligibility read"
    );
}

#[test]
fn gc_checkout_requires_current_backup_pin_and_time_evidence() {
    use crate::db::test_fixtures::state_write_fixtures::apply_edge;

    let conn = open_test_db();
    let id = "01939e3e-1111-7000-8000-000000000001";
    let sbx = insert_suspended_pinning(&conn, SandboxId::new(), artifact_id(id), "/artifact");
    let shared = crate::db::SharedConnection::new(conn);
    let store = LocalArtifacts::new(shared.clone());
    let eligibility = |now_secs| GcEligibility {
        now_secs,
        idle_secs: 0,
        grace_secs: 60,
    };
    assert!(matches!(
        store
            .check_out_for_gc(artifact_id(id), &sbx, eligibility(100))
            .unwrap(),
        GcDeleteCheckout::Pinned
    ));
    assert!(matches!(
        store.check_out_for_delete(artifact_id(id)),
        Err(CheckoutError::Pinned(pinned)) if pinned == artifact_id(id)
    ));
    let (_, state) =
        crate::db::local_artifact_leases::artifact_path_and_state(&shared.lock().unwrap(), id)
            .unwrap()
            .unwrap();
    assert_eq!(state, "ready");
    // Restore, pause and suspend again: the new suspend keeps the artifact
    // as its predecessor.
    {
        let conn = shared.lock().unwrap();
        apply_edge(&conn, &sbx, &crate::db::edges::RESTORE_BEGIN);
        apply_edge(&conn, &sbx, &crate::db::edges::RESTORE_COMPLETE_PAUSED);
        if !crate::db::begin_suspend(&conn, &sbx, LocalArtifactId::new()).unwrap() {
            panic!("{sbx} was not paused to suspend");
        }
    }
    assert!(matches!(
        store
            .check_out_for_gc(artifact_id(id), &sbx, eligibility(100))
            .unwrap(),
        GcDeleteCheckout::Pinned
    ));
    assert!(matches!(
        store.check_out_for_delete(artifact_id(id)),
        Err(CheckoutError::Pinned(pinned)) if pinned == artifact_id(id)
    ));
    // Quarantining the failed suspend drops the predecessor.
    if !crate::db::mark_suspending_quarantined(&shared.lock().unwrap(), &sbx, "suspend failed")
        .unwrap()
    {
        panic!("{sbx} was not suspending");
    }
    assert!(matches!(
        store
            .check_out_for_gc(artifact_id(id), &sbx, eligibility(100))
            .unwrap(),
        GcDeleteCheckout::Unbacked
    ));
    {
        let conn = shared.lock().unwrap();
        crate::db::mark_local_artifact_backup_completed(&conn, id).unwrap();
        // Created long ago, touched a second before `now_secs` 100.
        conn.execute(
            "UPDATE local_artifacts SET created_at = '0', last_touched_at = '99'
              WHERE local_artifact_id = ?1",
            [id],
        )
        .unwrap();
    }
    assert!(matches!(
        store
            .check_out_for_gc(artifact_id(id), &sbx, eligibility(100))
            .unwrap(),
        GcDeleteCheckout::Recent
    ));
    let GcDeleteCheckout::Leased(lease) = store
        .check_out_for_gc(artifact_id(id), &sbx, eligibility(160))
        .unwrap()
    else {
        panic!("an old unpinned backed-up Ready artifact must be eligible");
    };
    assert_eq!(lease.local_path(), "/artifact");
    assert!(matches!(
        store.check_out_for_restore(artifact_id(id)),
        Err(CheckoutError::NotReady {
            state: ArtifactState::Deleting,
            ..
        })
    ));
}

#[test]
fn named_publication_inventory_reports_state_without_taking_a_lease() {
    let conn = open_test_db();
    let id = "01939e3e-1111-7000-8000-000000000001";
    crate::db::publish_named_local_artifact(
        &conn,
        "sbx",
        artifact_id(id),
        ArtifactKind::Full,
        &SnapshotName::parse("f-manual").unwrap(),
        "/tmp/art",
    )
    .unwrap();
    // Another sandbox's suspend artifact is not a named publication.
    let other = insert_suspended_pinning(
        &conn,
        SandboxId::new(),
        artifact_id("01939e3e-1111-7000-8000-000000000002"),
        "/tmp/other",
    );
    let store = LocalArtifacts::new(crate::db::SharedConnection::new(conn));
    let check = |state| {
        let publications = store.list_named_publications("sbx").unwrap();
        assert_eq!(publications.len(), 1);
        assert_eq!(publications[0].snapshot_name.as_str(), "f-manual");
        assert_eq!(publications[0].local_path, "/tmp/art");
        assert_eq!(publications[0].artifact_kind, ArtifactKind::Full);
        assert_eq!(publications[0].state, state);
        assert!(store.list_named_publications(&other).unwrap().is_empty());
    };
    check(ArtifactState::Ready);
    let restore = store.check_out_for_restore(artifact_id(id)).unwrap();
    check(ArtifactState::Restoring);
    restore.release().unwrap();
    let delete = store.check_out_for_delete(artifact_id(id)).unwrap();
    check(ArtifactState::Deleting);
    delete.commit().unwrap();
    assert!(store.list_named_publications("sbx").unwrap().is_empty());
}

#[test]
fn check_out_for_restore_flips_state_and_releases_back() {
    let conn = open_test_db();
    let id = "01939e3e-1111-7000-8000-000000000001";
    insert_row(&conn, id, "sbx-1", "/tmp/art");
    let store = LocalArtifacts::new(crate::db::SharedConnection::new(conn));

    let lease = store.check_out_for_restore(artifact_id(id)).unwrap();
    // While the lease is held, a second checkout (restore or
    // delete) must reject with NotReady.
    let second = store.check_out_for_restore(artifact_id(id));
    assert!(matches!(
        second,
        Err(CheckoutError::NotReady {
            state: ArtifactState::Restoring,
            ..
        })
    ));

    lease.release().unwrap();

    // After release, a fresh checkout works.
    let _lease = store.check_out_for_restore(artifact_id(id)).unwrap();
}

#[test]
fn check_out_for_delete_blocks_concurrent_restore_and_vice_versa() {
    let conn = open_test_db();
    let id = "01939e3e-2222-7000-8000-000000000001";
    insert_row(&conn, id, "sbx-2", "/tmp/art2");
    let store = LocalArtifacts::new(crate::db::SharedConnection::new(conn));

    let del = store.check_out_for_delete(artifact_id(id)).unwrap();
    let restore_attempt = store.check_out_for_restore(artifact_id(id));
    assert!(matches!(
        restore_attempt,
        Err(CheckoutError::NotReady {
            state: ArtifactState::Deleting,
            ..
        })
    ));
    // Dropping the delete lease rolls back to ready; restore now works.
    drop(del);
    let _restore_ok = store.check_out_for_restore(artifact_id(id)).unwrap();
}

#[test]
fn check_out_for_delete_refuses_shared_local_path() {
    let conn = open_test_db();
    let id_a = "01939e3e-3333-7000-8000-000000000001";
    let id_b = "01939e3e-3333-7000-8000-000000000002";
    insert_row(&conn, id_a, "sbx-3", "/tmp/shared");
    insert_row(&conn, id_b, "sbx-3", "/tmp/shared");
    let store = LocalArtifacts::new(crate::db::SharedConnection::new(conn));

    let attempt = store.check_out_for_delete(artifact_id(id_a));
    assert!(matches!(
        attempt,
        Err(CheckoutError::SharedLocalPath {
            sibling_count: 1,
            ..
        })
    ));
}

#[test]
fn delete_lease_commit_removes_row() {
    let conn = open_test_db();
    let id = "01939e3e-4444-7000-8000-000000000001";
    insert_row(&conn, id, "sbx-4", "/tmp/art4");
    let store = LocalArtifacts::new(crate::db::SharedConnection::new(conn));

    let lease = store.check_out_for_delete(artifact_id(id)).unwrap();
    lease.commit().unwrap();

    let gone = store.get(artifact_id(id)).unwrap();
    assert!(gone.is_none());
}

#[test]
fn restore_lease_drop_without_release_rolls_back_to_ready() {
    let conn = open_test_db();
    let id = "01939e3e-5555-7000-8000-000000000001";
    insert_row(&conn, id, "sbx-5", "/tmp/art5");
    let store = LocalArtifacts::new(crate::db::SharedConnection::new(conn));

    {
        let _lease = store.check_out_for_restore(artifact_id(id)).unwrap();
        // simulate panic / early return: leave the scope without calling release()
    }

    // Drop should have rolled back to ready; next checkout succeeds.
    let _again = store.check_out_for_restore(artifact_id(id)).unwrap();
}

/// `release()` is the success path and must bump
/// `last_touched_at` so the snapshot reaper's idle clock resets
/// after a successful operation (typically restore). `Drop`
/// without release is the abort path and must NOT bump the
/// timestamp — that would mask an aborted restore from the
/// reaper.
#[test]
fn restore_lease_release_bumps_last_touched_at_but_drop_does_not() {
    let conn = crate::db::test_conn();
    let id_a = "01939e3e-7777-7000-8000-000000000001";
    let id_b = "01939e3e-7777-7000-8000-000000000002";
    insert_row(&conn, id_a, "sbx-7", "/tmp/a");
    insert_row(&conn, id_b, "sbx-7", "/tmp/b");
    // Last touched long ago, so a fresh touch shows.
    conn.execute(
        "UPDATE local_artifacts SET last_touched_at = '0'
          WHERE local_artifact_id IN (?1, ?2)",
        params![id_a, id_b],
    )
    .unwrap();
    let store = LocalArtifacts::new(crate::db::SharedConnection::new(conn));
    let touched = |id| {
        crate::db::local_artifact_leases::gc_checkout_evidence(
            &store.db.lock().unwrap(),
            id,
            "sbx-7",
        )
        .unwrap()
        .unwrap()
        .1
        .get()
    };

    // Path A: release() — must bump last_touched_at.
    let lease_a = store.check_out_for_restore(artifact_id(id_a)).unwrap();
    lease_a.release().unwrap();
    assert_ne!(
        touched(id_a),
        0,
        "release() must bump last_touched_at; saw it still equal to seed value 0"
    );

    // Path B: Drop without release() — must NOT bump.
    {
        let _lease_b = store.check_out_for_restore(artifact_id(id_b)).unwrap();
        // dropped at scope end without release()
    }
    assert_eq!(
        touched(id_b),
        0,
        "Drop must not bump last_touched_at (it's the abort path)"
    );
}

#[test]
fn check_out_returns_not_found_for_missing_row() {
    let conn = open_test_db();
    let store = LocalArtifacts::new(crate::db::SharedConnection::new(conn));
    let attempt = store.check_out_for_restore(artifact_id("01939e3e-6666-7000-8000-000000000001"));
    assert!(matches!(attempt, Err(CheckoutError::NotFound(_))));
}

#[test]
fn artifact_state_round_trips_via_from_str() {
    for state in [
        ArtifactState::Ready,
        ArtifactState::Restoring,
        ArtifactState::Deleting,
    ] {
        assert_eq!(state.as_str().parse::<ArtifactState>().unwrap(), state);
    }
    "bogus"
        .parse::<ArtifactState>()
        .expect_err("bogus artifact state must fail to parse");
}

/// Move the `ready` artifact `id` to `state` through the checkout's CAS
/// alone, without the checkout's pin and path checks, and leave it there
/// with no lease to release it.
fn force_state(conn: &crate::db::SharedConnection, id: &str, state: &str) {
    let conn = conn.lock().unwrap();
    let changed = match state {
        "restoring" => crate::db::local_artifact_leases::mark_artifact_restoring(&conn, id),
        "deleting" => crate::db::local_artifact_leases::mark_artifact_deleting(&conn, id),
        other => panic!("no checkout leaves an artifact {other}"),
    }
    .unwrap();
    if changed != 1 {
        panic!("artifact {id} was not ready to move to {state}");
    }
}

/// Process death skips lease `Drop`; a row left in `restoring`
/// must be reset to `ready` at startup (the bytes were only
/// being read, so the disk is intact).
#[test]
fn recover_resets_restoring_rows_to_ready() {
    let conn = open_test_db();
    let id = "01939e3e-8881-7000-8000-000000000001";
    insert_row(&conn, id, "sbx-r1", "/tmp/recover-restoring");
    let db = crate::db::SharedConnection::new(conn);
    let store = LocalArtifacts::new(db.clone());
    force_state(&db, id, "restoring");

    let report = store.recover_stuck_states().unwrap();
    assert_eq!(report.restoring_reset, 1);
    assert_eq!(report.deleting_rolled_back, 0);
    assert_eq!(report.deleting_finished, 0);
    // The row is usable again.
    let _lease = store.check_out_for_restore(artifact_id(id)).unwrap();
}

/// Crash before the rename: the original directory still exists
/// and no staging dir does → roll back to `ready`, keep the row.
#[test]
fn recover_rolls_back_deleting_when_original_bytes_intact() {
    let conn = open_test_db();
    let tmp = tempfile::TempDir::new().unwrap();
    let local_path = tmp.path().join("artifact");
    std::fs::create_dir_all(&local_path).unwrap();
    let local_path = local_path.to_str().unwrap().to_string();

    let id = "01939e3e-8882-7000-8000-000000000001";
    insert_row(&conn, id, "sbx-r2", &local_path);
    let db = crate::db::SharedConnection::new(conn);
    let store = LocalArtifacts::new(db.clone());
    force_state(&db, id, "deleting");

    let report = store.recover_stuck_states().unwrap();
    assert_eq!(report.deleting_rolled_back, 1);
    assert_eq!(report.deleting_finished, 0);
    assert!(store.get(artifact_id(id)).unwrap().is_some());
    // The row is checkout-able again.
    let _lease = store.check_out_for_delete(artifact_id(id)).unwrap();
}

/// Crash after the rename but before the row DELETE: the bytes
/// sit at the `.gc-pending-<id>` staging path → finish the
/// delete (remove the row). Resetting to `ready` would advertise
/// an artifact whose `local_path` is gone.
#[test]
fn recover_finishes_delete_when_staging_dir_present() {
    let conn = open_test_db();
    let tmp = tempfile::TempDir::new().unwrap();
    let local_path = tmp.path().join("artifact").to_str().unwrap().to_string();
    let id = "01939e3e-8883-7000-8000-000000000001";
    std::fs::create_dir_all(format!("{local_path}.gc-pending-{id}")).unwrap();

    insert_row(&conn, id, "sbx-r3", &local_path);
    let db = crate::db::SharedConnection::new(conn);
    let store = LocalArtifacts::new(db.clone());
    force_state(&db, id, "deleting");

    let report = store.recover_stuck_states().unwrap();
    assert_eq!(report.deleting_finished, 1);
    assert_eq!(report.deleting_rolled_back, 0);
    assert!(store.get(artifact_id(id)).unwrap().is_none());
}

/// Crash after a rename that hit ENOENT (disk already gone) and
/// before the row DELETE: neither path exists → finish the
/// delete.
#[test]
fn recover_finishes_delete_when_neither_path_present() {
    let conn = open_test_db();
    let tmp = tempfile::TempDir::new().unwrap();
    let local_path = tmp
        .path()
        .join("never-created")
        .to_str()
        .unwrap()
        .to_string();
    let id = "01939e3e-8884-7000-8000-000000000001";

    insert_row(&conn, id, "sbx-r4", &local_path);
    let db = crate::db::SharedConnection::new(conn);
    let store = LocalArtifacts::new(db.clone());
    force_state(&db, id, "deleting");

    let report = store.recover_stuck_states().unwrap();
    assert_eq!(report.deleting_finished, 1);
    assert!(store.get(artifact_id(id)).unwrap().is_none());
}

#[test]
fn prune_missing_orphan_rows_deletes_only_missing_unowned_rows() {
    let conn = open_test_db();
    let tmp = tempfile::TempDir::new().unwrap();
    let present = tmp.path().join("present");
    std::fs::create_dir_all(&present).unwrap();
    let present = present.to_str().unwrap().to_string();
    let missing_orphan = "01939e3e-8890-7000-8000-000000000001";
    let present_orphan = "01939e3e-8890-7000-8000-000000000002";
    let missing_owned = "01939e3e-8890-7000-8000-000000000003";

    insert_row(
        &conn,
        missing_orphan,
        "sbx-missing-orphan",
        "/tmp/space-missing-orphan",
    );
    insert_row(&conn, present_orphan, "sbx-present-orphan", &present);
    let owner = SandboxId::new().to_string();
    insert_row(&conn, missing_owned, &owner, "/tmp/space-missing-owned");
    crate::db::fixture::insert_test_sandbox(&conn, &owner, crate::state::SandboxState::Suspended);
    let db = crate::db::SharedConnection::new(conn);
    let store = LocalArtifacts::new(db.clone());

    let pruned = store.prune_missing_orphan_rows(10).unwrap();

    assert_eq!(pruned, 1);
    assert!(store.get(artifact_id(missing_orphan)).unwrap().is_none());
    assert!(store.get(artifact_id(present_orphan)).unwrap().is_some());
    assert!(store.get(artifact_id(missing_owned)).unwrap().is_some());
}

#[test]
fn prune_missing_orphan_rows_obeys_batch_limit() {
    let conn = open_test_db();
    let first = "01939e3e-8891-7000-8000-000000000001";
    let second = "01939e3e-8891-7000-8000-000000000002";
    insert_row(&conn, first, "sbx-orphan-1", "/tmp/space-orphan-1");
    insert_row(&conn, second, "sbx-orphan-2", "/tmp/space-orphan-2");
    let db = crate::db::SharedConnection::new(conn);
    let store = LocalArtifacts::new(db.clone());

    assert_eq!(store.prune_missing_orphan_rows(1).unwrap(), 1);
    assert_eq!(store.prune_missing_orphan_rows(1).unwrap(), 1);
    assert_eq!(store.prune_missing_orphan_rows(1).unwrap(), 0);
}

/// One corrupt row can't wedge the sweep: a `local_path` stored as a BLOB, which
/// no release writes, is skipped as undecodable and the cursor still moves past
/// it.
#[test]
fn prune_missing_orphan_rows_advances_past_preserved_rows_and_wraps() {
    let conn = crate::db::test_conn();
    let tmp = tempfile::TempDir::new().unwrap();
    let present = tmp.path().join("present");
    std::fs::create_dir(&present).unwrap();
    let first = "01939e3e-8892-7000-8000-000000000001";
    let malformed = "01939e3e-8892-7000-8000-000000000002";
    let owned = "01939e3e-8892-7000-8000-000000000003";
    let missing = "01939e3e-8892-7000-8000-000000000004";
    let fresh = "01939e3e-8892-7000-8000-000000000005";
    insert_row(&conn, first, "preserved", present.to_str().unwrap());
    insert_row(&conn, malformed, "malformed", "/unused");
    // No release writes a non-text path; the corrupt row is seeded raw.
    conn.execute(
        "UPDATE local_artifacts SET local_path = X'00' WHERE local_artifact_id = ?1",
        [malformed],
    )
    .unwrap();
    let owner = SandboxId::new().to_string();
    crate::service::tests::service_tests::insert_test_sandbox(
        &conn,
        &owner,
        crate::state::SandboxState::Suspended,
    );
    insert_row(
        &conn,
        owned,
        &owner,
        tmp.path().join("owned-missing").to_str().unwrap(),
    );
    insert_row(
        &conn,
        missing,
        "missing",
        tmp.path().join("missing").to_str().unwrap(),
    );
    let db = crate::db::SharedConnection::new(conn);
    let store = LocalArtifacts::new(db.clone());

    assert_eq!(store.prune_missing_orphan_rows(1).unwrap(), 0);
    insert_row(
        &db.lock().unwrap(),
        fresh,
        "fresh",
        tmp.path().join("fresh").to_str().unwrap(),
    );
    // Malformed and owned entries consume the same raw discovery budget.
    assert_eq!(store.prune_missing_orphan_rows(1).unwrap(), 0);
    assert_eq!(store.prune_missing_orphan_rows(1).unwrap(), 0);
    // A cloned worker handle must retain the progress of the previous tick.
    assert_eq!(store.clone().prune_missing_orphan_rows(1).unwrap(), 1);
    assert!(store.get(artifact_id(missing)).unwrap().is_none());
    std::fs::remove_dir(&present).unwrap();
    assert_eq!(store.prune_missing_orphan_rows(1).unwrap(), 1);
    assert!(store.get(artifact_id(first)).unwrap().is_none());
    // Inserts cannot extend a running sweep and delay its retained prefix.
    assert!(store.get(artifact_id(fresh)).unwrap().is_some());
    assert!(store.get(artifact_id(owned)).unwrap().is_some());
    assert_eq!(store.prune_missing_orphan_rows(10).unwrap(), 1);
    assert!(store.get(artifact_id(fresh)).unwrap().is_none());
}

#[cfg(unix)]
#[test]
fn prune_missing_orphan_rows_preserves_unreadable_paths() {
    let conn = crate::db::test_conn();
    let tmp = tempfile::TempDir::new().unwrap();
    let loop_path = tmp.path().join("loop");
    std::os::unix::fs::symlink(&loop_path, &loop_path).unwrap();
    loop_path.try_exists().unwrap_err();
    let id = "01939e3e-8893-7000-8000-000000000001";
    insert_row(&conn, id, "unreadable", loop_path.to_str().unwrap());
    let store = LocalArtifacts::new(crate::db::SharedConnection::new(conn));
    assert_eq!(store.prune_missing_orphan_rows(1).unwrap(), 0);
    assert!(store.get(artifact_id(id)).unwrap().is_some());
}

#[test]
fn recover_pinned_deletion_requires_unambiguous_original_bytes() {
    for (original, staging, unreadable) in [
        (false, false, false),
        (true, false, false),
        (false, true, false),
        (true, true, false),
        (false, false, true),
    ] {
        let conn = open_test_db();
        let root = tempfile::TempDir::new().unwrap();
        let path = root.path().join("snapshot");
        let id = "01939e3e-8885-7000-8000-000000000001";
        if original {
            std::fs::create_dir(&path).unwrap();
            std::fs::write(path.join("memory"), b"retained evidence").unwrap();
        }
        if staging {
            std::fs::create_dir(format!("{}.gc-pending-{id}", path.display())).unwrap();
        }
        if unreadable {
            std::os::unix::fs::symlink(&path, &path).unwrap();
        }
        let sbx = insert_suspended_pinning(
            &conn,
            SandboxId::new(),
            artifact_id(id),
            path.to_str().unwrap(),
        );
        let db = crate::db::SharedConnection::new(conn);
        let store = LocalArtifacts::new(db.clone());
        force_state(&db, id, "deleting");

        let report = store.recover_stuck_states().unwrap();
        let ready = original && !staging;
        assert_eq!(report.deleting_rolled_back, usize::from(ready));
        assert_eq!(report.deleting_deferred, usize::from(!ready));
        assert_eq!(report.deleting_finished, 0);
        let (_, state) =
            crate::db::local_artifact_leases::artifact_path_and_state(&db.lock().unwrap(), id)
                .unwrap()
                .unwrap();
        assert_eq!(state, if ready { "ready" } else { "deleting" });
        assert!(!store.gc_staging_is_unowned(artifact_id(id)).unwrap());
        if !ready && !unreadable {
            // The auto-lifecycle Stop of the suspended sandbox drops its pin.
            let stopped =
                crate::db::stop_suspended_for_auto_lifecycle(&db.lock().unwrap(), &sbx).unwrap();
            if !matches!(stopped, crate::db::StateWriteOutcome::Applied { .. }) {
                panic!("{sbx} was not suspended: {stopped:?}");
            }
            assert_eq!(store.recover_stuck_states().unwrap().deleting_finished, 1);
            assert!(store.gc_staging_is_unowned(artifact_id(id)).unwrap());
            // A predecessor copied from a pin whose row is gone.
            db.lock()
                .unwrap()
                .execute(
                    "UPDATE sandboxes SET suspend_predecessor_artifact_id = ?1 WHERE id = ?2",
                    params![id, sbx],
                )
                .unwrap();
            assert!(!store.gc_staging_is_unowned(artifact_id(id)).unwrap());
        }
    }
}

fn pending_entry(sandbox_id: &str, artifact_id: &str, kind: ArtifactKind) -> PendingBackup {
    PendingBackup {
        sandbox_id: sandbox_id.to_string(),
        local_artifact_id: artifact_id.parse().unwrap(),
        artifact_kind: kind,
    }
}

fn backed_up(conn: &Connection, id: &str) {
    crate::db::mark_local_artifact_backup_completed(conn, id).unwrap();
}

/// The acceptance matrix: inclusion and exclusion both asserted against
/// one fixture that mixes backed-up, pending, and multi-origin artifacts.
///
/// The exclusions are each a different mechanism, so they are asserted
/// separately below rather than only through the set equality.
#[test]
fn list_pending_backups_returns_exactly_the_unbacked_pinned_artifacts() {
    let conn = open_test_db();

    // Pending and pinned: the answer.
    let pending_full = "01939e3e-9001-7000-8000-000000000001";
    let sbx_pending_full = insert_suspended_pinning(
        &conn,
        "01939e3e-0000-7000-8000-0000000000f2".parse().unwrap(),
        artifact_id(pending_full),
        "/tmp/pending-full",
    );

    // A stopped sandbox's pending disk artifact is equally at risk, and
    // the queue's artifact_kind column admits both kinds.
    let pending_disk = "01939e3e-9002-7000-8000-000000000001";
    let sbx_pending_disk = insert_stopped_pinning(
        &conn,
        "01939e3e-0000-7000-8000-0000000000f1".parse().unwrap(),
        artifact_id(pending_disk),
        "/tmp/pending-disk",
    );

    // Backed up and pinned: excluded by the backup_completed_at stamp.
    let backed_up_pin = "01939e3e-9003-7000-8000-000000000001";
    insert_suspended_pinning(
        &conn,
        SandboxId::new(),
        artifact_id(backed_up_pin),
        "/tmp/backed-up",
    );
    backed_up(&conn, backed_up_pin);

    // Multi-origin: this sandbox's pin is backed up, but it also holds an
    // unbacked named snapshot. Named snapshots are not lifecycle artifacts
    // and cannot be a pin, so the sandbox is absent from the answer.
    let multi_origin_pin = "01939e3e-9004-7000-8000-000000000001";
    let multi_origin_snapshot = "01939e3e-9004-7000-8000-000000000002";
    let sbx_multi_origin = insert_suspended_pinning(
        &conn,
        SandboxId::new(),
        artifact_id(multi_origin_pin),
        "/tmp/multi-origin",
    );
    backed_up(&conn, multi_origin_pin);
    crate::db::publish_named_local_artifact(
        &conn,
        &sbx_multi_origin,
        artifact_id(multi_origin_snapshot),
        ArtifactKind::Disk,
        &SnapshotName::parse("checkpoint").unwrap(),
        "/tmp/checkpoint",
    )
    .unwrap();

    // Superseded: an unbacked artifact the sandbox no longer pins. One row
    // per (node, sandbox) is the queue's key, and the pin is which one.
    let superseded = "01939e3e-9005-7000-8000-000000000001";
    let current = "01939e3e-9005-7000-8000-000000000002";
    let sbx_republished = insert_stopped_pinning(
        &conn,
        SandboxId::new(),
        artifact_id(superseded),
        "/tmp/superseded",
    );
    republish_stopped(
        &conn,
        &sbx_republished,
        artifact_id(current),
        "/tmp/current",
    );
    backed_up(&conn, current);

    // A running sandbox pins nothing and holds nothing.
    crate::db::test_fixtures::state_write_fixtures::insert_row(
        &conn,
        crate::state::SandboxState::Started,
    );

    let store = LocalArtifacts::new(crate::db::SharedConnection::new(conn));

    let pending = store.list_pending_backups().unwrap();

    assert_eq!(
        pending,
        vec![
            pending_entry(&sbx_pending_disk, pending_disk, ArtifactKind::Disk),
            pending_entry(&sbx_pending_full, pending_full, ArtifactKind::Full),
        ]
    );
}

/// Exclusion by pin, isolated from exclusion by backup stamp: move the
/// pin onto an unbacked artifact and it appears. Without this the set
/// equality above would also hold if the query ignored the pin entirely
/// and the superseded row had simply been missed.
#[test]
fn list_pending_backups_follows_the_pin_not_the_sandbox_id() {
    let conn = open_test_db();
    let unpinned = "01939e3e-9101-7000-8000-000000000001";
    let pinned = "01939e3e-9101-7000-8000-000000000002";
    let repinned = "01939e3e-9101-7000-8000-000000000003";
    let sbx = insert_stopped_pinning(
        &conn,
        SandboxId::new(),
        artifact_id(unpinned),
        "/tmp/unpinned",
    );
    republish_stopped(&conn, &sbx, artifact_id(pinned), "/tmp/pinned");
    backed_up(&conn, pinned);
    let db = crate::db::SharedConnection::new(conn);
    let store = LocalArtifacts::new(db.clone());

    assert_eq!(store.list_pending_backups().unwrap(), Vec::new());

    republish_stopped(
        &db.lock().unwrap(),
        &sbx,
        artifact_id(repinned),
        "/tmp/repinned",
    );

    assert_eq!(
        store.list_pending_backups().unwrap(),
        vec![pending_entry(&sbx, repinned, ArtifactKind::Disk)]
    );
}

/// A pin whose artifact row is gone is still reported: the snapshot GC
/// re-checks the pin outside its delete lease, so a re-pin can land
/// between its checkout and the row delete.
#[test]
fn list_pending_backups_reports_a_pin_whose_artifact_row_is_gone() {
    let conn = open_test_db();
    let vanished = "01939e3e-9202-7000-8000-000000000001";
    let healthy = "01939e3e-9202-7000-8000-000000000002";
    let sbx_vanished = insert_stopped_pinning(
        &conn,
        SandboxId::new(),
        artifact_id(vanished),
        "/tmp/vanished",
    );
    conn.execute(
        "DELETE FROM local_artifacts WHERE local_artifact_id = ?1",
        params![vanished],
    )
    .unwrap();
    insert_suspended_pinning(
        &conn,
        SandboxId::new(),
        artifact_id(healthy),
        "/tmp/healthy",
    );
    backed_up(&conn, healthy);
    let store = LocalArtifacts::new(crate::db::SharedConnection::new(conn));

    assert_eq!(
        store.list_pending_backups().unwrap(),
        vec![pending_entry(&sbx_vanished, vanished, ArtifactKind::Disk)],
        "the backed-up sibling proves the query still excludes what it can prove"
    );
}

/// `delete_named_snapshot` follows the snapshot reaper's protocol: checkout,
/// the path check, the rename to `.gc-pending-<id>` beside `local_path`, and
/// the row delete; it then hands the staging to the caller, which deletes it
/// after releasing its locks. The bytes are a real tempdir, so where they end
/// up is observed rather than inferred. The staging path is spelled out here
/// instead of taken from the code under test: startup recovery and the orphan
/// sweep recognize only that shape.
#[tokio::test]
async fn named_delete_moves_the_bytes_aside_before_deleting_the_row() {
    use tonic::Code;

    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Setup {
        Deletable,
        Uncatalogued,
        Restoring,
        AlreadyDeleting,
        SharedPath,
        /// The publication read fails, as on a database error.
        PublicationReadFails,
        PathDiffers,
        /// Nothing is at `local_path` to rename.
        AlreadyGone,
        /// A file holds the staging name, so the rename fails with ENOTDIR,
        /// for root too.
        RenameFails,
        /// As `RenameFails`, and the first rollback fails; dropping the lease
        /// retries it.
        RollBackFailsOnce,
        RowCommitFails,
        UncataloguedNotFound,
        UncataloguedDeleteFails,
    }
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Outcome {
        /// Deleted, and the staging handed back is the expected path.
        Staged,
        /// Deleted, with no staging handed back.
        Deleted,
        InUse,
        Unreadable,
        PathDiffers,
        BytesNotDeleted,
    }
    /// Where the snapshot's bytes are afterwards.
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Bytes {
        AtLocalPath,
        InStaging,
        Gone,
    }
    // (setup, the in-place delete's result, whether it runs, the outcome,
    // where the bytes are, and the row state afterwards). The in-place delete
    // removes `local_path` unless it fails with `Unavailable`.
    let cases = [
        (
            Setup::Deletable,
            Code::Ok,
            false,
            Outcome::Staged,
            Bytes::InStaging,
            None,
        ),
        (
            Setup::Uncatalogued,
            Code::Ok,
            true,
            Outcome::Deleted,
            Bytes::Gone,
            None,
        ),
        (
            Setup::Restoring,
            Code::Ok,
            false,
            Outcome::InUse,
            Bytes::AtLocalPath,
            Some("restoring"),
        ),
        (
            Setup::AlreadyDeleting,
            Code::Ok,
            false,
            Outcome::InUse,
            Bytes::AtLocalPath,
            Some("deleting"),
        ),
        (
            Setup::SharedPath,
            Code::Ok,
            false,
            Outcome::InUse,
            Bytes::AtLocalPath,
            Some("ready"),
        ),
        (
            Setup::PublicationReadFails,
            Code::Ok,
            false,
            Outcome::Unreadable,
            Bytes::AtLocalPath,
            Some("ready"),
        ),
        // The row names a path other than the one the caller deletes.
        (
            Setup::PathDiffers,
            Code::Ok,
            false,
            Outcome::PathDiffers,
            Bytes::AtLocalPath,
            Some("ready"),
        ),
        (
            Setup::AlreadyGone,
            Code::Ok,
            false,
            Outcome::Deleted,
            Bytes::Gone,
            None,
        ),
        (
            Setup::RenameFails,
            Code::Ok,
            false,
            Outcome::BytesNotDeleted,
            Bytes::AtLocalPath,
            Some("ready"),
        ),
        (
            Setup::RollBackFailsOnce,
            Code::Ok,
            false,
            Outcome::BytesNotDeleted,
            Bytes::AtLocalPath,
            Some("ready"),
        ),
        // The row still owns the staging, for startup recovery to finish, so
        // none is handed back.
        (
            Setup::RowCommitFails,
            Code::Ok,
            false,
            Outcome::Deleted,
            Bytes::InStaging,
            Some("deleting"),
        ),
        (
            Setup::UncataloguedNotFound,
            Code::NotFound,
            true,
            Outcome::Deleted,
            Bytes::Gone,
            None,
        ),
        (
            Setup::UncataloguedDeleteFails,
            Code::Unavailable,
            true,
            Outcome::BytesNotDeleted,
            Bytes::AtLocalPath,
            None,
        ),
    ];
    const NAME: &str = "d-named-delete";
    const CONTENT: &[u8] = b"snapshot bytes";
    for (setup, code, runs, outcome, bytes, state) in cases {
        let tmp = tempfile::TempDir::new().unwrap();
        let local_path = tmp.path().join(NAME).to_str().unwrap().to_owned();
        if setup != Setup::AlreadyGone {
            std::fs::create_dir(&local_path).unwrap();
            std::fs::write(Path::new(&local_path).join("memory"), CONTENT).unwrap();
        }
        let sandbox = SandboxId::new().to_string();
        let conn = open_test_db();
        crate::db::fixture::insert_test_sandbox(
            &conn,
            &sandbox,
            crate::state::SandboxState::Stopped,
        );
        let id = LocalArtifactId::new();
        let staging = format!("{}/.gc-pending-{id}", tmp.path().display());
        let catalogued = !matches!(
            setup,
            Setup::Uncatalogued | Setup::UncataloguedNotFound | Setup::UncataloguedDeleteFails
        );
        let db = crate::db::SharedConnection::new(conn);
        let store = LocalArtifacts::new(db.clone());
        if catalogued {
            store
                .publish_named_snapshot(
                    &sandbox,
                    id,
                    ArtifactKind::Disk,
                    &SnapshotName::parse(NAME).unwrap(),
                    &local_path,
                )
                .unwrap();
        }
        if matches!(setup, Setup::RenameFails | Setup::RollBackFailsOnce) {
            std::fs::write(&staging, b"occupied").unwrap();
        }
        let conn = db.lock().unwrap();
        match setup {
            Setup::AlreadyDeleting => {
                let changed = crate::db::local_artifact_leases::mark_artifact_deleting(
                    &conn,
                    &id.to_string(),
                )
                .unwrap();
                if changed != 1 {
                    panic!("the catalogued snapshot was not ready to delete");
                }
            }
            Setup::SharedPath => insert_row(
                &conn,
                &LocalArtifactId::new().to_string(),
                "sibling",
                &local_path,
            ),
            Setup::RowCommitFails => {
                conn.execute_batch(
                    "CREATE TEMP TRIGGER refuse_artifact_delete BEFORE DELETE ON local_artifacts
                     BEGIN SELECT RAISE(ABORT, 'injected row commit failure'); END;",
                )
                .unwrap();
            }
            // FAIL keeps the trigger's own delete, so only the first UPDATE fails.
            Setup::RollBackFailsOnce => {
                conn.execute_batch(
                    "CREATE TEMP TABLE fail_rollback (once);
                     INSERT INTO fail_rollback VALUES (1);
                     CREATE TEMP TRIGGER refuse_artifact_rollback BEFORE UPDATE ON local_artifacts
                     WHEN NEW.state = 'ready' AND EXISTS (SELECT 1 FROM fail_rollback)
                     BEGIN DELETE FROM fail_rollback;
                           SELECT RAISE(FAIL, 'injected rollback failure'); END;",
                )
                .unwrap();
            }
            Setup::Deletable
            | Setup::Uncatalogued
            | Setup::Restoring
            | Setup::PublicationReadFails
            | Setup::PathDiffers
            | Setup::AlreadyGone
            | Setup::RenameFails
            | Setup::UncataloguedNotFound
            | Setup::UncataloguedDeleteFails => {}
        }
        drop(conn);
        let reader = (setup == Setup::Restoring).then(|| store.check_out_for_restore(id).unwrap());
        let ran = std::sync::atomic::AtomicBool::new(false);
        let delete_in_place = async {
            ran.store(true, std::sync::atomic::Ordering::SeqCst);
            assert!(Path::new(&local_path).starts_with(tmp.path()));
            if code != Code::Unavailable {
                std::fs::remove_dir_all(&local_path).unwrap();
            }
            match code {
                Code::Ok => Ok(()),
                code => Err(tonic::Status::new(code, "injected byte delete result")),
            }
        };
        let delete_path = if setup == Setup::PathDiffers {
            format!("{local_path}-elsewhere")
        } else {
            local_path.clone()
        };

        // Hide the publication table so its read fails.
        let rename = |from: &str, to: &str| {
            db.lock()
                .unwrap()
                .execute_batch(&format!("ALTER TABLE {from} RENAME TO {to}"))
                .unwrap();
        };
        if setup == Setup::PublicationReadFails {
            rename("local_artifacts", "local_artifacts_hidden");
        }
        let result = store
            .delete_named_snapshot(&sandbox, NAME, &delete_path, delete_in_place)
            .await;
        if setup == Setup::PublicationReadFails {
            rename("local_artifacts_hidden", "local_artifacts");
        }

        let observed = match result {
            NamedSnapshotDelete::Deleted {
                staging: Some(handed),
            } => {
                assert_eq!(handed, staging, "{setup:?}");
                Outcome::Staged
            }
            NamedSnapshotDelete::Deleted { staging: None } => Outcome::Deleted,
            NamedSnapshotDelete::Refused(error) if error.is_in_use() => Outcome::InUse,
            NamedSnapshotDelete::Refused(_) => Outcome::Unreadable,
            NamedSnapshotDelete::PathDiffers { .. } => Outcome::PathDiffers,
            NamedSnapshotDelete::BytesNotDeleted(_) => Outcome::BytesNotDeleted,
        };
        assert_eq!(observed, outcome, "{setup:?}");
        assert_eq!(
            ran.load(std::sync::atomic::Ordering::SeqCst),
            runs,
            "{setup:?}"
        );
        let content = |dir: &str| std::fs::read(Path::new(dir).join("memory")).ok();
        let at = match (content(&local_path), content(&staging)) {
            (Some(at_local), None) if at_local == CONTENT => Bytes::AtLocalPath,
            (None, Some(staged)) if staged == CONTENT => Bytes::InStaging,
            (None, None) if !Path::new(&local_path).exists() && !Path::new(&staging).is_dir() => {
                Bytes::Gone
            }
            (local, staged) => panic!("{setup:?}: local_path {local:?}, staging {staged:?}"),
        };
        assert_eq!(at, bytes, "{setup:?}");
        let row = crate::db::read::sandbox_view(&db.lock().unwrap(), &sandbox)
            .artifacts()
            .named()
            .unwrap()
            .into_iter()
            .find(|publication| publication.snapshot_name.as_str() == NAME)
            .map(|publication| publication.state);
        assert_eq!(row.map(ArtifactState::as_str), state, "{setup:?}");
        drop(reader);
    }
}

/// The staging name has a fixed length, so a snapshot whose own name is as long
/// as a filename can be (255 bytes) still moves aside in one rename. Appending
/// `.gc-pending-<id>` (48 bytes) to the name, as staging once did, fails from
/// 208 bytes with ENAMETOOLONG and leaves the snapshot undeletable.
#[tokio::test]
async fn named_delete_stages_names_of_every_length() {
    for length in [207, 208, 255] {
        let tmp = tempfile::TempDir::new().unwrap();
        let name = format!("d-{}", "x".repeat(length - 2));
        let local_path = tmp.path().join(&name).to_str().unwrap().to_owned();
        std::fs::create_dir(&local_path).unwrap();
        std::fs::write(Path::new(&local_path).join("memory"), b"bytes").unwrap();
        let sandbox = SandboxId::new().to_string();
        let conn = open_test_db();
        crate::db::fixture::insert_test_sandbox(
            &conn,
            &sandbox,
            crate::state::SandboxState::Stopped,
        );
        let store = LocalArtifacts::new(crate::db::SharedConnection::new(conn));
        let id = LocalArtifactId::new();
        store
            .publish_named_snapshot(
                &sandbox,
                id,
                ArtifactKind::Disk,
                &SnapshotName::parse(name.clone()).unwrap(),
                &local_path,
            )
            .unwrap();

        let result = store
            .delete_named_snapshot(&sandbox, &name, &local_path, async {
                // Had it run, the outcome would be BytesNotDeleted.
                Err(tonic::Status::internal(
                    "a catalogued snapshot is never deleted in place",
                ))
            })
            .await;

        let staging = format!("{}/.gc-pending-{id}", tmp.path().display());
        assert!(
            matches!(&result, NamedSnapshotDelete::Deleted { staging: Some(s) } if *s == staging),
            "{length} bytes: {result:?}"
        );
        assert!(!Path::new(&local_path).exists(), "{length} bytes");
        assert_eq!(
            std::fs::read(Path::new(&staging).join("memory")).unwrap(),
            b"bytes",
            "{length} bytes"
        );
        assert!(store.get(id).unwrap().is_none(), "{length} bytes");
    }
}

/// Startup recovery treats a `deleting` row as staged when staging exists in
/// either shape: the fixed-length `.gc-pending-<id>` beside `local_path`, or
/// `<local_path>.gc-pending-<id>`, which an earlier version left. With the
/// original path present too, a row that saw no staging would come back
/// `ready` over bytes it no longer owns.
#[test]
fn recover_recognizes_staging_in_either_shape() {
    for legacy in [false, true] {
        for pinned in [false, true] {
            let case = format!("legacy={legacy}, pinned={pinned}");
            let conn = open_test_db();
            let tmp = tempfile::TempDir::new().unwrap();
            let local_path = tmp.path().join("artifact").to_str().unwrap().to_string();
            let id = "01939e3e-8886-7000-8000-000000000001";
            std::fs::create_dir_all(&local_path).unwrap();
            let staging = if legacy {
                format!("{local_path}.gc-pending-{id}")
            } else {
                format!("{}/.gc-pending-{id}", tmp.path().display())
            };
            std::fs::create_dir_all(&staging).unwrap();
            if pinned {
                insert_suspended_pinning(&conn, SandboxId::new(), artifact_id(id), &local_path);
            } else {
                insert_row(&conn, id, "sbx-r6", &local_path);
            }
            let db = crate::db::SharedConnection::new(conn);
            let store = LocalArtifacts::new(db.clone());
            force_state(&db, id, "deleting");

            let report = store.recover_stuck_states().unwrap();

            assert_eq!(report.deleting_rolled_back, 0, "{case}");
            assert_eq!(report.deleting_finished, usize::from(!pinned), "{case}");
            assert_eq!(report.deleting_deferred, usize::from(pinned), "{case}");
            assert_eq!(
                store.get(artifact_id(id)).unwrap().is_some(),
                pinned,
                "{case}"
            );
        }
    }
}

/// Startup recovery resolves `deleting` rows whose names are as long as a
/// filename can be. The earlier `<local_path>.gc-pending-<id>` shape adds 48
/// bytes, so from 208 bytes its probe fails with ENAMETOOLONG; such a path
/// cannot exist, so it reads as absent rather than unreadable, which would
/// defer the row on every restart. Before the rename the row comes back
/// `ready` over its bytes. After a rename whose row commit failed, the row is
/// deleted and its staging is left unowned for the orphan sweep.
#[tokio::test]
async fn recover_resolves_deleting_rows_with_long_names() {
    for length in [207, 208, 255] {
        for renamed in [false, true] {
            let case = format!("{length} bytes, renamed={renamed}");
            let tmp = tempfile::TempDir::new().unwrap();
            let name = format!("d-{}", "x".repeat(length - 2));
            let local_path = tmp.path().join(&name).to_str().unwrap().to_owned();
            std::fs::create_dir(&local_path).unwrap();
            std::fs::write(Path::new(&local_path).join("memory"), b"bytes").unwrap();
            let sandbox = SandboxId::new().to_string();
            let conn = open_test_db();
            crate::db::fixture::insert_test_sandbox(
                &conn,
                &sandbox,
                crate::state::SandboxState::Stopped,
            );
            let db = crate::db::SharedConnection::new(conn);
            let store = LocalArtifacts::new(db.clone());
            let id = LocalArtifactId::new();
            store
                .publish_named_snapshot(
                    &sandbox,
                    id,
                    ArtifactKind::Disk,
                    &SnapshotName::parse(name.clone()).unwrap(),
                    &local_path,
                )
                .unwrap();
            let staging = format!("{}/.gc-pending-{id}", tmp.path().display());
            if renamed {
                // A named delete whose row commit fails after the rename.
                db.lock()
                    .unwrap()
                    .execute_batch(
                        "CREATE TEMP TRIGGER refuse_artifact_delete BEFORE DELETE ON local_artifacts
                         BEGIN SELECT RAISE(ABORT, 'injected row commit failure'); END;",
                    )
                    .unwrap();
                let result = store
                    .delete_named_snapshot(&sandbox, &name, &local_path, async {
                        Err(tonic::Status::internal("never deleted in place"))
                    })
                    .await;
                assert!(
                    matches!(result, NamedSnapshotDelete::Deleted { staging: None }),
                    "{case}: {result:?}"
                );
                db.lock()
                    .unwrap()
                    .execute_batch("DROP TRIGGER refuse_artifact_delete")
                    .unwrap();
                assert!(Path::new(&staging).join("memory").exists(), "{case}");
                assert!(!store.gc_staging_is_unowned(id).unwrap(), "{case}");
            } else {
                force_state(&db, &id.to_string(), "deleting");
            }

            let report = store.recover_stuck_states().unwrap();

            assert_eq!(report.deleting_deferred, 0, "{case}");
            assert_eq!(report.deleting_rolled_back, usize::from(!renamed), "{case}");
            assert_eq!(report.deleting_finished, usize::from(renamed), "{case}");
            let row = store.get(id).unwrap();
            if renamed {
                assert!(row.is_none(), "{case}");
                assert!(store.gc_staging_is_unowned(id).unwrap(), "{case}");
                assert!(Path::new(&staging).join("memory").exists(), "{case}");
            } else {
                assert!(row.is_some(), "{case}");
                // `ready` again: a delete can check it out.
                store.check_out_for_delete(id).unwrap();
                assert!(Path::new(&local_path).join("memory").exists(), "{case}");
            }
        }
    }
}
