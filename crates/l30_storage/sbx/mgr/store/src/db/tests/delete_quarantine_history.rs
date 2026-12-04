//! Deleting a sandbox deletes its `sandbox_quarantine_history` rows, which only
//! earlier releases wrote, on each path that deletes the row.

use pplx_space_sandbox_model::SandboxQuarantineReasonCode;
use rusqlite::params;

use super::state_write_fixtures::{insert_creating, insert_row};
use crate::db::test_fixtures::other_release::quarantine_history_entry;
use crate::db::{
    CleanupCompletion, CleanupEpisodeRequestOutcome, CompleteRowIntentCleanupDisposition,
    Connection, InventoryStaleRowMutation, complete_cleanup_episode_for_job,
    complete_row_intent_cleanup_for_job, delete_sandbox,
    delete_sandbox_if_inventory_witness_matches, get_sandbox, request_cleanup_episode,
    set_cleanup_intent, test_conn,
};
use crate::state::SandboxState;

fn history_rows(conn: &Connection, sandbox_id: &str) -> i64 {
    conn.query_row(
        "SELECT COUNT(*) FROM sandbox_quarantine_history WHERE sandbox_id = ?1",
        params![sandbox_id],
        |row| row.get(0),
    )
    .unwrap()
}

/// Seeds two history rows for `doomed`, runs `delete`, and checks that the
/// row and its history are gone while `kept`'s two rows remain.
fn assert_deletes_its_history(
    path: &str,
    conn: &Connection,
    doomed: &str,
    kept: &str,
    delete: impl FnOnce(),
) {
    quarantine_history_entry(conn, doomed);
    quarantine_history_entry(conn, doomed);
    delete();
    assert!(get_sandbox(conn, doomed).unwrap().is_none(), "{path}");
    assert_eq!(
        (history_rows(conn, doomed), history_rows(conn, kept)),
        (0, 2),
        "{path}"
    );
}

#[test]
fn each_delete_path_deletes_only_the_deleted_sandbox_history() {
    let conn = test_conn();
    let kept = insert_row(&conn, SandboxState::Stopped);
    quarantine_history_entry(&conn, &kept);
    quarantine_history_entry(&conn, &kept);

    let id = insert_row(&conn, SandboxState::Stopped);
    assert_deletes_its_history("delete_sandbox", &conn, &id, &kept, || {
        delete_sandbox(&conn, &id).unwrap()
    });

    let id = insert_row(&conn, SandboxState::Stopped);
    let observed = get_sandbox(&conn, &id).unwrap().unwrap();
    assert_deletes_its_history("inventory witness delete", &conn, &id, &kept, || {
        assert_eq!(
            delete_sandbox_if_inventory_witness_matches(&conn, &observed).unwrap(),
            InventoryStaleRowMutation::Removed
        )
    });

    let (id, cleanup_id) = insert_creating(&conn, CleanupCompletion::DeleteRow);
    assert_eq!(
        request_cleanup_episode(
            &conn,
            &id,
            cleanup_id,
            SandboxQuarantineReasonCode::ColdActivationInterrupted,
            "create interrupted",
        )
        .unwrap(),
        CleanupEpisodeRequestOutcome::Requested
    );
    assert_deletes_its_history("cleanup episode completion", &conn, &id, &kept, || {
        assert!(
            complete_cleanup_episode_for_job(&conn, &id, cleanup_id, None)
                .unwrap()
                .is_some()
        )
    });

    let id = insert_row(&conn, SandboxState::Deleting);
    assert!(set_cleanup_intent(&conn, &id, false, CleanupCompletion::DeleteRow).unwrap());
    assert_deletes_its_history("row intent completion", &conn, &id, &kept, || {
        assert_eq!(
            complete_row_intent_cleanup_for_job(
                &conn,
                &id,
                CleanupCompletion::DeleteRow,
                None,
                None,
                None
            )
            .unwrap(),
            CompleteRowIntentCleanupDisposition::Applied
        )
    });
}
