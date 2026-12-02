use super::*;
use crate::db::test_conn;
use crate::db::test_fixtures::state_write_fixtures::{admit_stop, insert_row};
use crate::state::SandboxState;

/// A full page ends at the 128th rowid with a cursor; the next page resumes
/// after it and, short, ends the pass, so the page after that starts over.
#[test]
fn cleanup_obligations_page_through_one_pass_and_start_over() {
    let conn = test_conn();
    let ids: Vec<String> = (0..130)
        .map(|_| {
            let id = insert_row(&conn, SandboxState::Started);
            admit_stop(&conn, &id);
            id
        })
        .collect();
    let mut cursor = CleanupObligationScan::default();

    let first = sandbox_pages(&conn, &mut cursor).unwrap();
    assert_eq!(first.ids, ids[..128]);
    assert!(first.next_cursor.is_some());

    let second = sandbox_pages(&conn, &mut cursor).unwrap();
    assert_eq!(second.ids, ids[128..]);
    assert_eq!(second.next_cursor, None);

    let restarted = sandbox_pages(&conn, &mut cursor).unwrap();
    assert_eq!(restarted.ids, ids[..128]);
}

/// A failed restore from a remote copy is listed only while nothing on the
/// node owns it or holds bytes for it: each row below differs from a listed
/// one by one such thing, and none is listed.
#[test]
fn abandoned_remote_restores_lists_only_unowned_failed_remote_restores() {
    use rusqlite::params;
    let conn = test_conn();
    let listed = crate::db::fixture::insert_abandoned_remote_restore(&conn);
    let artifact = "01939e3e-9101-7000-8000-000000000001";
    let disqualified: Vec<(&str, String)> = vec![
        ("an interrupted restore with no recorded failure", {
            let id = crate::db::fixture::insert_abandoned_remote_restore(&conn);
            conn.execute(
                "UPDATE sandboxes SET failure_reason = NULL WHERE id = ?1",
                [&id],
            )
            .unwrap();
            id
        }),
        ("a local restore", {
            let id = pplx_space_sandbox_model::SandboxId::new().to_string();
            crate::db::fixture::insert_test_sandbox(
                &conn,
                &id,
                crate::state::SandboxState::Restoring,
            );
            conn.execute(
                "UPDATE sandboxes SET failure_reason = 'synthetic' WHERE id = ?1",
                [&id],
            )
            .unwrap();
            id
        }),
        ("an artifact row of its", {
            let id = crate::db::fixture::insert_abandoned_remote_restore(&conn);
            conn.execute(
                "INSERT INTO local_artifacts
                     (local_artifact_id, sandbox_id, artifact_kind, artifact_origin,
                      local_path, created_at)
                 VALUES (?1, ?2, 'full', 'suspend', '/synthetic/path', '0')",
                params![artifact, id],
            )
            .unwrap();
            id
        }),
        ("a suspend predecessor", {
            let id = crate::db::fixture::insert_abandoned_remote_restore(&conn);
            conn.execute(
                "UPDATE sandboxes SET suspend_predecessor_artifact_id = ?2 WHERE id = ?1",
                params![id, artifact],
            )
            .unwrap();
            id
        }),
        ("a runtime slot", {
            let id = crate::db::fixture::insert_abandoned_remote_restore(&conn);
            conn.execute("UPDATE sandboxes SET slot = 7 WHERE id = ?1", [&id])
                .unwrap();
            id
        }),
        ("a warm-pool template", {
            let id = crate::db::fixture::insert_abandoned_remote_restore(&conn);
            conn.execute(
                "UPDATE sandboxes SET pool_template = 'seed' WHERE id = ?1",
                [&id],
            )
            .unwrap();
            id
        }),
        ("a cleanup episode", {
            let id = crate::db::fixture::insert_abandoned_remote_restore(&conn);
            conn.execute(
                "INSERT INTO sandbox_cleanup_episodes (
                     sandbox_id, cleanup_id, completion, keep_filesystem, phase,
                     activation_state, created_at
                 ) VALUES (?1, ?2, 'delete_row', FALSE, 'armed', 'restoring', 0)",
                params![
                    id,
                    pplx_space_sandbox_model::SandboxCleanupEpisodeId::new().to_string()
                ],
            )
            .unwrap();
            id
        }),
        ("a quarantine recovery's state", {
            let id = crate::db::fixture::insert_abandoned_remote_restore(&conn);
            conn.execute(
                "INSERT INTO sandbox_quarantine_state
                     (sandbox_id, quarantine_id, entered_at, updated_at, source,
                      reason_code, next_action)
                 VALUES (?1, ?2, '0', '0', 'sbx_manager', 'orphaned_sandbox_row_missing',
                         'automatic_recovery')",
                params![id, pplx_space_sandbox_model::SandboxId::new().to_string()],
            )
            .unwrap();
            id
        }),
        ("a restore transfer scope", {
            let id = crate::db::fixture::insert_abandoned_remote_restore(&conn);
            conn.execute(
                "INSERT INTO sandbox_restore_transfer_scopes
                     (sandbox_id, transfer_scope_id, staging_dir)
                 VALUES (?1, ?2, '/synthetic/staging')",
                params![id, pplx_space_sandbox_model::SandboxId::new().to_string()],
            )
            .unwrap();
            id
        }),
    ];

    let abandoned = abandoned_remote_restores(&conn).unwrap();
    assert_eq!(abandoned, vec![listed.clone()]);
    assert!(is_abandoned_remote_restore(&conn, &listed).unwrap());
    for (case, id) in &disqualified {
        assert!(
            !is_abandoned_remote_restore(&conn, id).unwrap(),
            "{case} is not abandoned"
        );
    }
}

/// Inventory's removal deletes an abandoned remote restore, and leaves one
/// unchanged once anything owns it between inventory's read and the delete,
/// or once its row changed.
#[test]
fn an_abandoned_remote_restore_is_removed_only_while_it_still_is_one() {
    use crate::db::{
        InventoryStaleRowMutation, delete_abandoned_remote_restore_if_witness_matches,
    };
    use rusqlite::params;
    let conn = test_conn();

    let removed = crate::db::fixture::insert_abandoned_remote_restore(&conn);
    let observed = crate::db::get_sandbox(&conn, &removed).unwrap().unwrap();
    assert_eq!(
        delete_abandoned_remote_restore_if_witness_matches(&conn, &observed).unwrap(),
        InventoryStaleRowMutation::Removed
    );
    assert!(crate::db::get_sandbox(&conn, &removed).unwrap().is_none());
    assert_eq!(
        delete_abandoned_remote_restore_if_witness_matches(&conn, &observed).unwrap(),
        InventoryStaleRowMutation::Missing
    );

    let claimed = crate::db::fixture::insert_abandoned_remote_restore(&conn);
    let observed = crate::db::get_sandbox(&conn, &claimed).unwrap().unwrap();
    conn.execute(
        "INSERT INTO sandbox_restore_transfer_scopes (sandbox_id, transfer_scope_id, staging_dir)
         VALUES (?1, ?2, '/synthetic/staging')",
        params![
            claimed,
            pplx_space_sandbox_model::SandboxId::new().to_string()
        ],
    )
    .unwrap();
    assert_eq!(
        delete_abandoned_remote_restore_if_witness_matches(&conn, &observed).unwrap(),
        InventoryStaleRowMutation::WitnessChanged
    );
    let kept = crate::db::get_sandbox(&conn, &claimed).unwrap().unwrap();
    assert_eq!(
        (kept.state, kept.updated_at, kept.failure_reason),
        (observed.state, observed.updated_at, observed.failure_reason),
        "a refused removal leaves the row unchanged"
    );

    let retried = crate::db::fixture::insert_abandoned_remote_restore(&conn);
    let observed = crate::db::get_sandbox(&conn, &retried).unwrap().unwrap();
    conn.execute(
        "UPDATE sandboxes SET failure_reason = 'a later attempt failed' WHERE id = ?1",
        [&retried],
    )
    .unwrap();
    assert_eq!(
        delete_abandoned_remote_restore_if_witness_matches(&conn, &observed).unwrap(),
        InventoryStaleRowMutation::WitnessChanged
    );
    assert!(crate::db::get_sandbox(&conn, &retried).unwrap().is_some());
}

/// A pin is listed only when no artifact row has its id: not while its own
/// row exists, backed up or not, nor while the row it names is another
/// sandbox's.
#[test]
fn pins_without_artifact_rows_lists_only_pins_no_row_has() {
    use rusqlite::params;
    let conn = test_conn();
    let pinned = |artifact: &str| {
        let id = pplx_space_sandbox_model::SandboxId::new().to_string();
        crate::db::fixture::insert_test_sandbox(&conn, &id, SandboxState::Suspended);
        assert!(
            crate::db::adopt_suspended_local_artifact_preserving_updated_at(
                &conn,
                &id,
                artifact.parse().unwrap(),
                "/synthetic/snapshot",
            )
            .unwrap()
        );
        id
    };
    let own = pinned("01939e3e-9201-7000-8000-000000000001");
    let rowless = pinned("01939e3e-9201-7000-8000-000000000002");
    conn.execute(
        "DELETE FROM local_artifacts WHERE local_artifact_id = ?1",
        params!["01939e3e-9201-7000-8000-000000000002"],
    )
    .unwrap();
    let foreign = pinned("01939e3e-9201-7000-8000-000000000003");
    conn.execute(
        "UPDATE local_artifacts SET sandbox_id = ?2 WHERE local_artifact_id = ?1",
        params!["01939e3e-9201-7000-8000-000000000003", own],
    )
    .unwrap();

    let listed: Vec<String> = pins_without_artifact_rows(&conn)
        .unwrap()
        .into_iter()
        .map(|pin| pin.sandbox_id)
        .collect();
    assert_eq!(listed, vec![rowless.clone()]);
    let pending: Vec<String> = pending_backups(&conn)
        .unwrap()
        .into_iter()
        .map(|pin| pin.sandbox_id)
        .collect();
    for id in [&own, &rowless, &foreign] {
        assert!(
            pending.contains(id),
            "every unbacked pin stays a pending backup"
        );
    }
}

/// A retry of an abandoned restore in the same second, with the same failure
/// text, leaves `updated_at` (whole seconds) and `failure_reason` as they
/// were, but moves its execution generation, its restore source or its
/// phase: a removal witnessed before it is refused, and the row is kept.
#[test]
fn a_same_second_retry_refuses_an_abandoned_restore_removal() {
    use crate::db::{
        InventoryStaleRowMutation, delete_abandoned_remote_restore_if_witness_matches,
    };
    for (retry, change) in [
        (
            "a newer execution generation",
            "UPDATE sandboxes SET space_api_route_execution_generation = 9 WHERE id = ?1",
        ),
        (
            "another restore source",
            "UPDATE sandboxes
                SET restore_storage_uri =
                    's3://test-bucket/suspend_snapshots/other-source?region=us-east-1'
              WHERE id = ?1",
        ),
        (
            "a restart of the staging",
            "UPDATE sandboxes SET restore_phase = 'metadata_staging' WHERE id = ?1",
        ),
    ] {
        let conn = test_conn();
        let id = crate::db::fixture::insert_abandoned_remote_restore(&conn);
        let observed = crate::db::get_sandbox(&conn, &id).unwrap().unwrap();
        conn.execute(change, [&id]).unwrap();
        let retried = crate::db::get_sandbox(&conn, &id).unwrap().unwrap();
        assert_eq!(
            (&retried.updated_at, &retried.failure_reason),
            (&observed.updated_at, &observed.failure_reason),
            "{retry}: the same second, the same failure"
        );
        assert!(
            is_abandoned_remote_restore(&conn, &id).unwrap(),
            "{retry}: still an abandoned restore"
        );

        assert_eq!(
            delete_abandoned_remote_restore_if_witness_matches(&conn, &observed).unwrap(),
            InventoryStaleRowMutation::WitnessChanged,
            "{retry}"
        );
        assert!(
            crate::db::get_sandbox(&conn, &id).unwrap().is_some(),
            "{retry}"
        );
    }
}
