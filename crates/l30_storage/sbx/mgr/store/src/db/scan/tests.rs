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

/// Only a started sandbox in a user's hands, with a readable execution, is
/// listed, and asking for one sandbox gives the same answer.
#[test]
fn running_executions_are_started_user_sandboxes() {
    let conn = test_conn();
    let bind = |id: &str, execution: &str| {
        conn.execute(
            "UPDATE sandboxes SET node_execution_id = ?2 WHERE id = ?1",
            [id, execution],
        )
        .unwrap();
    };
    let execution = pplx_space_sandbox_model::SandboxActivationAttemptId::new();
    let row = |state| {
        let id = insert_row(&conn, state);
        bind(&id, &execution.to_string());
        id
    };
    let running = row(SandboxState::Started);
    let stopped = row(SandboxState::Stopped);
    let pooled = row(SandboxState::Started);
    crate::db::set_pool_template(&conn, &pooled, Some("template")).unwrap();
    let slot = row(SandboxState::Started);
    crate::db::mark_unclaimed_pool_slot(&conn, &slot).unwrap();
    let unreadable = row(SandboxState::Started);
    bind(&unreadable, "not an execution");
    let not_text = row(SandboxState::Started);
    conn.execute(
        "UPDATE sandboxes SET node_execution_id = X'FF' WHERE id = ?1",
        [&not_text],
    )
    .unwrap();
    let unbound = insert_row(&conn, SandboxState::Started);
    conn.execute(
        "UPDATE sandboxes SET node_execution_id = NULL WHERE id = ?1",
        [&unbound],
    )
    .unwrap();

    let expected = RunningExecution {
        sandbox_id: running.clone(),
        execution,
    };
    assert_eq!(
        crate::db::read::running_execution(&conn, &running).unwrap(),
        Some(expected.clone())
    );
    assert_eq!(running_executions(&conn).unwrap(), vec![expected]);
    for id in [&stopped, &pooled, &slot, &unreadable, &not_text, &unbound] {
        assert_eq!(crate::db::read::running_execution(&conn, id).unwrap(), None);
    }
}
