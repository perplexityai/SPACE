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

#[test]
fn running_execution_gets_only_the_successful_restore_snapshot() {
    let conn = test_conn();
    let id = insert_row(&conn, SandboxState::Restoring);
    let execution = pplx_space_sandbox_model::SandboxActivationAttemptId::new();
    conn.execute(
        "UPDATE sandboxes SET node_execution_id = ?2 WHERE id = ?1",
        [&id, &execution.to_string()],
    )
    .unwrap();
    let old = r#"{"tenant_id":null,"metadata":{"color":"red"}}"#;
    let updated = r#"{"tenant_id":null,"metadata":{"color":"blue"}}"#;
    crate::db::set_usage_owner(&conn, &id, old).unwrap();
    let complete = |owner| {
        crate::db::mark_restore_succeeded_with_owner(
            &conn,
            &id,
            SandboxState::Started,
            None,
            Some(owner),
        )
        .unwrap()
    };
    assert!(complete(updated));
    assert!(!complete(old));
    let running = crate::db::read::running_execution(&conn, &id)
        .unwrap()
        .unwrap();
    assert_eq!(running.usage_owner_json.as_deref(), Some(updated));
    conn.execute(
        "UPDATE sandboxes SET state = 'restoring' WHERE id = ?1",
        [&id],
    )
    .unwrap();
    assert!(crate::db::mark_restore_succeeded_with_owner(
        &conn, &id, SandboxState::Started, None, None,
    ).unwrap());
    assert!(
        crate::db::read::running_execution(&conn, &id)
            .unwrap()
            .unwrap()
            .usage_owner_json
            .is_none()
    );
}

/// A rolled back binary replaces the execution without knowing the column.
#[test]
fn a_replacement_execution_never_keeps_the_prior_owner() {
    let conn = test_conn();
    for (state, kept) in [
        (SandboxState::Created, true),
        (SandboxState::Stopped, false),
    ] {
        let id = insert_row(&conn, state);
        crate::db::set_usage_owner(&conn, &id, "owner").unwrap();
        conn.execute(
            "UPDATE sandboxes SET state = 'started', node_execution_id = ?2 WHERE id = ?1",
            [
                &id,
                &pplx_space_sandbox_model::SandboxActivationAttemptId::new().to_string(),
            ],
        )
        .unwrap();
        let running = crate::db::read::running_execution(&conn, &id)
            .unwrap()
            .unwrap();
        assert_eq!(running.usage_owner_json.is_some(), kept);
    }
}

#[test]
fn an_owner_that_cannot_be_saved_does_not_fail_a_resident_resume() {
    let conn = test_conn();
    let id = insert_row(&conn, SandboxState::Resuming);
    crate::db::set_usage_owner(&conn, &id, "previous").unwrap();
    conn.execute_batch(
        "CREATE TRIGGER refuse_owner BEFORE UPDATE OF usage_owner_json ON sandboxes
         WHEN NEW.usage_owner_json IS NOT NULL
         BEGIN SELECT RAISE(ROLLBACK, 'full'); END;",
    )
    .unwrap();
    assert!(crate::db::complete_resident_resume(&conn, &id, Some("waking")).unwrap());
    let (state, owner): (String, Option<String>) = conn
        .query_row(
            "SELECT state, usage_owner_json FROM sandboxes WHERE id = ?1",
            [&id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!((state.as_str(), owner), ("started", None));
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

    assert!(
        crate::db::read::running_execution(&conn, &running)
            .unwrap()
            .unwrap()
            .usage_owner_json
            .is_none()
    );
    let owner = r#"{"tenant_id":null,"metadata":{"group":"demo"}}"#;
    crate::db::set_usage_owner(&conn, &running, owner).unwrap();
    let expected = RunningExecution {
        usage_owner_json: Some(owner.to_owned()),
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
