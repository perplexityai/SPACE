use super::*;

#[test]
fn selected_create_and_cleanup_intent_commit_or_roll_back_together() {
    #[derive(Clone, Copy, Debug)]
    enum Fault {
        None,
        RuntimeMismatch,
        CleanupWrite,
    }
    for fault in [Fault::None, Fault::RuntimeMismatch, Fault::CleanupWrite] {
        let conn = test_conn();
        let id = SandboxId::new().to_string();
        let params = TestSandboxInsert::new(&id, "bind0001", SandboxState::Creating);
        let execution = ExecutionMetadata::initial_firecracker(
            Arch::X86_64,
            vec![ArtifactComponentMetadata {
                kind: ArtifactComponentKind::Kernel,
                role: Some("boot".parse().unwrap()),
                version: Some(ArtifactVersion::parse("6.1.155").unwrap()),
                digest: Some(format!("sha256:{}", "c".repeat(64)).parse().unwrap()),
                format: Some(ArtifactFormat::parse("vmlinux").unwrap()),
            }],
        )
        .with_environment(format!("sha256:{}", "a".repeat(64)).parse().unwrap());
        let execution = if matches!(fault, Fault::RuntimeMismatch) {
            ExecutionMetadata::new(
                pplx_space_execution_spec::RuntimeIdentity {
                    kind: RuntimeKind::CloudHypervisor,
                    version: "1.0.0".parse().unwrap(),
                },
                execution.guest(),
                None,
                vec![],
            )
            .unwrap()
        } else {
            execution
        };
        if matches!(fault, Fault::CleanupWrite) {
            conn.execute_batch("CREATE TEMP TRIGGER refuse_cleanup BEFORE INSERT ON sandbox_cleanup_episodes BEGIN SELECT RAISE(ABORT, 'scripted cleanup refusal'); END;").unwrap();
        }
        let cleanup_id = SandboxCleanupEpisodeId::new();
        let outcome = insert_sandbox_with_cleanup_episode_and_route_evidence(
            &conn,
            params.insert_params(
                &SandboxRuntimeLabel::parse(params.uuid8.clone()).unwrap(),
                &SandboxOwner::parse(params.user.clone()).unwrap(),
            ),
            CleanupEpisodeSpec {
                id: cleanup_id,
                completion: CleanupCompletion::DeleteRow,
                keep_filesystem: false,
                entered_from_state: None,
                activation_state: SandboxState::Creating,
                execution_generation: None,
                activation_attempt_id: None,
            },
            None,
            None,
            Some(&execution),
            false,
        );
        let row = get_sandbox(&conn, &id).unwrap();
        if matches!(fault, Fault::None) {
            outcome.unwrap();
            assert_eq!(row.unwrap().execution_metadata, Some(execution));
            assert!(cleanup_episode(&conn, &id).unwrap().is_some());
        } else {
            assert!(outcome.is_err(), "{fault:?}");
            assert!(row.is_none(), "{fault:?}");
            assert!(cleanup_episode(&conn, &id).unwrap().is_none());
        }
    }
}

/// The warm-pool mark is part of the row's insert: it rolls back with it, and
/// a later row under the same ID starts unmarked.
#[test]
fn unclaimed_pool_slot_mark_belongs_to_its_insert() {
    let insert = |conn: &Connection, id: &str, unclaimed_pool_slot: bool| {
        let params = TestSandboxInsert::new(id, "slot0001", SandboxState::Creating);
        insert_sandbox_with_cleanup_episode_and_route_evidence(
            conn,
            params.insert_params(
                &SandboxRuntimeLabel::parse(params.uuid8.clone()).unwrap(),
                &SandboxOwner::parse(params.user.clone()).unwrap(),
            ),
            CleanupEpisodeSpec {
                id: SandboxCleanupEpisodeId::new(),
                completion: CleanupCompletion::DeleteRow,
                keep_filesystem: false,
                entered_from_state: None,
                activation_state: SandboxState::Creating,
                execution_generation: None,
                activation_attempt_id: None,
            },
            None,
            None,
            None,
            unclaimed_pool_slot,
        )
    };
    let conn = test_conn();
    let id = SandboxId::new().to_string();

    conn.execute_batch("CREATE TEMP TRIGGER refuse_cleanup BEFORE INSERT ON sandbox_cleanup_episodes BEGIN SELECT RAISE(ABORT, 'scripted cleanup refusal'); END;").unwrap();
    assert!(insert(&conn, &id, true).is_err());
    conn.execute_batch("DROP TRIGGER refuse_cleanup;").unwrap();
    assert!(get_sandbox(&conn, &id).unwrap().is_none());

    insert(&conn, &id, true).unwrap();
    conn.execute(
        "DELETE FROM sandbox_cleanup_episodes WHERE sandbox_id = ?1",
        [&id],
    )
    .unwrap();
    conn.execute("DELETE FROM sandboxes WHERE id = ?1", [&id])
        .unwrap();
    insert(&conn, &id, false).unwrap();
    assert!(
        !claim_pool_slot(&conn, &id).unwrap(),
        "replacement inherited the mark"
    );

    let slot = SandboxId::new().to_string();
    insert(&conn, &slot, true).unwrap();
    assert!(claim_pool_slot(&conn, &slot).unwrap());
    assert!(!claim_pool_slot(&conn, &slot).unwrap());
}
