use super::*;
use crate::db::fixture::insert_test_sandbox;
use crate::db::test_fixtures::{aged, database_rows, other_release};

fn absent_eviction_witness(conn: &Connection, id: &str) -> ClusterAbsentEvictionWitness {
    aged::sandbox_state_changed_at(conn, id, "1000000000");
    aged::sandbox_updated_at(conn, id, "1000000000");
    let row = get_sandbox(conn, id).unwrap().unwrap();
    ClusterAbsentEvictionWitness {
        state: row.state.unowned().unwrap(),
        state_changed_at: sandbox_state_changed_at_witness(conn, id).unwrap().unwrap(),
        requested_id_reuse_at: requested_id_reuse_at(conn, id).unwrap(),
        updated_at: None,
        node_execution_id: row.node_execution_id,
        execution_generation: row.space_api_route_identity.execution_generation,
        pid: row.pid,
        current_local_artifact_id: row.current_local_artifact_id,
        failure_reason: row.failure_reason,
        owner: row.user,
    }
}

#[test]
fn absent_eviction_claim_refuses_an_only_copy_retained_by_a_historical_failure() {
    let conn = test_conn();
    let id = SandboxId::new().to_string();
    insert_test_sandbox(&conn, &id, SandboxState::Created);
    let owner = SandboxOwner::platform_user(pplx_space_accounts::UserId::new());
    update_user(&conn, &id, &owner).unwrap();
    other_release::failed_after_suspend_publication_failure(&conn, &id);
    let witness = absent_eviction_witness(&conn, &id);
    let before = database_rows(&conn);

    assert_eq!(
        claim_cluster_absent_sandbox_for_eviction(&conn, &id, &witness).unwrap(),
        LocalEvictionClaim::RetainedFilesystemOnlyCopy
    );
    assert_eq!(database_rows(&conn), before);
}

#[test]
fn absent_eviction_claim_waits_for_runtime_upgrade_retirement() {
    let conn = test_conn();
    let owner = SandboxOwner::platform_user(pplx_space_accounts::UserId::new());
    for state in [
        SandboxState::Started,
        SandboxState::Paused,
        SandboxState::Stopping,
    ] {
        for phase in [
            Some(RuntimeUpgradePhase::Fenced),
            Some(RuntimeUpgradePhase::Preserved),
            Some(RuntimeUpgradePhase::Booting),
            Some(RuntimeUpgradePhase::Verified),
            Some(RuntimeUpgradePhase::Retired),
            None,
        ] {
            let id = SandboxId::new().to_string();
            insert_test_sandbox(&conn, &id, state);
            update_user(&conn, &id, &owner).unwrap();
            if let Some(phase) = phase {
                // Seed the persisted phase independently of sandbox lifecycle:
                // the claim must reject the overlap even after the row moves.
                conn.execute(
                    "INSERT INTO sandbox_runtime_upgrades (
                        operation_id, sandbox_id, target_environment, target_state,
                        authorization_id, authorization_reason, memory_loss_authorized,
                        source_state, previous_execution_metadata_json, phase, created_at, updated_at
                     ) VALUES (?1, ?2, ?3, 'started', 'test', 'test', 0,
                               'stopped', '{}', ?4, '1000000000', '1000000000')",
                    params![
                        uuid::Uuid::now_v7().to_string(),
                        id,
                        format!("sha256:{}", "a".repeat(64)),
                        phase.as_str(),
                    ],
                )
                .unwrap();
            }
            let witness = absent_eviction_witness(&conn, &id);
            let before = database_rows(&conn);

            let claimed = claim_cluster_absent_sandbox_for_eviction(&conn, &id, &witness).unwrap();
            if matches!(phase, Some(RuntimeUpgradePhase::Retired) | None) {
                assert_eq!(claimed, LocalEvictionClaim::Claimed, "{state}");
                assert!(
                    get_sandbox(&conn, &id)
                        .unwrap()
                        .unwrap()
                        .state
                        .is_unowned(SandboxState::Deleting)
                );
            } else {
                assert_eq!(claimed, LocalEvictionClaim::Moved, "{state}, {phase:?}");
                assert_eq!(database_rows(&conn), before, "{state}, {phase:?}");
            }
        }
    }
}

#[test]
fn absent_eviction_claim_cannot_end_an_unmarked_teardown_suspend() {
    let conn = test_conn();
    let id = SandboxId::new().to_string();
    insert_test_sandbox(&conn, &id, SandboxState::Paused);
    let owner = SandboxOwner::platform_user(pplx_space_accounts::UserId::new());
    update_user(&conn, &id, &owner).unwrap();
    begin_teardown_suspend(
        &conn,
        &id,
        ExecutionGeneration::new(1).unwrap(),
        LocalArtifactId::new(),
    )
    .unwrap();
    let witness = absent_eviction_witness(&conn, &id);
    assert_eq!(witness.state, SandboxState::Suspending);
    assert!(witness.failure_reason.is_none());
    let status = teardown_suspend_status(&conn, &id).unwrap().unwrap();
    assert!(status.operation.unwrap().status.is_active());
    let before = database_rows(&conn);

    assert_eq!(
        claim_cluster_absent_sandbox_for_eviction(&conn, &id, &witness).unwrap(),
        LocalEvictionClaim::SuspendPublicationPending
    );
    assert_eq!(database_rows(&conn), before);
}

/// A suspended sandbox pinning a checkpoint artifact; returns its id and pin.
fn pinned_suspended(conn: &Connection) -> (String, String) {
    let id = SandboxId::new().to_string();
    insert_test_sandbox(conn, &id, SandboxState::Suspended);
    let artifact = LocalArtifactId::new();
    insert_local_artifact(
        conn,
        &id,
        artifact,
        ArtifactKind::Full,
        ArtifactOrigin::Suspend,
        None,
        "/space/cache/test/snapshot",
    )
    .unwrap();
    conn.execute(
        "UPDATE sandboxes
            SET current_local_artifact_id = ?1,
                current_local_artifact_kind = 'full',
                current_local_artifact_origin = 'suspend'
          WHERE id = ?2",
        params![artifact.to_string(), id],
    )
    .unwrap();
    (id, artifact.to_string())
}

/// The suspended eviction claim deletes every local artifact of the sandbox,
/// so it waits for an upload that is pending, running or cancelling, leaving
/// the row unchanged, and proceeds once the upload finished either way. The
/// in-flight read that names the hold agrees with it.
#[test]
fn a_suspended_eviction_claim_waits_for_a_pending_upload() {
    for (status, claimable) in [
        ("pending", false),
        ("running", false),
        ("cancelling", false),
        ("completed", true),
        ("failed", true),
    ] {
        let conn = test_conn();
        let (id, pin) = pinned_suspended(&conn);
        conn.execute(
            "INSERT INTO jobs (job_id, kind, status, payload, subject_id, created_at)
             VALUES (?1, 'snapshot_upload', ?2, '{}', ?3, '1')",
            params![uuid::Uuid::now_v7().to_string(), status, id],
        )
        .unwrap();
        let before = get_sandbox(&conn, &id).unwrap().unwrap();
        // The read the cluster-deleted eviction names the hold by agrees.
        assert_eq!(
            snapshot_upload_in_flight(&conn, &id).unwrap(),
            !claimable,
            "{status}"
        );

        let claimed = claim_suspended_sandbox_for_eviction(&conn, &id, Some(&pin), None).unwrap();

        assert_eq!(claimed, claimable, "{status}");
        if !claimable {
            let after = get_sandbox(&conn, &id).unwrap().unwrap();
            assert_eq!(
                (after.state, &after.updated_at),
                (
                    SandboxStatus::Unowned(SandboxState::Suspended),
                    &before.updated_at
                ),
                "{status}"
            );
        }
    }
}

/// The stale-copy claim re-asserts the generations its caller checked the
/// activation against, not a row version: a generation retained after the
/// read fails it, with the row unchanged, even within the same second, and
/// an unchanged witness claims the row. An in-flight upload fails it too.
#[test]
fn a_stale_upgrade_copy_claim_needs_the_generations_it_was_decided_against() {
    // (the row's change after the witness was read, whether it still claims)
    for (change, claimable) in [
        (None, true),
        (
            Some("UPDATE sandboxes SET last_observed_execution_generation = 9 WHERE id = ?1"),
            false,
        ),
        (
            Some("UPDATE sandboxes SET last_observed_route_generation = 9 WHERE id = ?1"),
            false,
        ),
        (
            Some(
                "INSERT INTO jobs (job_id, kind, status, payload, subject_id, created_at)
                 VALUES ('upload-in-flight', 'snapshot_upload', 'pending', '{}', ?1, '1')",
            ),
            false,
        ),
    ] {
        let conn = test_conn();
        let (id, pin) = pinned_suspended(&conn);
        let generations = activation_generations(&conn, &id).unwrap().unwrap();
        let before = get_sandbox(&conn, &id).unwrap().unwrap();
        if let Some(change) = change {
            conn.execute(change, params![id]).unwrap();
        }

        let claimed =
            claim_stale_upgrade_copy_for_eviction(&conn, &id, &pin, &generations).unwrap();

        assert_eq!(claimed, claimable, "{change:?}");
        if !claimable {
            let after = get_sandbox(&conn, &id).unwrap().unwrap();
            assert_eq!(
                after.state,
                SandboxStatus::Unowned(SandboxState::Suspended),
                "{change:?}"
            );
            assert_eq!(after.updated_at, before.updated_at, "{change:?}");
        }
    }
    let conn = test_conn();
    assert!(activation_generations(&conn, "absent").unwrap().is_none());
}

/// Every suspended eviction deletes all of the sandbox's local artifacts, so
/// the disk-pressure claim and the stale-copy claim refuse while another
/// artifact than the proven pin, a named snapshot say, has no backup stamp,
/// leaving the row unchanged, and claim it once that artifact is stamped. A
/// cluster-deleted sandbox's claim doesn't wait: the cluster's snapshots went
/// with its row. The pin itself needs no stamp; its proof is the caller's.
#[test]
fn a_suspended_eviction_claim_waits_for_the_sandboxes_other_artifacts() {
    type Claim = fn(&Connection, &str, &str) -> bool;
    let suspended: Claim =
        |conn, id, pin| claim_suspended_sandbox_for_eviction(conn, id, Some(pin), None).unwrap();
    let stale_copy: Claim = |conn, id, pin| {
        let generations = activation_generations(conn, id).unwrap().unwrap();
        claim_stale_upgrade_copy_for_eviction(conn, id, pin, &generations).unwrap()
    };
    let deleted: Claim = |conn, id, pin| {
        claim_deleted_suspended_sandbox_for_eviction(conn, id, Some(pin), None).unwrap()
    };
    // (claim, whether it waits for an unbacked other artifact)
    for (name, claim, waits) in [
        ("suspended", suspended, true),
        ("stale copy", stale_copy, true),
        ("cluster-deleted", deleted, false),
    ] {
        for stamped in [false, true] {
            let conn = test_conn();
            let (id, pin) = pinned_suspended(&conn);
            let named = LocalArtifactId::new();
            let snapshot_name =
                pplx_space_snapshot_model::SnapshotName::parse("d-named".to_string()).unwrap();
            insert_local_artifact(
                &conn,
                &id,
                named,
                ArtifactKind::Disk,
                ArtifactOrigin::Snapshot,
                Some(&snapshot_name),
                "/space/cache/test/snapshots/d-named",
            )
            .unwrap();
            if stamped {
                conn.execute(
                    "UPDATE local_artifacts SET backup_completed_at = '1'
                      WHERE local_artifact_id = ?1",
                    params![named.to_string()],
                )
                .unwrap();
            }
            let before = get_sandbox(&conn, &id).unwrap().unwrap();

            let claimed = claim(&conn, &id, &pin);

            assert_eq!(claimed, stamped || !waits, "{name}, stamped {stamped}");
            if !claimed {
                let after = get_sandbox(&conn, &id).unwrap().unwrap();
                assert_eq!(
                    (after.state, &after.updated_at),
                    (
                        SandboxStatus::Unowned(SandboxState::Suspended),
                        &before.updated_at
                    ),
                    "{name}"
                );
            }
        }
    }
}

#[test]
fn claim_not_placed_here_never_ran_checks_all_witness_guards() {
    let platform_owner = SandboxOwner::parse("user:00000000-0000-0000-0000-000000000001").unwrap();
    for state in [SandboxState::Created, SandboxState::Restoring] {
        let conn = test_conn();
        let id = SandboxId::new().to_string();
        insert_test_sandbox(&conn, &id, state);
        conn.execute(
            "UPDATE sandboxes SET user = ?1, state_changed_at = '100', updated_at = '100' WHERE id = ?2",
            params![platform_owner.as_str(), id],
        )
        .unwrap();
        let witness = NotPlacedHereNeverRanWitness {
            state,
            state_changed_at: "100".to_string(),
            requested_id_reuse_at: None,
            updated_at: "100".to_string(),
            owner: platform_owner.clone(),
        };
        assert_eq!(
            claim_not_placed_here_never_ran_for_eviction(&conn, &id, &witness).unwrap(),
            LocalEvictionClaim::Claimed,
            "clean {state} row should claim"
        );
        let after = get_sandbox(&conn, &id).unwrap().unwrap();
        assert_eq!(after.state, SandboxStatus::Unowned(SandboxState::Deleting));
    }

    // Mutating state_changed_at, updated_at, requested_id_reuse_at, or adding a
    // failure marker / artifact pin / pool_template refuses the claim.
    for mutation in [
        "UPDATE sandboxes SET state_changed_at = '200' WHERE id = ?1",
        "UPDATE sandboxes SET updated_at = '200' WHERE id = ?1",
        "UPDATE sandboxes SET requested_id_reuse_at = '200' WHERE id = ?1",
        "UPDATE sandboxes SET failure_reason = 'failed restore' WHERE id = ?1",
        "UPDATE sandboxes SET restore_origin = 'local', restore_phase = 'activation' WHERE id = ?1",
        "UPDATE sandboxes SET current_local_artifact_id = '00000000-0000-0000-0000-000000000001', current_local_artifact_kind = 'full', current_local_artifact_origin = 'suspend' WHERE id = ?1",
        "UPDATE sandboxes SET pool_template = 'base' WHERE id = ?1",
        "UPDATE sandboxes SET user = 'local' WHERE id = ?1",
    ] {
        let conn = test_conn();
        let id = SandboxId::new().to_string();
        insert_test_sandbox(&conn, &id, SandboxState::Restoring);
        conn.execute(
            "UPDATE sandboxes SET user = ?1, state_changed_at = '100', updated_at = '100' WHERE id = ?2",
            params![platform_owner.as_str(), id],
        )
        .unwrap();
        conn.execute(mutation, params![id]).unwrap();
        let witness = NotPlacedHereNeverRanWitness {
            state: SandboxState::Restoring,
            state_changed_at: "100".to_string(),
            requested_id_reuse_at: None,
            updated_at: "100".to_string(),
            owner: platform_owner.clone(),
        };
        assert_eq!(
            claim_not_placed_here_never_ran_for_eviction(&conn, &id, &witness).unwrap(),
            LocalEvictionClaim::Moved,
            "mutation should block claim: {mutation}"
        );
    }

    // In-flight snapshot upload refuses via the shared transactional pre-check.
    let conn = test_conn();
    let id = SandboxId::new().to_string();
    insert_test_sandbox(&conn, &id, SandboxState::Created);
    conn.execute(
        "UPDATE sandboxes SET user = ?1, state_changed_at = '100', updated_at = '100' WHERE id = ?2",
        params![platform_owner.as_str(), id],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO jobs (job_id, kind, status, payload, subject_id, created_at)
         VALUES ('job-nph-upload', 'snapshot_upload', 'running', '{}', ?1, '100')",
        params![id],
    )
    .unwrap();
    let before = database_rows(&conn);
    let witness = NotPlacedHereNeverRanWitness {
        state: SandboxState::Created,
        state_changed_at: "100".to_string(),
        requested_id_reuse_at: None,
        updated_at: "100".to_string(),
        owner: platform_owner,
    };
    assert_eq!(
        claim_not_placed_here_never_ran_for_eviction(&conn, &id, &witness).unwrap(),
        LocalEvictionClaim::SnapshotUploadInFlight
    );
    assert_eq!(database_rows(&conn), before);

    // Unbacked local artifact refuses via the shared ClusterRowExists pre-check;
    // once backed up, the same witness claims.
    conn.execute("DELETE FROM jobs WHERE job_id = 'job-nph-upload'", [])
        .unwrap();
    let artifact = LocalArtifactId::new();
    let snap_name =
        pplx_space_snapshot_model::SnapshotName::parse("d-named-nph".to_string()).unwrap();
    insert_local_artifact(
        &conn,
        &id,
        artifact,
        ArtifactKind::Full,
        ArtifactOrigin::Snapshot,
        Some(&snap_name),
        "/space/cache/test/named",
    )
    .unwrap();
    let before = database_rows(&conn);
    assert_eq!(
        claim_not_placed_here_never_ran_for_eviction(&conn, &id, &witness).unwrap(),
        LocalEvictionClaim::UnbackedLocalArtifact
    );
    assert_eq!(database_rows(&conn), before);
    conn.execute(
        "UPDATE local_artifacts SET backup_completed_at = '150' WHERE local_artifact_id = ?1",
        params![artifact.to_string()],
    )
    .unwrap();
    assert_eq!(
        claim_not_placed_here_never_ran_for_eviction(&conn, &id, &witness).unwrap(),
        LocalEvictionClaim::Claimed
    );
}

#[test]
fn claim_superseded_execution_requires_exact_generation_and_runtime_identity() {
    let platform_owner = SandboxOwner::parse("user:00000000-0000-0000-0000-000000000001").unwrap();
    let gen1 = ExecutionGeneration::new(1).unwrap();
    let gen2 = ExecutionGeneration::new(2).unwrap();

    for state in [SandboxState::Started, SandboxState::Paused] {
        let conn = test_conn();
        let id = SandboxId::new().to_string();
        insert_test_sandbox(&conn, &id, state);
        let node_execution_id = SandboxActivationAttemptId::new();
        conn.execute(
            "UPDATE sandboxes
                SET user = ?1,
                    state_changed_at = '100',
                    space_api_route_execution_generation = 1,
                    node_execution_id = ?2,
                    pid = 4242
              WHERE id = ?3",
            params![platform_owner.as_str(), node_execution_id.to_string(), id],
        )
        .unwrap();

        // Wrong generation refuses.
        let wrong_gen = SupersededExecutionWitness {
            state,
            execution_generation: gen2,
            state_changed_at: "100".to_string(),
            requested_id_reuse_at: None,
            node_execution_id,
            pid: Some(4242),
            owner: platform_owner.clone(),
        };
        assert_eq!(
            claim_superseded_execution_for_eviction(&conn, &id, &wrong_gen).unwrap(),
            LocalEvictionClaim::Moved
        );

        // Stale runtime identity at the correct generation refuses.
        let wrong_exec_id = SupersededExecutionWitness {
            execution_generation: gen1,
            node_execution_id: SandboxActivationAttemptId::new(),
            ..wrong_gen.clone()
        };
        assert_eq!(
            claim_superseded_execution_for_eviction(&conn, &id, &wrong_exec_id).unwrap(),
            LocalEvictionClaim::Moved
        );

        let wrong_pid = SupersededExecutionWitness {
            execution_generation: gen1,
            pid: Some(9999),
            ..wrong_gen.clone()
        };
        assert_eq!(
            claim_superseded_execution_for_eviction(&conn, &id, &wrong_pid).unwrap(),
            LocalEvictionClaim::Moved
        );

        // In-flight snapshot upload refuses via the shared transactional pre-check.
        conn.execute(
            "INSERT INTO jobs (job_id, kind, status, payload, subject_id, created_at)
             VALUES ('job-sup-upload', 'snapshot_upload', 'running', '{}', ?1, '100')",
            params![id],
        )
        .unwrap();
        let exact = SupersededExecutionWitness {
            execution_generation: gen1,
            ..wrong_gen
        };
        let before = database_rows(&conn);
        assert_eq!(
            claim_superseded_execution_for_eviction(&conn, &id, &exact).unwrap(),
            LocalEvictionClaim::SnapshotUploadInFlight
        );
        assert_eq!(database_rows(&conn), before);
        conn.execute("DELETE FROM jobs WHERE job_id = 'job-sup-upload'", [])
            .unwrap();

        // Unbacked local artifact refuses via the shared ClusterRowExists pre-check.
        let artifact = LocalArtifactId::new();
        insert_local_artifact(
            &conn,
            &id,
            artifact,
            ArtifactKind::Full,
            ArtifactOrigin::Suspend,
            None,
            "/space/cache/test/unbacked",
        )
        .unwrap();
        let before = database_rows(&conn);
        assert_eq!(
            claim_superseded_execution_for_eviction(&conn, &id, &exact).unwrap(),
            LocalEvictionClaim::UnbackedLocalArtifact
        );
        assert_eq!(database_rows(&conn), before);
        conn.execute(
            "UPDATE local_artifacts SET backup_completed_at = '150' WHERE local_artifact_id = ?1",
            params![artifact.to_string()],
        )
        .unwrap();

        // Active runtime upgrade refuses without mutating the row.
        conn.execute(
            "INSERT INTO sandbox_runtime_upgrades
                (operation_id, sandbox_id, target_environment, target_state,
                 authorization_id, authorization_reason, memory_loss_authorized,
                 source_state, previous_execution_metadata_json, phase, created_at, updated_at)
             VALUES ('op-sup-guard', ?1, 'env', 'started',
                     'auth', 'reason', 0, 'started', '{}', 'fenced', '100', '100')",
            params![id],
        )
        .unwrap();
        let before = database_rows(&conn);
        assert_eq!(
            claim_superseded_execution_for_eviction(&conn, &id, &exact).unwrap(),
            LocalEvictionClaim::Moved
        );
        assert_eq!(database_rows(&conn), before);
        conn.execute(
            "DELETE FROM sandbox_runtime_upgrades WHERE operation_id = 'op-sup-guard'",
            [],
        )
        .unwrap();

        // Exact witness claims once no upload, unbacked artifact, or upgrade is present.
        assert_eq!(
            claim_superseded_execution_for_eviction(&conn, &id, &exact).unwrap(),
            LocalEvictionClaim::Claimed,
            "exact {state} witness should claim"
        );
        let after = get_sandbox(&conn, &id).unwrap().unwrap();
        assert_eq!(after.state, SandboxStatus::Unowned(SandboxState::Deleting));
    }

    // Mutating requested_id_reuse_at, pool_template, or user refuses SupersededExecution.
    for mutation in [
        "UPDATE sandboxes SET requested_id_reuse_at = '200' WHERE id = ?1",
        "UPDATE sandboxes SET pool_template = 'base' WHERE id = ?1",
        "UPDATE sandboxes SET user = 'local' WHERE id = ?1",
    ] {
        let conn = test_conn();
        let id = SandboxId::new().to_string();
        let node_execution_id = SandboxActivationAttemptId::new();
        insert_test_sandbox(&conn, &id, SandboxState::Started);
        conn.execute(
            "UPDATE sandboxes
                SET user = ?1,
                    state_changed_at = '100',
                    space_api_route_execution_generation = 1,
                    node_execution_id = ?2,
                    pid = 4242
              WHERE id = ?3",
            params![platform_owner.as_str(), node_execution_id.to_string(), id],
        )
        .unwrap();
        conn.execute(mutation, params![id]).unwrap();
        let before = database_rows(&conn);
        let witness = SupersededExecutionWitness {
            state: SandboxState::Started,
            execution_generation: gen1,
            state_changed_at: "100".to_string(),
            requested_id_reuse_at: None,
            node_execution_id,
            pid: Some(4242),
            owner: platform_owner.clone(),
        };
        assert_eq!(
            claim_superseded_execution_for_eviction(&conn, &id, &witness).unwrap(),
            LocalEvictionClaim::Moved,
            "mutation must block SupersededExecution claim: {mutation}"
        );
        assert_eq!(database_rows(&conn), before);
    }

    // Suspended is never claimable by SupersededExecution; store matching
    // identity fields so the SQL lifecycle check itself is what refuses.
    let conn = test_conn();
    let id = SandboxId::new().to_string();
    let suspended_exec_id = SandboxActivationAttemptId::new();
    insert_test_sandbox(&conn, &id, SandboxState::Suspended);
    conn.execute(
        "UPDATE sandboxes
            SET user = ?1,
                state_changed_at = '100',
                space_api_route_execution_generation = 1,
                node_execution_id = ?2,
                pid = NULL
          WHERE id = ?3",
        params![platform_owner.as_str(), suspended_exec_id.to_string(), id],
    )
    .unwrap();
    let witness = SupersededExecutionWitness {
        state: SandboxState::Started,
        execution_generation: gen1,
        state_changed_at: "100".to_string(),
        requested_id_reuse_at: None,
        node_execution_id: suspended_exec_id,
        pid: None,
        owner: platform_owner,
    };
    assert_eq!(
        claim_superseded_execution_for_eviction(&conn, &id, &witness).unwrap(),
        LocalEvictionClaim::Moved
    );
}
