use super::*;
use crate::db::fixture::insert_test_sandbox;

#[test]
fn suspend_disposal_rechecks_the_incarnation_and_restarts_from_the_delete_job() {
    use crate::auto_lifecycle_delete_receipts::RouteIdentityProvenance;
    use crate::db::activation_seal::{ActivationSealRecord, write_activation_seal};

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("manager.db");
    create_test_schema_on_disk(&path);
    let open = || Connection::open_at(&path).unwrap();
    let conn = open();
    let sandbox = SandboxId::new();
    let id = sandbox.to_string();
    let artifact = LocalArtifactId::new();
    insert_test_sandbox(&conn, &id, SandboxState::Paused);
    update_user(
        &conn,
        &id,
        &SandboxOwner::platform_user(pplx_space_accounts::UserId::new()),
    )
    .unwrap();
    update_space_api_route_identity(
        &conn,
        sandbox,
        &SpaceApiRouteIdentity {
            sandbox_id: Some(sandbox),
            current_node_id: Some(pplx_space_accounts::NodeId::new()),
            route_generation: Some(RouteGeneration::new(7).unwrap()),
            execution_generation: Some(ExecutionGeneration::new(7).unwrap()),
            activation_attempt_id: Some(SandboxActivationAttemptId::new()),
            pod_uid: Some(PodUid::parse("pod-7").unwrap()),
            substrate_kind: Some(NodeManagedBy::Kubernetes),
        },
        RouteIdentityProvenance::ClusterFenced,
    )
    .unwrap();
    write_activation_seal(
        &conn,
        ActivationSealRecord {
            generation: 2,
            sealed: true,
        },
    )
    .unwrap();
    begin_suspend(&conn, &id, artifact).unwrap();
    complete_row_intent_cleanup(
        &conn,
        &id,
        CleanupCompletion::MarkSuspended,
        Some((artifact, "/cache/test/snapshot")),
    )
    .unwrap();
    assert!(read::suspend_disposal(&conn, sandbox, 2).unwrap().is_none());
    mark_local_artifact_backup_completed(&conn, &artifact.to_string()).unwrap();
    let first = read::suspend_disposal(&conn, sandbox, 2).unwrap().unwrap();
    drop(conn);
    let conn = open();
    // No implicit claim if the process died waiting for the cluster.
    assert_eq!(
        read::suspend_disposal(&conn, sandbox, 2).unwrap().unwrap(),
        first
    );
    for change in [
        "UPDATE sandboxes SET node_execution_id = ?2 WHERE id = ?1",
        "UPDATE sandboxes SET last_observed_route_activation_id = ?2 WHERE id = ?1",
        "UPDATE sandboxes SET space_api_route_pod_uid = ?2 WHERE id = ?1",
        "UPDATE sandboxes SET current_local_artifact_id = ?2 WHERE id = ?1",
        "INSERT INTO jobs (job_id, kind, status, payload, subject_id, created_at)
            VALUES (?2, 'snapshot_upload', 'cancelling', '{}', ?1, '1')",
    ] {
        let race = dir.path().join("race.db");
        std::fs::copy(&path, &race).unwrap();
        let raced = Connection::open_at(race).unwrap();
        raced
            .execute(change, params![id, uuid::Uuid::now_v7().to_string()])
            .unwrap();
        assert!(!claim_suspend_disposal(&raced, &first).unwrap(), "{change}");
    }
    insert_restore_transfer_scope(
        &conn,
        &id,
        pplx_space_snapshot_model::TransferScopeId::new(),
        Some(first.generation),
        Some(first.route),
        "/cache/test/staging",
    )
    .unwrap();
    assert!(!claim_suspend_disposal(&conn, &first).unwrap());
    retire_restore_transfer_scope(&conn, &id).unwrap();
    write_activation_seal(
        &conn,
        ActivationSealRecord {
            generation: 3,
            sealed: true,
        },
    )
    .unwrap();
    assert!(!claim_suspend_disposal(&conn, &first).unwrap());
    let approved = read::suspend_disposal(&conn, sandbox, 3).unwrap().unwrap();
    assert!(claim_suspend_disposal(&conn, &approved).unwrap());
    assert!(!read::sealed_store_empty(&conn, 3).unwrap());
    assert!(!read::retired_drain_pods(&conn, 3).unwrap()[0].1);
    drop(conn);
    let conn = open();
    assert!(!claim_suspend_disposal(&conn, &approved).unwrap());
    let job_id = pplx_space_common_jobs::db::find_active_job(conn.raw(), cleanup_jobs::KIND, &id)
        .unwrap()
        .unwrap();
    let job = read::cleanup_job(&conn, &job_id).unwrap().unwrap();
    let work = cleanup_jobs::decode(&job.payload).unwrap();
    assert_eq!(work.completion, CleanupCompletion::DeleteRow);
    assert!(cleanup_jobs::current(&conn, &work).unwrap());
    assert!(cleanup_jobs::mark_running(&conn, &job_id).unwrap());
    complete_row_intent_cleanup_for_job(&conn, &id, work.completion, None, None, Some(&job_id))
        .unwrap();
    drop(conn);
    let conn = open();
    assert!(matches!(
        cleanup_jobs::eligibility(&conn, &work).unwrap(),
        cleanup_jobs::CleanupEligibility::Finished(cleanup_jobs::CleanupOutcome::AlreadyApplied)
    ));
    assert!(!claim_suspend_disposal(&conn, &approved).unwrap());
    assert!(read::sealed_store_empty(&conn, 3).unwrap());
    assert!(!read::sealed_store_empty(&conn, 2).unwrap());
    assert!(read::retired_drain_pods(&conn, 3).unwrap()[0].1);
    conn.execute(
        "UPDATE sandbox_execution_delete_receipts SET execution_generation = 8",
        [],
    )
    .unwrap();
    assert!(!read::retired_drain_pods(&conn, 3).unwrap()[0].1);
    conn.execute("DELETE FROM sandbox_execution_delete_receipts", [])
        .unwrap();
    assert!(!read::retired_drain_pods(&conn, 3).unwrap()[0].1);
    assert!(read::sealed_store_empty(&conn, 3).unwrap());
    insert_restore_transfer_scope(
        &conn,
        &id,
        pplx_space_snapshot_model::TransferScopeId::new(),
        Some(first.generation),
        Some(first.route),
        "/cache/test/staging",
    )
    .unwrap();
    assert!(!read::sealed_store_empty(&conn, 3).unwrap());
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
