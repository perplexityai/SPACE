use super::*;
use crate::db::fixture::insert_test_sandbox;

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
fn eviction_claims_refuse_retention_markers_in_every_evictable_state() {
    use crate::db::eviction_scan::{idle_suspended_candidates, legacy_reupload_candidates};
    for expr in [
        format!("'{SUSPEND_PUBLISH_FAILED_NO_ARTIFACT_RUNTIME_GONE}'"),
        format!("'{SUSPEND_CAPTURE_UNRESOLVED}'"),
        "X'01'".to_owned(),
    ] {
        let conn = test_conn();
        let (id, pin) = pinned_suspended(&conn);
        let mark = |sql: &str| conn.execute(sql, [&id]).unwrap();
        let status = || read::sandbox_view(&conn, &id).current_status().unwrap();
        let gens = activation_generations(&conn, &id).unwrap().unwrap();
        mark(&format!(
            "UPDATE sandboxes SET updated_at = '10', failure_reason = {expr} WHERE id = ?1"
        ));
        assert!(!claim_suspended_sandbox_for_eviction(&conn, &id, Some(&pin), None).unwrap());
        assert!(
            !claim_deleted_suspended_sandbox_for_eviction(&conn, &id, Some(&pin), None).unwrap()
        );
        assert!(!claim_stale_upgrade_copy_for_eviction(&conn, &id, &pin, &gens).unwrap());
        assert!(
            idle_suspended_candidates(&conn, 100, None, None, 10)
                .unwrap()
                .is_empty()
        );
        let clear_pin = "current_local_artifact_id = NULL, current_local_artifact_kind = NULL, current_local_artifact_origin = NULL";
        mark(&format!("UPDATE sandboxes SET {clear_pin} WHERE id = ?1"));
        assert!(
            legacy_reupload_candidates(&conn, 100, 10)
                .unwrap()
                .is_empty()
        );

        for (st, exp) in [
            ("stopped", SandboxState::Stopped),
            ("restoring", SandboxState::Restoring),
            ("quarantined", SandboxState::Quarantined),
        ] {
            mark(&format!(
                "UPDATE sandboxes SET state = '{st}', {clear_pin}, \
                 updated_at = '10', failure_reason = {expr} WHERE id = ?1"
            ));
            let c = match exp {
                SandboxState::Stopped => {
                    claim_stopped_sandbox_for_eviction(&conn, &id, "10").unwrap()
                }
                SandboxState::Restoring => {
                    claim_failed_restoring_sandbox_for_eviction(&conn, &id, "10").unwrap()
                }
                SandboxState::Quarantined => matches!(
                    claim_quarantined_sandbox_for_eviction(&conn, &id, "10"),
                    Ok(QuarantinedEvictionClaim::Claimed)
                ),
                _ => unreachable!(),
            };
            assert!(
                !c && status() == Some(Ok(SandboxStatus::from(exp))),
                "{st} {expr}"
            );
        }

        let art = LocalArtifactId::new();
        let gen1 = ExecutionGeneration::new(1).unwrap();
        let (k, o) = (ArtifactKind::Full, ArtifactOrigin::Suspend);
        insert_local_artifact(&conn, &id, art, k, o, None, "/s").unwrap();
        begin_teardown_suspend_operation(&conn, &id, gen1).unwrap();
        mark(&format!(
            "UPDATE sandboxes SET state = 'suspending', cleanup_state = NULL, \
             current_local_artifact_id = '{art}', current_local_artifact_kind = 'full', \
             current_local_artifact_origin = 'suspend', state_changed_at = '10', \
             failure_reason = {expr} WHERE id = ?1"
        ));
        assert!(!claim_retired_teardown_execution_for_release(&conn, &id, gen1, art).unwrap());
        assert!(
            !claim_teardown_suspend_failed_sandbox_for_eviction(&conn, &id, art, "10").unwrap()
        );
        assert_eq!(
            status(),
            Some(Ok(SandboxStatus::Unowned(SandboxState::Suspending)))
        );
    }
}
