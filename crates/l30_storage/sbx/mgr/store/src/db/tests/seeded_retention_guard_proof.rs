//! Seeded-marker fixture proof for the retention-guard subset with no writer enabled.

use super::*;
use crate::db::eviction::{
    QuarantinedEvictionClaim, claim_deleted_suspended_sandbox_for_eviction,
    claim_failed_restoring_sandbox_for_eviction, claim_quarantined_sandbox_for_eviction,
    claim_retired_teardown_execution_for_release, claim_stale_upgrade_copy_for_eviction,
    claim_stopped_sandbox_for_eviction, claim_suspended_sandbox_for_eviction,
    claim_teardown_suspend_failed_sandbox_for_eviction,
};
use crate::db::eviction_scan::{idle_suspended_candidates, legacy_reupload_candidates};
use crate::db::quarantine::PauseFailedRecoveryTarget;
use crate::db::quarantine_recovery::{
    ClaimedQuarantineRecoveryCandidate, PlanRejectionRunEffect, QuarantineAdoptionOutcome,
    adopt_quarantine_cleanup_episode, claim_quarantine_recovery_candidate,
    publish_orphan_quarantine_recovered_artifact, scan_quarantine_recovery_candidates,
};
use crate::db::state_write::{StateWriteOutcome, edges, update_state_from};
use pplx_space_accounts::NodeId;

const SEEDED_MARKER: &str = "restore_upgrade_retained_backup: attempt-1";

fn assert_state(conn: &Connection, id: &str, state: SandboxState, reason: Option<&str>) {
    let row = get_sandbox(conn, id).unwrap().unwrap();
    assert_eq!(row.state, SandboxStatus::Unowned(state));
    assert_eq!(row.failure_reason.as_deref(), reason);
}

fn assert_recovery_membership(conn: &Connection, id: &str, expected: bool) {
    let listed = list_requested_cleanup_recovery_candidate_ids(conn)
        .unwrap()
        .into_iter()
        .any(|s| s.to_string() == id);
    let paged = cleanup_recovery_page(conn, None, 128)
        .unwrap()
        .ids
        .iter()
        .any(|s| s == id);
    assert_eq!(
        (listed, paged),
        (expected, expected),
        "recovery membership for {id}"
    );
}

fn seed_blob_reason(conn: &Connection, id: &str) {
    conn.execute(
        "UPDATE sandboxes SET failure_reason = X'deadbeef' WHERE id = ?1",
        params![id],
    )
    .unwrap();
}

fn col_str(conn: &Connection, id: &str, col: &str) -> String {
    conn.query_row(
        &format!("SELECT {col} FROM sandboxes WHERE id = ?1"),
        params![id],
        |r| r.get(0),
    )
    .unwrap()
}

fn seed_failure_reason(conn: &Connection, id: &str, reason: &str) {
    conn.execute(
        "UPDATE sandboxes SET failure_reason = ?1 WHERE id = ?2",
        params![reason, id],
    )
    .unwrap();
}

fn insert_row(conn: &Connection, label: &str, state: SandboxState) -> String {
    let id = SandboxId::new().to_string();
    insert_test_sandbox(conn, TestSandboxInsert::new(&id, label, state));
    id
}

fn complete_row_intent(
    conn: &Connection,
    id: &str,
    completion: CleanupCompletion,
    artifact: Option<(LocalArtifactId, &str)>,
) -> CompleteRowIntentCleanupDisposition {
    complete_row_intent_cleanup_for_job(conn, id, completion, artifact, None, None).unwrap()
}

fn assert_row_and_marker_preserved(conn: &Connection, id: &str, path_label: &str) {
    let row = get_sandbox(conn, id)
        .unwrap()
        .unwrap_or_else(|| panic!("{path_label}: deleted {id}"));
    assert_ne!(
        row.state.unowned(),
        Some(SandboxState::Deleting),
        "{path_label}: deleting"
    );
    assert!(
        suspend_evidence_requires_retention(row.failure_reason.as_deref()),
        "{path_label}: lost retention marker ({:?})",
        row.failure_reason
    );
}

fn request_creating_delete_episode(
    conn: &Connection,
    label: &str,
    completion: CleanupCompletion,
    exec_gen: Option<ExecutionGeneration>,
) -> (String, SandboxCleanupEpisodeId) {
    let id = SandboxId::new().to_string();
    let cleanup_id = SandboxCleanupEpisodeId::new();
    let params = TestSandboxInsert::new(&id, label, SandboxState::Creating);
    insert_sandbox_with_cleanup_episode_and_route_evidence(
        conn,
        params.insert_params(
            &SandboxRuntimeLabel::parse(params.uuid8.clone()).unwrap(),
            &SandboxOwner::parse(params.user.clone()).unwrap(),
        ),
        CleanupEpisodeSpec {
            id: cleanup_id,
            completion,
            keep_filesystem: false,
            entered_from_state: None,
            activation_state: SandboxState::Creating,
            execution_generation: exec_gen,
            activation_attempt_id: None,
        },
        None,
        None,
        None,
    )
    .unwrap();
    request_cleanup_episode(
        conn,
        &id,
        cleanup_id,
        SandboxQuarantineReasonCode::RuntimeProbeInconsistent,
        "creating failed",
    )
    .unwrap();
    (id, cleanup_id)
}

fn setup_quarantined_restore_row(
    conn: &Connection,
    label: &str,
    failure_msg: &str,
    live_node: Option<NodeId>,
) -> (SandboxId, String) {
    let sandbox_id = SandboxId::new();
    let id = sandbox_id.to_string();
    insert_test_sandbox(
        conn,
        TestSandboxInsert::new(&id, label, SandboxState::Restoring),
    );
    let art = LocalArtifactId::new();
    let snap = format!("/cache/{label}/snapshot");
    insert_local_artifact(
        conn,
        &id,
        art,
        ArtifactKind::Full,
        ArtifactOrigin::Suspend,
        None,
        &snap,
    )
    .unwrap();
    conn.execute(
        "UPDATE sandboxes SET current_local_artifact_id = ?1, current_local_artifact_kind = 'full',
                current_local_artifact_origin = 'suspend', space_api_route_execution_generation = 7
          WHERE id = ?2",
        params![art.to_string(), &id],
    )
    .unwrap();
    if let Some(node_id) = live_node {
        seed_live_runtime_ownership(conn, &id, node_id);
    }
    assert!(
        mark_restoring_quarantined(
            conn,
            &id,
            SandboxQuarantineReasonCode::RestoreFirecrackerLaunchFailed,
            failure_msg,
        )
        .unwrap()
    );
    (sandbox_id, id)
}

fn claim_single_recovery(conn: &Connection) -> ClaimedQuarantineRecoveryCandidate {
    let [candidate] = scan_quarantine_recovery_candidates(conn)
        .unwrap()
        .candidates
        .try_into()
        .unwrap();
    claim_quarantine_recovery_candidate(conn, &candidate, PlanRejectionRunEffect::Leaves)
        .unwrap()
        .unwrap()
}

fn seed_live_runtime_ownership(conn: &Connection, id: &str, node_id: NodeId) {
    conn.execute(
        "UPDATE sandboxes
            SET pid = 4242, slot = 7,
                vsock_uds_path = '/run/sbx/vsock.sock',
                api_socket_path = '/run/sbx/api.sock',
                space_api_route_generation = 11,
                space_api_route_node_id = ?2,
                space_api_route_execution_generation = 7
          WHERE id = ?1",
        params![id, node_id.to_string()],
    )
    .unwrap();
}

fn request_activation_cleanup(
    conn: &Connection,
    id: &str,
    from: SandboxState,
    kind: ActivationKind,
) -> SandboxCleanupEpisodeId {
    let ep = begin_activation_with_route_evidence(
        conn,
        id,
        from,
        kind,
        Some(ExecutionGeneration::new(3).unwrap()),
        Some(SandboxActivationAttemptId::new()),
        ActivationRouteAdmission::default(),
    )
    .unwrap()
    .unwrap();
    request_cleanup_episode(
        conn,
        id,
        ep.id,
        SandboxQuarantineReasonCode::RuntimeProbeInconsistent,
        "activation failed",
    )
    .unwrap();
    ep.id
}

fn setup_orphan_publish_claimed(
    conn: &Connection,
) -> (
    String,
    ClaimedQuarantineRecoveryCandidate,
    ExecutionGeneration,
) {
    let id = setup_quarantine_recovery_episode(
        conn,
        SandboxQuarantineReasonCode::OrphanedSandboxRowMissing,
    )
    .to_string();
    let claimed = claim_single_recovery(conn);
    conn.execute(
        "UPDATE sandboxes SET state = 'restoring' WHERE id = ?1",
        params![&id],
    )
    .unwrap();
    let generation = ExecutionGeneration::new(9).unwrap();
    assert!(set_orphan_quarantine_recovery_generation(conn, &claimed, generation).unwrap());
    (id, claimed, generation)
}

fn adopt_recovery(
    conn: &Connection,
    claimed: &ClaimedQuarantineRecoveryCandidate,
    path: &str,
) -> QuarantineAdoptionOutcome {
    let execution = ExecutionMetadata::initial_firecracker(Arch::Aarch64, vec![]);
    adopt_quarantine_cleanup_episode(
        conn,
        claimed,
        adoption_witness(claimed),
        ExecutionGeneration::new(7).unwrap(),
        SandboxCleanupEpisodeId::new(),
        &execution,
        path,
    )
    .unwrap()
}

fn assert_live_runtime_ownership_preserved(
    conn: &Connection,
    id: &str,
    node_id: NodeId,
    label: &str,
) {
    let row = get_sandbox(conn, id)
        .unwrap()
        .unwrap_or_else(|| panic!("{label}: row missing"));
    let route = &row.space_api_route_identity;
    assert_eq!(row.pid, Some(4242), "{label}");
    assert_eq!(row.slot, Some(7), "{label}");
    assert_eq!(
        row.vsock_uds_path.as_deref(),
        Some("/run/sbx/vsock.sock"),
        "{label}"
    );
    assert_eq!(
        row.api_socket_path.as_deref(),
        Some("/run/sbx/api.sock"),
        "{label}"
    );
    assert_eq!(
        route.route_generation,
        Some(RouteGeneration::new(11).unwrap()),
        "{label}"
    );
    assert_eq!(route.current_node_id, Some(node_id), "{label}");
    assert_eq!(
        route.execution_generation,
        Some(ExecutionGeneration::new(7).unwrap()),
        "{label}"
    );
    assert_eq!(
        row.failure_reason.as_deref(),
        Some(SEEDED_MARKER),
        "{label}"
    );
}

#[test]
fn seeded_marker_blocks_all_eviction_claims_and_teardown_marking() {
    for marker in [
        RESTORE_UPGRADE_RETAINED_BACKUP,
        SEEDED_MARKER,
        "restore_upgrade_retained_backup; attempt-2",
        "restore_upgrade_retained_backup attempt-3",
        SUSPEND_PUBLISH_FAILED_NO_ARTIFACT_RUNTIME_GONE,
        SUSPEND_CAPTURE_UNRESOLVED,
    ] {
        let conn = test_conn();
        let id = insert_row(&conn, "sus", SandboxState::Suspended);
        let art = LocalArtifactId::new();
        adopt_suspended_local_artifact(&conn, &id, art, "/space/cache/sus/snapshot").unwrap();
        seed_failure_reason(&conn, &id, marker);
        let (ts, art_s) = (col_str(&conn, &id, "updated_at"), art.to_string());
        assert!(
            !claim_suspended_sandbox_for_eviction(&conn, &id, Some(&art_s), Some(&ts)).unwrap()
        );
        assert!(
            !claim_deleted_suspended_sandbox_for_eviction(&conn, &id, Some(&art_s), Some(&ts))
                .unwrap()
        );
        let gens = crate::db::eviction::activation_generations(&conn, &id)
            .unwrap()
            .unwrap();
        assert!(!claim_stale_upgrade_copy_for_eviction(&conn, &id, &art_s, &gens).unwrap());
        assert_row_and_marker_preserved(&conn, &id, "suspended eviction claims");

        let rst_id = insert_row(&conn, "rst", SandboxState::Restoring);
        seed_failure_reason(&conn, &rst_id, marker);
        let rst_ts = col_str(&conn, &rst_id, "updated_at");
        assert!(!claim_failed_restoring_sandbox_for_eviction(&conn, &rst_id, &rst_ts).unwrap());
        assert_row_and_marker_preserved(&conn, &rst_id, "failed restoring eviction claim");

        let q_id = insert_row(&conn, "qrt", SandboxState::Quarantined);
        seed_failure_reason(&conn, &q_id, marker);
        let q_ts = col_str(&conn, &q_id, "updated_at");
        assert_eq!(
            claim_quarantined_sandbox_for_eviction(&conn, &q_id, &q_ts).unwrap(),
            QuarantinedEvictionClaim::RetainedFilesystemOnlyCopy
        );
        assert_row_and_marker_preserved(&conn, &q_id, "quarantined eviction claim");

        let st_id = insert_row(&conn, "stp", SandboxState::Stopped);
        seed_failure_reason(&conn, &st_id, marker);
        let st_ts = col_str(&conn, &st_id, "updated_at");
        assert!(!claim_stopped_sandbox_for_eviction(&conn, &st_id, &st_ts).unwrap());
        assert_row_and_marker_preserved(&conn, &st_id, "stopped eviction claim");

        let td_id = insert_row(&conn, "tdn", SandboxState::Paused);
        let (exec_gen, staged) = (ExecutionGeneration::new(7).unwrap(), LocalArtifactId::new());
        begin_teardown_suspend(&conn, &td_id, exec_gen, staged).unwrap();
        stage_teardown_suspend_artifact(&conn, &td_id, exec_gen, staged, "/cache/td/snapshot")
            .unwrap();
        seed_failure_reason(&conn, &td_id, marker);
        assert!(!mark_teardown_suspend_backup_permanently_failed(&conn, &td_id, staged).unwrap());
        let sc = col_str(&conn, &td_id, "state_changed_at");
        assert!(
            !claim_teardown_suspend_failed_sandbox_for_eviction(&conn, &td_id, staged, &sc)
                .unwrap()
        );
        assert!(
            !claim_retired_teardown_execution_for_release(&conn, &td_id, exec_gen, staged).unwrap()
        );
        assert_row_and_marker_preserved(&conn, &td_id, "teardown suspending claims");
    }

    // Fail-closed on non-text SQLite storage class in failure_reason.
    let conn = test_conn();
    let blob_id = insert_row(&conn, "blb", SandboxState::Stopped);
    seed_blob_reason(&conn, &blob_id);
    let ts = col_str(&conn, &blob_id, "updated_at");
    assert!(!claim_stopped_sandbox_for_eviction(&conn, &blob_id, &ts).unwrap());
}

#[test]
fn seeded_marker_excludes_rows_from_eviction_scans() {
    let conn = test_conn();
    let insert_aged = |label: &str, with_art: bool, reason: Option<&str>| {
        let id = insert_row(&conn, label, SandboxState::Suspended);
        if with_art {
            adopt_suspended_local_artifact(
                &conn,
                &id,
                LocalArtifactId::new(),
                &format!("/cache/{label}/snapshot"),
            )
            .unwrap();
        }
        conn.execute(
            "UPDATE sandboxes SET updated_at = '100', failure_reason = ?1 WHERE id = ?2",
            params![reason, &id],
        )
        .unwrap();
        id
    };

    let marked_pinned = insert_aged("mkp", true, Some(SEEDED_MARKER));
    let marked_legacy = insert_aged("mkl", false, Some(RESTORE_UPGRADE_RETAINED_BACKUP));
    let ordinary_pinned = insert_aged("orp", true, None);
    let ordinary_legacy = insert_aged("orl", false, None);

    let idle = idle_suspended_candidates(&conn, 1_000, None, None, 100).unwrap();
    let idle_ids: Vec<&str> = idle.iter().map(|(id, _)| id.as_str()).collect();
    assert!(!idle_ids.contains(&marked_pinned.as_str()));
    assert!(!idle_ids.contains(&marked_legacy.as_str()));
    assert!(idle_ids.contains(&ordinary_pinned.as_str()));

    let legacy = legacy_reupload_candidates(&conn, 1_000, 100).unwrap();
    assert!(!legacy.contains(&marked_legacy));
    assert!(legacy.contains(&ordinary_legacy));
}

#[test]
fn seeded_marker_blocks_inventory_stale_row_delete() {
    let conn = test_conn();
    for (label, state) in [
        ("iqr", SandboxState::Quarantined),
        ("isu", SandboxState::Suspended),
        ("ist", SandboxState::Stopped),
    ] {
        let id = insert_row(&conn, label, state);
        seed_failure_reason(&conn, &id, SEEDED_MARKER);
        let row = get_sandbox(&conn, &id).unwrap().unwrap();
        assert_eq!(
            delete_sandbox_if_inventory_witness_matches(&conn, &row).unwrap(),
            InventoryStaleRowMutation::Deferred(InventoryOwnershipReason::LifecycleOwned),
            "inventory stale-row delete must defer marked {state:?} row"
        );
        assert_row_and_marker_preserved(&conn, &id, "inventory stale-row delete");
    }
}

fn cleanup_work(
    id: &str,
    label: &str,
    cleanup_id: Option<SandboxCleanupEpisodeId>,
    completion: CleanupCompletion,
    keep_filesystem: bool,
) -> cleanup_jobs::CleanupWork {
    cleanup_jobs::CleanupWork {
        version: 1,
        sandbox_id: id.parse().unwrap(),
        uuid8: SandboxRuntimeLabel::parse(label.to_owned()).unwrap(),
        execution_generation: None,
        cleanup_id,
        completion,
        keep_filesystem,
        immediate_kill: false,
        guest_flush: cleanup_jobs::GuestFlush::Unrequested,
        published_artifact: None,
    }
}

#[test]
fn seeded_marker_blocks_row_intent_dispatch_and_completion_and_recovery_scan() {
    let conn = test_conn();
    let id = insert_row(&conn, "rid", SandboxState::Deleting);
    assert!(set_cleanup_intent(&conn, &id, false, CleanupCompletion::DeleteRow).unwrap());
    seed_failure_reason(&conn, &id, SEEDED_MARKER);

    // Ownership check stays true for state writers; dispatch guard fails closed.
    assert!(cleanup_intent_current(&conn, &id, CleanupCompletion::DeleteRow).unwrap());
    assert!(!cleanup_intent_dispatchable(&conn, &id, CleanupCompletion::DeleteRow).unwrap());
    let work = cleanup_work(&id, "rid", None, CleanupCompletion::DeleteRow, false);
    assert!(!cleanup_jobs::current(&conn, &work).unwrap());

    // Recovery scans exclude marked destructive row-intents and unowned deleting rows.
    let unowned_del = insert_row(&conn, "udl", SandboxState::Deleting);
    seed_failure_reason(&conn, &unowned_del, SEEDED_MARKER);

    let stop_id = insert_row(&conn, "rks", SandboxState::Stopping);
    assert!(set_cleanup_intent(&conn, &stop_id, true, CleanupCompletion::MarkStopped).unwrap());
    seed_failure_reason(&conn, &stop_id, SEEDED_MARKER);
    assert!(cleanup_intent_dispatchable(&conn, &stop_id, CleanupCompletion::MarkStopped).unwrap());
    let stale_stop = cleanup_work(&stop_id, "rks", None, CleanupCompletion::MarkStopped, false);
    assert!(!cleanup_jobs::current(&conn, &stale_stop).unwrap());

    assert_recovery_membership(&conn, &id, false);
    assert_recovery_membership(&conn, &unowned_del, false);
    assert_recovery_membership(&conn, &stop_id, true);

    // Completion also refuses without deleting the row.
    assert_eq!(
        complete_row_intent(&conn, &id, CleanupCompletion::DeleteRow, None),
        CompleteRowIntentCleanupDisposition::Superseded
    );
    assert_eq!(col_str(&conn, &id, "failure_reason"), SEEDED_MARKER);

    // Non-text failure_reason fails closed in cleanup_intent_dispatchable too.
    seed_blob_reason(&conn, &id);
    assert!(!cleanup_intent_dispatchable(&conn, &id, CleanupCompletion::DeleteRow).unwrap());
}

#[test]
fn seeded_marker_preserves_marker_on_row_intent_cleanup_settle() {
    let conn = test_conn();
    // MarkStopped settle.
    let stop_id = insert_row(&conn, "ris", SandboxState::Stopping);
    assert!(set_cleanup_intent(&conn, &stop_id, true, CleanupCompletion::MarkStopped).unwrap());
    seed_failure_reason(&conn, &stop_id, SEEDED_MARKER);
    assert_eq!(
        complete_row_intent(&conn, &stop_id, CleanupCompletion::MarkStopped, None),
        CompleteRowIntentCleanupDisposition::Applied
    );
    assert_state(&conn, &stop_id, SandboxState::Stopped, Some(SEEDED_MARKER));

    // MarkSuspended settle on a Suspending row with a registered full artifact.
    let sus_id = insert_row(&conn, "riu", SandboxState::Suspending);
    let art = LocalArtifactId::new();
    insert_local_artifact(
        &conn,
        &sus_id,
        art,
        ArtifactKind::Full,
        ArtifactOrigin::Suspend,
        None,
        "/cache/riu/snapshot",
    )
    .unwrap();
    assert!(set_cleanup_intent(&conn, &sus_id, true, CleanupCompletion::MarkSuspended).unwrap());
    seed_failure_reason(&conn, &sus_id, SEEDED_MARKER);
    assert_eq!(
        complete_row_intent(
            &conn,
            &sus_id,
            CleanupCompletion::MarkSuspended,
            Some((art, "/cache/riu/snapshot"))
        ),
        CompleteRowIntentCleanupDisposition::Applied
    );
    assert_state(&conn, &sus_id, SandboxState::Suspended, Some(SEEDED_MARKER));
    assert_eq!(
        get_sandbox(&conn, &sus_id)
            .unwrap()
            .unwrap()
            .current_local_artifact_id,
        Some(art)
    );

    // Non-deleting row intent with keep_filesystem = false fails closed on dispatch & recovery.
    let drop_fs_id = insert_row(&conn, "dfs", SandboxState::Stopping);
    assert!(set_cleanup_intent(&conn, &drop_fs_id, false, CleanupCompletion::MarkStopped).unwrap());
    seed_failure_reason(&conn, &drop_fs_id, SEEDED_MARKER);
    assert!(
        !cleanup_intent_dispatchable(&conn, &drop_fs_id, CleanupCompletion::MarkStopped).unwrap()
    );
    assert_recovery_membership(&conn, &drop_fs_id, false);
}

#[test]
fn seeded_marker_blocks_cleanup_episode_delete_row_pool_clone_rearm_and_recovery_scan() {
    for completion in [
        CleanupCompletion::DeleteRow,
        CleanupCompletion::DeletePoolClone,
    ] {
        let conn = test_conn();
        let exec_gen = (completion != CleanupCompletion::DeletePoolClone)
            .then(|| ExecutionGeneration::new(1).unwrap());
        let (id, cleanup_id) = request_creating_delete_episode(&conn, "epd", completion, exec_gen);
        // Post-request marker (pre-request overwrite preservation in
        // `request_cleanup_episode_in` is a separate writer-on follow-up).
        seed_failure_reason(&conn, &id, SEEDED_MARKER);

        assert!(!cleanup_episode_current(&conn, &id, cleanup_id).unwrap());
        assert_recovery_membership(&conn, &id, false);
        assert_eq!(
            complete_cleanup_episode_for_job(&conn, &id, cleanup_id, None).unwrap(),
            None
        );
        assert!(cleanup_episode(&conn, &id).unwrap().is_some());
        assert_row_and_marker_preserved(&conn, &id, &format!("cleanup episode {completion:?}"));
    }

    // Quarantined prepared-clone rearm must refuse marked rows so callers never
    // report false deletion or leave an undispatchable requested episode.
    let conn = test_conn();
    let (clone_id, clone_cleanup) =
        request_creating_delete_episode(&conn, "pcr", CleanupCompletion::DeletePoolClone, None);
    quarantine_cleanup_episode(&conn, &clone_id, clone_cleanup, "clone quarantined").unwrap();
    seed_failure_reason(&conn, &clone_id, SEEDED_MARKER);
    assert!(!rearm_prepared_clone_disposal(&conn, &clone_id, clone_cleanup).unwrap());
    assert_state(
        &conn,
        &clone_id,
        SandboxState::Quarantined,
        Some(SEEDED_MARKER),
    );
}

#[test]
fn seeded_marker_preserves_marker_on_cleanup_episode_settle() {
    for (from_state, activation, completion) in [
        (
            SandboxState::Stopped,
            ActivationKind::ColdStart,
            CleanupCompletion::MarkStopped,
        ),
        (
            SandboxState::Suspended,
            ActivationKind::Restore,
            CleanupCompletion::MarkSuspended,
        ),
    ] {
        let conn = test_conn();
        let id = insert_row(&conn, "eps", from_state);
        if from_state == SandboxState::Suspended {
            adopt_suspended_local_artifact(
                &conn,
                &id,
                LocalArtifactId::new(),
                "/cache/eps/snapshot",
            )
            .unwrap();
        }
        let ep_id = request_activation_cleanup(&conn, &id, from_state, activation);
        seed_failure_reason(&conn, &id, SEEDED_MARKER);
        // Stale durable job payload with keep_filesystem=false must fail closed on marked episode.
        let mut stale = cleanup_work(&id, "eps", Some(ep_id), completion, true);
        assert!(cleanup_jobs::current(&conn, &stale).unwrap());
        stale.keep_filesystem = false;
        assert!(!cleanup_jobs::current(&conn, &stale).unwrap());
        assert_eq!(
            complete_cleanup_episode_for_job(&conn, &id, ep_id, None).unwrap(),
            Some(())
        );
        assert_state(&conn, &id, from_state, Some(SEEDED_MARKER));
    }
}

#[test]
fn seeded_marker_blocks_quarantine_recovery_scan_claim_adopt_and_orphan_publish() {
    // Scan + stale candidate claim.
    let conn = test_conn();
    let (sandbox_id, id) =
        setup_quarantined_restore_row(&conn, "qrs", "restore launch failed", None);
    let [candidate] = scan_quarantine_recovery_candidates(&conn)
        .unwrap()
        .candidates
        .try_into()
        .unwrap();
    seed_failure_reason(&conn, &id, SEEDED_MARKER);
    assert!(
        scan_quarantine_recovery_candidates(&conn)
            .unwrap()
            .candidates
            .iter()
            .all(|c| c.sandbox_id != sandbox_id)
    );
    assert!(
        claim_quarantine_recovery_candidate(&conn, &candidate, PlanRejectionRunEffect::Leaves)
            .unwrap()
            .is_none()
    );
    assert_row_and_marker_preserved(&conn, &id, "quarantine recovery scan and claim");

    // Mid-flight adopt refusal.
    let conn = test_conn();
    let (_, id) = setup_quarantined_restore_row(&conn, "adp", "restore launch failed", None);
    let claimed = claim_single_recovery(&conn);
    seed_failure_reason(&conn, &id, SEEDED_MARKER);
    assert_eq!(
        adopt_recovery(&conn, &claimed, "/cache/adp/snapshot"),
        QuarantineAdoptionOutcome::FenceChanged
    );
    assert_row_and_marker_preserved(&conn, &id, "quarantine recovery adopt");

    // Mid-flight orphan publish refusal.
    let conn = test_conn();
    let (id, claimed, generation) = setup_orphan_publish_claimed(&conn);
    seed_failure_reason(&conn, &id, SEEDED_MARKER);
    assert!(
        !publish_orphan_quarantine_recovered_artifact(
            &conn,
            &claimed,
            Some(LocalArtifactId::new()),
            "/cache/orp/snapshot",
            generation,
            SandboxCleanupEpisodeId::new(),
        )
        .unwrap()
    );
    assert_row_and_marker_preserved(&conn, &id, "orphan quarantine recovery publish");
}

#[test]
fn seeded_marker_blocks_pause_failed_watchdog_and_preserves_restage() {
    let conn = test_conn();
    let sandbox_id = pause_failed_test_row(&conn);
    let id = sandbox_id.to_string();
    seed_failure_reason(&conn, &id, SEEDED_MARKER);
    assert!(
        !recover_pause_failed_quarantine(&conn, &sandbox_id, PauseFailedRecoveryTarget::Started)
            .unwrap()
    );
    assert_row_and_marker_preserved(&conn, &id, "pause-failed watchdog recovery");

    // Process-snapshot rollback restage & warm-start restage preserve the marker.
    for (label, warm_start) in [("rbr", false), ("wsr", true)] {
        let restage_id = insert_row(&conn, label, SandboxState::Stopped);
        seed_failure_reason(&conn, &restage_id, SEEDED_MARKER);
        let outcome = if warm_start {
            restage_for_warm_start(&conn, &restage_id).unwrap()
        } else {
            update_state_from(
                &conn,
                &restage_id,
                &edges::PROCESS_SNAPSHOT_ROLLBACK_RESTAGE,
            )
            .unwrap()
        };
        assert_eq!(
            outcome,
            StateWriteOutcome::Applied {
                from: SandboxStatus::Unowned(SandboxState::Stopped)
            }
        );
        assert_state(
            &conn,
            &restage_id,
            SandboxState::Suspended,
            Some(SEEDED_MARKER),
        );
    }
}

#[test]
fn binary_rollback_pre_3440_reader_vs_current_reader() {
    let pre_3440_erase_safety = |state: SandboxState, failure_reason: Option<&str>| {
        if matches!(state, SandboxState::Quarantined | SandboxState::Failed)
            && legacy_suspend_evidence_requires_retention(failure_reason)
        {
            SandboxEraseSafety::RetainedFilesystemOnlyCopy
        } else {
            SandboxEraseSafety::Safe
        }
    };

    let conn = test_conn();
    let id = insert_row(&conn, "rbk", SandboxState::Quarantined);
    seed_failure_reason(&conn, &id, SEEDED_MARKER);
    let row = get_sandbox(&conn, &id).unwrap().unwrap();

    assert_eq!(
        row.erase_safety(),
        SandboxEraseSafety::RetainedFilesystemOnlyCopy
    );
    assert_eq!(
        claim_quarantined_sandbox_for_eviction(&conn, &id, &row.updated_at).unwrap(),
        QuarantinedEvictionClaim::RetainedFilesystemOnlyCopy
    );
    // Pre-#3440 binary classifies the same quarantined B1 row as `Safe`, which
    // would permit quarantined eviction and ordinary Delete; stale-inventory
    // cleanup already defers Quarantined rows by state, while marked Suspended
    // or Stopped rows rely on this PR's marker guard.
    assert_eq!(
        pre_3440_erase_safety(SandboxState::Quarantined, row.failure_reason.as_deref()),
        SandboxEraseSafety::Safe
    );
}

#[test]
fn unmarked_rows_delete_settle_adopt_and_publish_normally() {
    // 1. Quarantine recovery adopt on unmarked row.
    let conn = test_conn();
    let _ = setup_quarantined_restore_row(&conn, "uad", "ordinary restore launch failed", None);
    let claimed = claim_single_recovery(&conn);
    assert_eq!(
        adopt_recovery(&conn, &claimed, "/cache/uad/snapshot"),
        QuarantineAdoptionOutcome::Adopted
    );

    // 2. Orphan quarantine recovery publish on unmarked row.
    let conn = test_conn();
    let (id, claimed, generation) = setup_orphan_publish_claimed(&conn);
    assert!(
        publish_orphan_quarantine_recovered_artifact(
            &conn,
            &claimed,
            Some(LocalArtifactId::new()),
            "/cache/uor/snapshot",
            generation,
            SandboxCleanupEpisodeId::new(),
        )
        .unwrap()
    );
    assert_state(&conn, &id, SandboxState::Suspended, None);

    // 3-9. Watchdog, inventory, row-intent, episodes, settle, and rollback restage.
    let conn = test_conn();
    let sandbox_id = pause_failed_test_row(&conn);
    assert!(
        recover_pause_failed_quarantine(&conn, &sandbox_id, PauseFailedRecoveryTarget::Started)
            .unwrap()
    );
    assert_state(&conn, &sandbox_id.to_string(), SandboxState::Started, None);

    let inv_id = insert_row(&conn, "uin", SandboxState::Suspended);
    seed_failure_reason(&conn, &inv_id, "ordinary failure");
    let observed = get_sandbox(&conn, &inv_id).unwrap().unwrap();
    assert_eq!(
        delete_sandbox_if_inventory_witness_matches(&conn, &observed).unwrap(),
        InventoryStaleRowMutation::Removed
    );
    assert!(get_sandbox(&conn, &inv_id).unwrap().is_none());

    let del_id = insert_row(&conn, "urd", SandboxState::Deleting);
    assert!(set_cleanup_intent(&conn, &del_id, false, CleanupCompletion::DeleteRow).unwrap());
    seed_failure_reason(&conn, &del_id, "ordinary failure");
    assert!(cleanup_intent_dispatchable(&conn, &del_id, CleanupCompletion::DeleteRow).unwrap());
    assert_eq!(
        complete_row_intent(&conn, &del_id, CleanupCompletion::DeleteRow, None),
        CompleteRowIntentCleanupDisposition::Applied
    );
    assert!(get_sandbox(&conn, &del_id).unwrap().is_none());

    for completion in [
        CleanupCompletion::DeleteRow,
        CleanupCompletion::DeletePoolClone,
    ] {
        let exec_gen = (completion != CleanupCompletion::DeletePoolClone)
            .then(|| ExecutionGeneration::new(1).unwrap());
        let (id, cleanup_id) = request_creating_delete_episode(&conn, "ued", completion, exec_gen);
        assert!(cleanup_episode_current(&conn, &id, cleanup_id).unwrap());
        assert_eq!(
            complete_cleanup_episode_for_job(&conn, &id, cleanup_id, None).unwrap(),
            Some(())
        );
        assert!(get_sandbox(&conn, &id).unwrap().is_none());
    }

    let id = insert_row(&conn, "urs", SandboxState::Stopping);
    assert!(set_cleanup_intent(&conn, &id, true, CleanupCompletion::MarkStopped).unwrap());
    seed_failure_reason(&conn, &id, "ordinary failure");
    assert_eq!(
        complete_row_intent(&conn, &id, CleanupCompletion::MarkStopped, None),
        CompleteRowIntentCleanupDisposition::Applied
    );
    assert_state(&conn, &id, SandboxState::Stopped, None);

    let ep_id = insert_row(&conn, "ues", SandboxState::Stopped);
    let cleanup_id = request_activation_cleanup(
        &conn,
        &ep_id,
        SandboxState::Stopped,
        ActivationKind::ColdStart,
    );
    assert_eq!(
        complete_cleanup_episode_for_job(&conn, &ep_id, cleanup_id, None).unwrap(),
        Some(())
    );
    assert_state(
        &conn,
        &ep_id,
        SandboxState::Stopped,
        Some("activation failed"),
    );

    let rb_id = insert_row(&conn, "urb", SandboxState::Stopped);
    seed_failure_reason(&conn, &rb_id, "ordinary failure");
    assert_eq!(
        update_state_from(&conn, &rb_id, &edges::PROCESS_SNAPSHOT_ROLLBACK_RESTAGE).unwrap(),
        StateWriteOutcome::Applied {
            from: SandboxStatus::Unowned(SandboxState::Stopped)
        }
    );
    assert_state(&conn, &rb_id, SandboxState::Suspended, None);
}

#[test]
fn explicit_operator_discard_of_marked_row_deletes_end_to_end() {
    let conn = test_conn();
    let id = insert_row(&conn, "dsc", SandboxState::Quarantined);
    seed_failure_reason(&conn, &id, SEEDED_MARKER);
    assert_eq!(
        get_sandbox(&conn, &id).unwrap().unwrap().erase_safety(),
        SandboxEraseSafety::RetainedFilesystemOnlyCopy
    );

    {
        let tx = immediate_transaction(&conn).unwrap();
        update_state_superseding_activation_in_transaction(&tx, &id, SandboxState::Deleting)
            .unwrap();
        assert!(set_cleanup_intent(&tx, &id, false, CleanupCompletion::DeleteRow).unwrap());
        tx.commit().unwrap();
    }
    let admitted = get_sandbox(&conn, &id).unwrap().unwrap();
    assert_eq!(
        admitted.state,
        SandboxStatus::Unowned(SandboxState::Deleting)
    );
    assert_eq!(admitted.failure_reason, None);
    assert!(cleanup_intent_dispatchable(&conn, &id, CleanupCompletion::DeleteRow).unwrap());
    assert_eq!(
        complete_row_intent(&conn, &id, CleanupCompletion::DeleteRow, None),
        CompleteRowIntentCleanupDisposition::Applied
    );
    assert!(get_sandbox(&conn, &id).unwrap().is_none());
}

#[test]
fn refused_marked_paths_preserve_live_pid_slot_socket_route_ownership() {
    let conn = test_conn();
    let node_id = NodeId::new();

    // 1. Row-intent DeleteRow refusal.
    let id = insert_row(&conn, "or1", SandboxState::Deleting);
    assert!(set_cleanup_intent(&conn, &id, false, CleanupCompletion::DeleteRow).unwrap());
    seed_live_runtime_ownership(&conn, &id, node_id);
    seed_failure_reason(&conn, &id, SEEDED_MARKER);
    assert_eq!(
        complete_row_intent(&conn, &id, CleanupCompletion::DeleteRow, None),
        CompleteRowIntentCleanupDisposition::Superseded
    );
    assert_live_runtime_ownership_preserved(&conn, &id, node_id, "row-intent DeleteRow");

    // 2. Cleanup episode DeleteRow refusal.
    let (id, cleanup_id) = request_creating_delete_episode(
        &conn,
        "or2",
        CleanupCompletion::DeleteRow,
        Some(ExecutionGeneration::new(7).unwrap()),
    );
    seed_live_runtime_ownership(&conn, &id, node_id);
    seed_failure_reason(&conn, &id, SEEDED_MARKER);
    assert_eq!(
        complete_cleanup_episode_for_job(&conn, &id, cleanup_id, None).unwrap(),
        None
    );
    assert_live_runtime_ownership_preserved(&conn, &id, node_id, "cleanup episode DeleteRow");

    // 3. Quarantine recovery adopt refusal.
    let (_sandbox_id, id) =
        setup_quarantined_restore_row(&conn, "or3", "restore launch failed", Some(node_id));
    let claimed = claim_single_recovery(&conn);
    seed_failure_reason(&conn, &id, SEEDED_MARKER);
    assert_eq!(
        adopt_recovery(&conn, &claimed, "/cache/or3/snapshot"),
        QuarantineAdoptionOutcome::FenceChanged
    );
    assert_live_runtime_ownership_preserved(&conn, &id, node_id, "quarantine recovery adopt");

    // 4-5. Pause-failed watchdog recovery & inventory stale-row delete refusals.
    let sandbox_id = pause_failed_test_row(&conn);
    let pf_id = sandbox_id.to_string();
    seed_live_runtime_ownership(&conn, &pf_id, node_id);
    seed_failure_reason(&conn, &pf_id, SEEDED_MARKER);
    assert!(
        !recover_pause_failed_quarantine(&conn, &sandbox_id, PauseFailedRecoveryTarget::Started)
            .unwrap()
    );
    assert_live_runtime_ownership_preserved(&conn, &pf_id, node_id, "pause-failed watchdog");

    let inv_id = insert_row(&conn, "or5", SandboxState::Suspended);
    seed_live_runtime_ownership(&conn, &inv_id, node_id);
    seed_failure_reason(&conn, &inv_id, SEEDED_MARKER);
    let observed = get_sandbox(&conn, &inv_id).unwrap().unwrap();
    assert_eq!(
        delete_sandbox_if_inventory_witness_matches(&conn, &observed).unwrap(),
        InventoryStaleRowMutation::Deferred(InventoryOwnershipReason::LifecycleOwned)
    );
    assert_live_runtime_ownership_preserved(&conn, &inv_id, node_id, "inventory stale-row");
}
