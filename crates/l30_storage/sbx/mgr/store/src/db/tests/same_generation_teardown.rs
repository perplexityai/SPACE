use super::*;

const GENERATION: i64 = 7;

fn generation() -> ExecutionGeneration {
    ExecutionGeneration::new(GENERATION).unwrap()
}

/// The route of a sandbox at [`GENERATION`] in the pod `uid`.
fn route(uid: &str) -> SpaceApiRouteIdentity {
    SpaceApiRouteIdentity {
        execution_generation: Some(generation()),
        pod_uid: Some(PodUid::parse(uid).unwrap()),
        ..SpaceApiRouteIdentity::default()
    }
}

/// Suspend the paused sandbox `id`; returns the artifact it's suspended on.
fn suspend(conn: &Connection, id: &str, path: &str) -> LocalArtifactId {
    let artifact = LocalArtifactId::new();
    assert!(begin_suspend(conn, id, artifact).unwrap());
    complete_row_intent_cleanup_for_job(
        conn,
        id,
        CleanupCompletion::MarkSuspended,
        Some((artifact, path)),
        None,
        None,
    )
    .unwrap();
    let status = teardown_suspend_status(conn, id).unwrap().unwrap();
    assert!(status.state.is_unowned(SandboxState::Suspended));
    assert_eq!(status.artifact.unwrap().local_artifact_id, artifact);
    artifact
}

/// A sandbox pod A ran at [`GENERATION`] and suspended, with A's running
/// teardown job bound to it. Every write is a production writer.
fn suspended_by_pod_a(conn: &Connection) -> (String, LocalArtifactId) {
    let id = state_write_fixtures::insert_row(conn, SandboxState::Paused);
    update_space_api_route_identity(
        conn,
        id.parse().unwrap(),
        &route("pod-a"),
        crate::auto_lifecycle_delete_receipts::RouteIdentityProvenance::Unfenced,
    )
    .unwrap();
    let artifact = suspend(conn, &id, &state_write_fixtures::snapshot_path(&id));
    bind_suspended_teardown_operation(conn, &id, generation()).unwrap();
    (id, artifact)
}

/// Admit a restore of the suspended sandbox at [`GENERATION`].
fn begin_restore(conn: &Connection, id: &str) -> SandboxCleanupEpisodeId {
    begin_activation_with_route_evidence(
        conn,
        id,
        SandboxState::Suspended,
        ActivationKind::Restore,
        Some(generation()),
        Some(SandboxActivationAttemptId::new()),
        ActivationRouteAdmission::default(),
    )
    .unwrap()
    .expect("the restore is admitted under the running teardown")
    .id
}

/// Write the runtime the restore `episode` started in `pod`.
fn write_runtime(conn: &Connection, id: &str, episode: SandboxCleanupEpisodeId, pod: &str) {
    let mut fields = runtime_fields(generation());
    fields.space_api_route_identity = route(pod);
    let superseded =
        update_runtime_fields_for_activation(conn, id.parse().unwrap(), episode, fields).unwrap();
    assert_eq!(superseded, None, "no other generation took the job over");
    let row = get_sandbox(conn, id).unwrap().unwrap();
    assert_eq!(
        row.space_api_route_identity.pod_uid,
        Some(PodUid::parse(pod).unwrap())
    );
}

fn restore(conn: &Connection, id: &str, pod: &str, target: SandboxState) {
    let episode = begin_restore(conn, id);
    write_runtime(conn, id, episode, pod);
    assert!(mark_restore_succeeded(conn, id, target, Some(episode)).unwrap());
}

/// Roll the restore `episode` back to `suspended`.
fn roll_back(conn: &Connection, id: &str, episode: SandboxCleanupEpisodeId) {
    request_cleanup_episode(
        conn,
        id,
        episode,
        SandboxQuarantineReasonCode::RuntimeProbeInconsistent,
        "activation failed",
    )
    .unwrap();
    complete_cleanup_episode(conn, id, episode)
        .unwrap()
        .unwrap();
}

/// Status and error of each teardown job, oldest first.
fn jobs(conn: &Connection, id: &str) -> Vec<(String, Option<String>)> {
    conn.prepare(
        "SELECT status, error FROM jobs WHERE kind = ?1 AND subject_id = ?2
          ORDER BY created_at, job_id",
    )
    .unwrap()
    .query_map([TEARDOWN_SUSPEND_JOB_KIND, id], |row| {
        Ok((row.get(0)?, row.get(1)?))
    })
    .unwrap()
    .collect::<rusqlite::Result<_>>()
    .unwrap()
}

fn running() -> (String, Option<String>) {
    ("running".to_owned(), None)
}

fn ended() -> (String, Option<String>) {
    (
        "failed".to_owned(),
        Some("ended by an activation at its generation".to_owned()),
    )
}

/// What a request that may open a job does with the row's settled state.
fn request(conn: &Connection, id: &str) -> Result<TeardownSuspendClaim> {
    let state = get_sandbox(conn, id)?
        .ok_or(rusqlite::Error::QueryReturnedNoRows)?
        .state;
    if state.is_unowned(SandboxState::Suspended) {
        bind_suspended_teardown_operation(conn, id, generation())
    } else {
        begin_teardown_suspend_operation(conn, id, generation())
    }
}

#[test]
fn an_activation_ends_the_running_teardown_of_its_generation() {
    for pod in ["pod-b", "pod-a"] {
        for target in [SandboxState::Started, SandboxState::Paused] {
            let conn = test_conn();
            let (id, _) = suspended_by_pod_a(&conn);
            assert_eq!(jobs(&conn, &id), [running()]);

            restore(&conn, &id, pod, target);
            assert_eq!(jobs(&conn, &id), [ended()], "{pod} {target}");
            assert!(!teardown_suspend_operation_running_for(&conn, &id, generation()).unwrap());

            request(&conn, &id).unwrap();
            assert_eq!(jobs(&conn, &id), [ended(), running()], "{pod} {target}");
        }
    }
}

#[test]
fn a_teardown_after_the_next_suspend_binds_that_suspends_artifact() {
    let conn = test_conn();
    let (id, first) = suspended_by_pod_a(&conn);
    restore(&conn, &id, "pod-b", SandboxState::Paused);
    let second = suspend(&conn, &id, "/cache/b/snapshot");
    assert_ne!(first, second);

    request(&conn, &id).unwrap();
    assert_eq!(jobs(&conn, &id), [ended(), running()]);
    let status = teardown_suspend_status(&conn, &id).unwrap().unwrap();
    assert_eq!(status.artifact.unwrap().local_artifact_id, second);
}

/// A rolled-back activation returns the row to the first suspend's artifact.
/// A teardown opened then is for that artifact, and the pod's next activation
/// ends it although the row already names that pod.
#[test]
fn a_teardown_after_a_rolled_back_activation_keeps_the_suspended_artifact() {
    let conn = test_conn();
    let (id, artifact) = suspended_by_pod_a(&conn);
    let before = teardown_suspend_status(&conn, &id)
        .unwrap()
        .unwrap()
        .artifact;
    let episode = begin_restore(&conn, &id);
    write_runtime(&conn, &id, episode, "pod-b");
    assert_eq!(jobs(&conn, &id), [ended()]);
    roll_back(&conn, &id, episode);

    request(&conn, &id).unwrap();
    assert_eq!(jobs(&conn, &id), [ended(), running()]);
    let status = teardown_suspend_status(&conn, &id).unwrap().unwrap();
    assert!(status.state.is_unowned(SandboxState::Suspended));
    assert_eq!(status.artifact, before);
    assert_eq!(status.artifact.unwrap().local_artifact_id, artifact);

    restore(&conn, &id, "pod-b", SandboxState::Started);
    assert_eq!(jobs(&conn, &id), [ended(), ended()]);
}

#[test]
fn no_job_opens_until_the_activation_and_its_cleanup_settle() {
    let conn = test_conn();
    let (id, _) = suspended_by_pod_a(&conn);
    let episode = begin_restore(&conn, &id);
    write_runtime(&conn, &id, episode, "pod-b");
    let refused = |conn: &Connection| {
        assert!(!teardown_suspend_retry_admissible(conn, &id, generation()).unwrap());
        assert_eq!(
            begin_teardown_suspend_operation(conn, &id, generation()).unwrap(),
            TeardownSuspendClaim::AwaitingActivation
        );
        assert_eq!(
            bind_suspended_teardown_operation(conn, &id, generation()).unwrap(),
            TeardownSuspendClaim::AwaitingActivation
        );
        assert_eq!(jobs(conn, &id), [ended()]);
    };
    refused(&conn);

    roll_back(&conn, &id, episode);
    for state in ["suspended", "started", "paused"] {
        conn.execute(
            "UPDATE sandboxes SET state = ?1, cleanup_completion = 'mark_suspended',
                    cleanup_keep_filesystem = 1 WHERE id = ?2",
            [state, id.as_str()],
        )
        .unwrap();
        refused(&conn);
    }
}

/// Only a job an activation ended may be followed by another on a suspended
/// row. Any other failure at the generation is final there.
#[test]
fn a_suspended_row_refuses_another_job_after_any_other_failure() {
    for reason in [
        TeardownSuspendFailure::Missing,
        TeardownSuspendFailure::Deleted,
        TeardownSuspendFailure::Deleting,
        TeardownSuspendFailure::Quarantined,
        TeardownSuspendFailure::Failed,
        TeardownSuspendFailure::BackupUnavailable,
        TeardownSuspendFailure::Reconciled,
    ] {
        let conn = test_conn();
        let (id, _) = suspended_by_pod_a(&conn);
        let episode = begin_restore(&conn, &id);
        write_runtime(&conn, &id, episode, "pod-b");
        roll_back(&conn, &id, episode);
        request(&conn, &id).unwrap();
        // The newest job decides, whatever ended the one before it.
        assert!(fail_teardown_suspend_operation(&conn, &id, generation(), reason).unwrap());

        assert!(!teardown_suspend_ended_by_activation(&conn, &id, generation()).unwrap());
        assert!(request(&conn, &id).unwrap_err().is_no_rows(), "{reason}");
        assert_eq!(
            jobs(&conn, &id),
            [
                ended(),
                ("failed".to_owned(), Some(reason.as_str().to_owned()))
            ]
        );
    }
}

#[test]
fn an_activation_whose_runtime_write_misses_leaves_the_job_running() {
    let conn = test_conn();
    let (id, _) = suspended_by_pod_a(&conn);
    begin_restore(&conn, &id);
    let mut fields = runtime_fields(generation());
    fields.space_api_route_identity = route("pod-b");

    let missed = update_runtime_fields_for_activation(
        &conn,
        id.parse().unwrap(),
        SandboxCleanupEpisodeId::new(),
        fields,
    );
    assert!(auto_lifecycle_delete_receipts::is_lifecycle_execution_fence(&missed.unwrap_err()));
    assert_eq!(jobs(&conn, &id), [running()]);
}

#[test]
fn an_activation_is_refused_at_a_completed_teardowns_generation() {
    let conn = test_conn();
    let (id, _) = suspended_by_pod_a(&conn);
    conn.execute(
        "UPDATE jobs SET status = 'completed' WHERE subject_id = ?1",
        [&id],
    )
    .unwrap();
    let episode = begin_restore(&conn, &id);
    let mut fields = runtime_fields(generation());
    fields.space_api_route_identity = route("pod-b");
    assert!(
        update_runtime_fields_for_activation(&conn, id.parse().unwrap(), episode, fields)
            .unwrap_err()
            .is_invalid_query()
    );
}

/// Error and retry time of the job `job`.
fn pacing(conn: &Connection, job: JobId) -> (Option<String>, Option<String>) {
    conn.query_row(
        "SELECT error, next_attempt_at FROM jobs WHERE job_id = ?1",
        [job],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )
    .unwrap()
}

/// A drive defers and fails only the job it worked on. Once an activation has
/// ended that job, neither reaches the next job at the generation, whether the
/// row was restored or rolled back; both leave the row on the same artifact.
#[test]
fn a_drive_settles_only_its_own_job() {
    for rolled_back in [false, true] {
        let conn = test_conn();
        let (id, artifact) = suspended_by_pod_a(&conn);
        let latest = || {
            latest_teardown_suspend_operation(&conn, &id)
                .unwrap()
                .unwrap()
                .job_id
        };
        let first = latest();
        defer_teardown_suspend_retry(&conn, first, "first").unwrap();
        let (error, retry_at) = pacing(&conn, first);
        assert_eq!(error.as_deref(), Some("first"));
        assert!(retry_at.is_some());
        assert!(!teardown_suspend_retry_due(&conn, &id, generation()).unwrap());

        if rolled_back {
            let episode = begin_restore(&conn, &id);
            write_runtime(&conn, &id, episode, "pod-b");
            roll_back(&conn, &id, episode);
        } else {
            restore(&conn, &id, "pod-b", SandboxState::Started);
        }
        request(&conn, &id).unwrap();
        let second = latest();
        assert_ne!(second, first);
        let status = teardown_suspend_status(&conn, &id).unwrap().unwrap();
        assert_eq!(status.artifact.unwrap().local_artifact_id, artifact);

        let ended_job = pacing(&conn, first);
        defer_teardown_suspend_retry(&conn, first, "late").unwrap();
        assert_eq!(pacing(&conn, first), ended_job);
        assert_eq!(pacing(&conn, second), (None, None));
        assert!(teardown_suspend_retry_due(&conn, &id, generation()).unwrap());

        let fail = |job| {
            fail_teardown_suspend_backup_operation(&conn, &id, generation(), job, artifact).unwrap()
        };
        assert!(!fail(first));
        assert_eq!(jobs(&conn, &id), [ended(), running()]);
        assert!(fail(second));
    }
}
