use super::teardown_suspend::{BEFORE_TEARDOWN_SUSPEND_WRITE, TeardownSuspendWrite};
use super::*;
use crate::proto::TeardownSuspendAction;
use crate::service::tests::service_tests::{
    prepare_teardown_suspend_request, runtime_fields, service_with_runtime_probe,
};
use pplx_space_sandbox_model::{
    ExecutionGeneration, RouteGeneration, SandboxActivationAttemptId, SandboxCleanupEpisodeId,
    SpaceApiRouteIdentity,
};

const GENERATION: i64 = 7;

fn generation() -> ExecutionGeneration {
    ExecutionGeneration::new(GENERATION).unwrap()
}

/// A sandbox pod A ran at [`GENERATION`] and suspended, with A's teardown
/// bound to it and its job running.
fn suspended_by_pod_a(conn: &crate::db::Connection) -> String {
    use crate::db::test_fixtures::state_write_fixtures;
    let id = state_write_fixtures::insert_row(conn, SandboxState::Paused);
    crate::db::update_space_api_route_identity(
        conn,
        id.parse().unwrap(),
        &SpaceApiRouteIdentity {
            execution_generation: Some(generation()),
            pod_uid: Some("pod-a".parse().unwrap()),
            ..Default::default()
        },
        crate::auto_lifecycle_delete_receipts::RouteIdentityProvenance::Unfenced,
    )
    .unwrap();
    assert!(crate::db::begin_suspend(conn, &id, LocalArtifactId::new()).unwrap());
    crate::db::complete_row_intent_cleanup_for_job(
        conn,
        &id,
        crate::db::CleanupCompletion::MarkSuspended,
        Some((
            LocalArtifactId::new(),
            &state_write_fixtures::snapshot_path(&id),
        )),
        None,
        None,
    )
    .unwrap();
    crate::db::bind_suspended_teardown_operation(conn, &id, generation()).unwrap();
    id
}

/// Pod B begins restoring the sandbox at [`GENERATION`] and writes its runtime
/// through the service's activation writer.
fn begin_restore_in_pod_b(service: &SandboxManagerService, id: &str) -> SandboxCleanupEpisodeId {
    let sandbox_id: SandboxId = id.parse().unwrap();
    let attempt = SandboxActivationAttemptId::new();
    let route = SpaceApiRouteIdentity {
        sandbox_id: Some(sandbox_id),
        route_generation: Some(RouteGeneration::new(GENERATION as u64).unwrap()),
        execution_generation: Some(generation()),
        current_node_id: Some(crate::service::test_options::test_node_id()),
        substrate_kind: Some(pplx_space_node_model::NodeManagedBy::Kubernetes),
        activation_attempt_id: Some(attempt),
        pod_uid: Some("pod-b".parse().unwrap()),
    };
    let provenance = crate::auto_lifecycle_delete_receipts::RouteIdentityProvenance::ClusterFenced;
    let episode = crate::db::begin_activation_with_route_evidence(
        &service.db.lock().unwrap(),
        id,
        SandboxState::Suspended,
        crate::db::ActivationKind::Restore,
        Some(generation()),
        Some(attempt),
        crate::db::ActivationRouteAdmission {
            evidence: crate::auto_lifecycle_delete_receipts::RouteEvidence::from_identity(
                &route, provenance,
            ),
            ..Default::default()
        },
    )
    .unwrap()
    .expect("the restore claims the suspended row")
    .id;
    let mut fields = runtime_fields(generation(), 7);
    fields.space_api_route_identity = route;
    fields.route_identity_provenance = provenance;
    service
        .update_runtime_fields_for_activation(sandbox_id, episode, fields)
        .expect("pod B's runtime is written at pod A's generation");
    episode
}

fn restore_in_pod_b(service: &SandboxManagerService, id: &str, target: SandboxState) {
    let episode = begin_restore_in_pod_b(service, id);
    let db = service.db.lock().unwrap();
    assert!(crate::db::mark_restore_succeeded(&db, id, target, Some(episode)).unwrap());
    let row = crate::db::get_sandbox(&db, id).unwrap().unwrap();
    assert!(row.state.is_unowned(target));
    assert_eq!(
        row.space_api_route_identity.pod_uid,
        Some("pod-b".parse().unwrap())
    );
}

/// Pod B's restore fails after its runtime was written and is rolled back.
fn roll_back_in_pod_b(service: &SandboxManagerService, id: &str) {
    let episode = begin_restore_in_pod_b(service, id);
    let db = service.db.lock().unwrap();
    crate::db::request_cleanup_episode(
        &db,
        id,
        episode,
        pplx_space_sandbox_model::SandboxQuarantineReasonCode::RuntimeProbeInconsistent,
        "activation failed",
    )
    .unwrap();
    crate::db::complete_cleanup_episode(&db, id, episode)
        .unwrap()
        .unwrap();
}

fn latest_job(service: &SandboxManagerService, id: &str) -> crate::db::TeardownSuspendOperation {
    crate::db::latest_teardown_suspend_operation(&service.db.lock().unwrap(), id)
        .unwrap()
        .unwrap()
}

async fn prepare(
    service: &SandboxManagerService,
    id: &str,
    action: TeardownSuspendAction,
) -> Result<crate::proto::PrepareTeardownSuspendResponse, Status> {
    service
        .prepare_teardown_suspend(crate::service::activation_support::internal_request(
            prepare_teardown_suspend_request(id.to_owned(), GENERATION, action),
        ))
        .await
        .map(Response::into_inner)
}

fn assert_pending(response: Result<crate::proto::PrepareTeardownSuspendResponse, Status>) {
    assert_eq!(
        response.unwrap().outcome(),
        crate::proto::TeardownSuspendOutcome::Pending
    );
}

const ACTIONS: [TeardownSuspendAction; 2] = [
    TeardownSuspendAction::ObserveOnly,
    TeardownSuspendAction::BeginOrJoin,
];

/// Observing a generation another pod restored starts no suspend of it.
#[tokio::test]
async fn observe_only_after_another_pods_restore_starts_no_driver() {
    let conn = crate::db::test_conn();
    let id = suspended_by_pod_a(&conn);
    let service = service_with_runtime_probe(conn, true);
    let first = latest_job(&service, &id).job_id;
    restore_in_pod_b(&service, &id, SandboxState::Started);

    assert_pending(prepare(&service, &id, TeardownSuspendAction::ObserveOnly).await);
    assert!(
        service.teardown_suspend_drivers.is_empty(),
        "observe-only started a driver for pod B's runtime from pod A's job"
    );
    assert_eq!(latest_job(&service, &id).job_id, first);
}

/// Asking to begin after the restore, or after its rollback, opens a new job
/// and starts its driver.
#[tokio::test]
async fn begin_after_an_activation_opens_a_new_job() {
    for rolled_back in [false, true] {
        let conn = crate::db::test_conn();
        let id = suspended_by_pod_a(&conn);
        let service = service_with_runtime_probe(conn, true);
        let first = latest_job(&service, &id).job_id;
        if rolled_back {
            roll_back_in_pod_b(&service, &id);
        } else {
            restore_in_pod_b(&service, &id, SandboxState::Started);
        }

        assert_pending(prepare(&service, &id, TeardownSuspendAction::BeginOrJoin).await);
        assert_eq!(service.teardown_suspend_drivers.len(), 1);
        let job = latest_job(&service, &id);
        assert_ne!(job.job_id, first, "rolled back: {rolled_back}");
        assert_eq!(job.execution_generation, generation());
    }
}

/// Until the activation that ended the job settles, both actions answer
/// Pending and open nothing.
#[tokio::test]
async fn requests_while_the_activation_is_unsettled_are_pending() {
    for action in ACTIONS {
        let conn = crate::db::test_conn();
        let id = suspended_by_pod_a(&conn);
        let service = service_with_runtime_probe(conn, true);
        let first = latest_job(&service, &id).job_id;
        begin_restore_in_pod_b(&service, &id);

        assert_pending(prepare(&service, &id, action).await);
        assert!(service.teardown_suspend_drivers.is_empty());
        assert_eq!(latest_job(&service, &id).job_id, first, "{action:?}");
    }
}

/// The same holds while a cleanup owns the settled row.
#[tokio::test]
async fn requests_while_a_cleanup_is_in_flight_are_pending() {
    for state in [
        SandboxState::Started,
        SandboxState::Paused,
        SandboxState::Suspended,
    ] {
        for action in ACTIONS {
            let conn = crate::db::test_conn();
            let id = suspended_by_pod_a(&conn);
            let service = service_with_runtime_probe(conn, true);
            let first = latest_job(&service, &id).job_id;
            if state == SandboxState::Suspended {
                roll_back_in_pod_b(&service, &id);
            } else {
                restore_in_pod_b(&service, &id, state);
            }
            service
                .db
                .lock()
                .unwrap()
                .execute(
                    "UPDATE sandboxes SET cleanup_completion = 'mark_suspended',
                            cleanup_keep_filesystem = 1 WHERE id = ?1",
                    [&id],
                )
                .unwrap();

            assert_pending(prepare(&service, &id, action).await);
            assert!(service.teardown_suspend_drivers.is_empty());
            assert_eq!(
                latest_job(&service, &id).job_id,
                first,
                "{state} {action:?}"
            );
        }
    }
}

/// A job that failed any other way is still a final answer.
#[tokio::test]
async fn requests_after_another_failure_are_refused() {
    for action in ACTIONS {
        let conn = crate::db::test_conn();
        let id = suspended_by_pod_a(&conn);
        let service = service_with_runtime_probe(conn, true);
        assert!(
            crate::db::fail_teardown_suspend_operation(
                &service.db.lock().unwrap(),
                &id,
                generation(),
                crate::db::TeardownSuspendFailure::Failed,
            )
            .unwrap()
        );
        let first = latest_job(&service, &id).job_id;

        let refused = prepare(&service, &id, action).await.unwrap_err();
        assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
        assert!(service.teardown_suspend_drivers.is_empty());
        assert_eq!(latest_job(&service, &id).job_id, first, "{action:?}");
    }
}

/// Error of the job `job`, and whether it has a retry time.
fn pacing(
    service: &SandboxManagerService,
    job: pplx_space_accounts::JobId,
) -> (Option<String>, bool) {
    service
        .db
        .lock()
        .unwrap()
        .query_row(
            "SELECT error, next_attempt_at IS NOT NULL FROM jobs WHERE job_id = ?1",
            [job],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap()
}

/// A drive that failed on a job an activation has since ended settles without
/// touching the job a later request opened.
#[tokio::test]
async fn a_drive_settling_after_a_new_job_opened_leaves_it_alone() {
    let conn = crate::db::test_conn();
    let id = suspended_by_pod_a(&conn);
    let service = service_with_runtime_probe(conn, true);
    let sandbox_id: SandboxId = id.parse().unwrap();
    let first = latest_job(&service, &id).job_id;
    let refused = teardown_artifact_backup_status(
        ArtifactBackupSubmissionError::Begin {
            error: pplx_space_common_jobs::JobError::permanent("registration refused"),
            superseded_generation: None,
        },
        crate::db::teardown_suspend_status(&service.db.lock().unwrap(), &id)
            .unwrap()
            .unwrap()
            .artifact
            .unwrap()
            .local_artifact_id,
    );
    restore_in_pod_b(&service, &id, SandboxState::Started);
    crate::db::begin_teardown_suspend_operation(&service.db.lock().unwrap(), &id, generation())
        .unwrap();
    let second = latest_job(&service, &id).job_id;
    assert_ne!(second, first);

    for (error, lookup) in [
        (Status::unavailable("cluster unavailable"), None),
        (
            refused,
            Some(&OrgSnapshotConfigResolution::ClusterRowMissing),
        ),
    ] {
        service
            .settle_teardown_suspend_driver_failure(
                sandbox_id,
                generation(),
                Some(first),
                Err(error),
                lookup,
                None,
            )
            .await
            .unwrap_err();
        assert_eq!(pacing(&service, second), (None, false));
        assert_eq!(
            latest_job(&service, &id).status,
            crate::db::TeardownSuspendOperationStatus::Running
        );
    }
}

/// A failed drive defers the job it worked on: the one it was admitted for,
/// or the one active once it has the sandbox's locks.
#[tokio::test]
async fn a_failed_drive_defers_the_job_it_worked_on() {
    for replaced_while_waiting in [false, true] {
        let conn = crate::db::test_conn();
        let id = suspended_by_pod_a(&conn);
        let service = service_with_runtime_probe(conn, true);
        let first = latest_job(&service, &id).job_id;
        let wake = service.auto_lifecycle.wake_lock(&id).lock_owned().await;
        let drive = service.drive_teardown_suspend(
            id.parse().unwrap(),
            generation(),
            SandboxEventTrigger::System,
        );
        tokio::pin!(drive);
        assert!(futures_util::poll!(drive.as_mut()).is_pending());
        if replaced_while_waiting {
            roll_back_in_pod_b(&service, &id);
            crate::db::bind_suspended_teardown_operation(
                &service.db.lock().unwrap(),
                &id,
                generation(),
            )
            .unwrap();
        }
        drop(wake);

        let error = drive.await.unwrap_err();
        let job = latest_job(&service, &id).job_id;
        assert_eq!(job != first, replaced_while_waiting);
        assert_eq!(
            pacing(&service, job),
            (Some(error.message().to_owned()), true)
        );
    }
}

/// A failed drive leaves the job of another generation alone.
#[tokio::test]
async fn a_failed_drive_leaves_another_generations_job_alone() {
    for drive_generation in [GENERATION - 1, GENERATION + 1] {
        let conn = crate::db::test_conn();
        let id = suspended_by_pod_a(&conn);
        let service = service_with_runtime_probe(conn, true);
        let artifact = crate::db::teardown_suspend_status(&service.db.lock().unwrap(), &id)
            .unwrap()
            .unwrap()
            .artifact
            .unwrap()
            .local_artifact_id;
        let latest = latest_job(&service, &id).job_id;
        let sandbox_id: SandboxId = id.parse().unwrap();
        let drive_generation = ExecutionGeneration::new(drive_generation).unwrap();

        let mut job = None;
        let not_owner = service
            .drive_teardown_suspend_inner(
                sandbox_id,
                drive_generation,
                SandboxEventTrigger::System,
                std::path::Path::new(CACHE_DIR),
                None,
                &mut job,
            )
            .await
            .unwrap_err();
        assert_eq!(not_owner.code(), tonic::Code::Aborted);
        let refused = teardown_artifact_backup_status(
            ArtifactBackupSubmissionError::Begin {
                error: pplx_space_common_jobs::JobError::permanent("registration refused"),
                superseded_generation: None,
            },
            artifact,
        );
        for (error, lookup) in [
            (not_owner, None),
            (
                refused,
                Some(&OrgSnapshotConfigResolution::ClusterRowMissing),
            ),
        ] {
            service
                .settle_teardown_suspend_driver_failure(
                    sandbox_id,
                    drive_generation,
                    job,
                    Err(error),
                    lookup,
                    None,
                )
                .await
                .unwrap_err();
            assert_eq!(
                pacing(&service, latest),
                (None, false),
                "{drive_generation}"
            );
            assert_eq!(
                latest_job(&service, &id).status,
                crate::db::TeardownSuspendOperationStatus::Running
            );
        }
    }
}

/// [`prepare`] a begin with `change` landing just before `write`.
async fn begin_with_change_before(
    service: &SandboxManagerService,
    id: &str,
    write: TeardownSuspendWrite,
    change: impl FnOnce(&SandboxManagerService, &str) + 'static,
) -> Result<crate::proto::PrepareTeardownSuspendResponse, Status> {
    let (changed, owned_id) = (service.clone(), id.to_owned());
    BEFORE_TEARDOWN_SUSPEND_WRITE.with(|hook| {
        *hook.borrow_mut() = Some((write, Box::new(move || change(&changed, &owned_id))));
    });
    let response = prepare(service, id, TeardownSuspendAction::BeginOrJoin).await;
    assert!(
        BEFORE_TEARDOWN_SUSPEND_WRITE.with(|hook| hook.borrow().is_none()),
        "the request didn't reach {write:?}"
    );
    response
}

fn claim_for_cleanup(service: &SandboxManagerService, id: &str) {
    service
        .db
        .lock()
        .unwrap()
        .execute(
            "UPDATE sandboxes SET cleanup_completion = 'mark_suspended',
                    cleanup_keep_filesystem = 1 WHERE id = ?1",
            [id],
        )
        .unwrap();
}

/// A suspended row that a second activation or a cleanup takes before the
/// request binds its job: the request waits and opens nothing.
#[tokio::test]
async fn a_claim_before_the_bind_is_pending() {
    type Change = fn(&SandboxManagerService, &str);
    let changes: [(&str, Change); 4] = [
        ("activation", |service, id| {
            begin_restore_in_pod_b(service, id);
        }),
        ("settled activation", |service, id| {
            restore_in_pod_b(service, id, SandboxState::Started);
        }),
        ("cleanup", claim_for_cleanup),
        ("delete", |service, id| {
            crate::db::mark_deleting_superseding_activation(&service.db.lock().unwrap(), id)
                .unwrap();
        }),
    ];
    for (name, change) in changes {
        let conn = crate::db::test_conn();
        let id = suspended_by_pod_a(&conn);
        let service = service_with_runtime_probe(conn, true);
        let first = latest_job(&service, &id).job_id;
        roll_back_in_pod_b(&service, &id);

        let response =
            begin_with_change_before(&service, &id, TeardownSuspendWrite::Open, change).await;
        assert_eq!(
            response
                .map(|response| response.outcome())
                .map_err(|error| error.to_string()),
            Ok(crate::proto::TeardownSuspendOutcome::Pending),
            "{name}"
        );
        assert!(service.teardown_suspend_drivers.is_empty(), "{name}");
        assert_eq!(latest_job(&service, &id).job_id, first, "{name}");
    }
}

/// The same for a started or paused row a suspend or a cleanup takes before
/// the request begins its job.
#[tokio::test]
async fn a_claim_before_the_begin_is_pending() {
    type Change = fn(&SandboxManagerService, &str);
    let suspend: Change = |service, id| {
        assert!(
            crate::db::begin_suspend(&service.db.lock().unwrap(), id, LocalArtifactId::new())
                .unwrap()
        );
    };
    for (name, state, change) in [
        ("suspend", SandboxState::Paused, suspend),
        ("cleanup", SandboxState::Paused, claim_for_cleanup as Change),
        (
            "cleanup",
            SandboxState::Started,
            claim_for_cleanup as Change,
        ),
    ] {
        let conn = crate::db::test_conn();
        let id = suspended_by_pod_a(&conn);
        let service = service_with_runtime_probe(conn, true);
        let first = latest_job(&service, &id).job_id;
        restore_in_pod_b(&service, &id, state);

        let response =
            begin_with_change_before(&service, &id, TeardownSuspendWrite::Open, change).await;
        assert_eq!(
            response
                .map(|response| response.outcome())
                .map_err(|error| error.to_string()),
            Ok(crate::proto::TeardownSuspendOutcome::Pending),
            "{name} {state}"
        );
        assert!(
            service.teardown_suspend_drivers.is_empty(),
            "{name} {state}"
        );
        assert_eq!(latest_job(&service, &id).job_id, first, "{name} {state}");
    }
}

/// The backup of the artifact the sandbox is suspended on completes.
fn back_up(service: &SandboxManagerService, id: &str) {
    let db = service.db.lock().unwrap();
    let artifact = crate::db::teardown_suspend_status(&db, id)
        .unwrap()
        .unwrap()
        .artifact
        .unwrap()
        .local_artifact_id;
    crate::db::mark_local_artifact_backup_completed(&db, &artifact.to_string()).unwrap();
}

/// An activation that ends the job and is rolled back before the request
/// completes it leaves nothing to complete: the request waits.
#[tokio::test]
async fn an_activation_before_the_completion_is_pending() {
    let conn = crate::db::test_conn();
    let id = suspended_by_pod_a(&conn);
    let service = service_with_runtime_probe(conn, true);
    back_up(&service, &id);

    assert_pending(
        begin_with_change_before(
            &service,
            &id,
            TeardownSuspendWrite::Complete,
            roll_back_in_pod_b,
        )
        .await,
    );
    let durable = prepare(&service, &id, TeardownSuspendAction::BeginOrJoin)
        .await
        .unwrap();
    assert_eq!(
        durable.outcome(),
        crate::proto::TeardownSuspendOutcome::Durable
    );
}

/// A newer execution's runtime or teardown job still supersedes the request.
#[tokio::test]
async fn a_newer_generation_before_the_write_supersedes() {
    type Change = fn(&SandboxManagerService, &str);
    fn newer() -> ExecutionGeneration {
        ExecutionGeneration::new(GENERATION + 1).unwrap()
    }
    let runtime: Change = |service, id| {
        let db = service.db.lock().unwrap();
        crate::db::update_runtime_fields(&db, id.parse().unwrap(), runtime_fields(newer(), 9))
            .unwrap();
        db.execute("UPDATE sandboxes SET state = 'started' WHERE id = ?1", [id])
            .unwrap();
    };
    let rollback_then_runtime: Change = |service, id| {
        roll_back_in_pod_b(service, id);
        let db = service.db.lock().unwrap();
        crate::db::update_runtime_fields(&db, id.parse().unwrap(), runtime_fields(newer(), 9))
            .unwrap();
    };
    let job: Change = |service, id| {
        crate::db::bind_suspended_teardown_operation(&service.db.lock().unwrap(), id, newer())
            .unwrap();
    };
    let job_then_delete: Change = |service, id| {
        let db = service.db.lock().unwrap();
        crate::db::bind_suspended_teardown_operation(&db, id, newer()).unwrap();
        crate::db::mark_deleting_superseding_activation(&db, id).unwrap();
    };
    let no_job: Change = |service, id| {
        let db = service.db.lock().unwrap();
        db.execute("DELETE FROM jobs WHERE subject_id = ?1", [id])
            .unwrap();
    };
    let mut unexpected = Vec::new();
    for (name, setup, write, change) in [
        (
            "terminal decision",
            roll_back_in_pod_b as Change,
            TeardownSuspendWrite::Close,
            runtime,
        ),
        (
            "begin",
            |service, id| restore_in_pod_b(service, id, SandboxState::Started),
            TeardownSuspendWrite::Open,
            runtime,
        ),
        (
            "bind",
            roll_back_in_pod_b,
            TeardownSuspendWrite::Open,
            runtime,
        ),
        (
            "bind without a job, runtime",
            no_job,
            TeardownSuspendWrite::Open,
            runtime,
        ),
        (
            "bind without a job, job",
            no_job,
            TeardownSuspendWrite::Open,
            job,
        ),
        (
            "bind without a job, job then delete",
            no_job,
            TeardownSuspendWrite::Open,
            job_then_delete,
        ),
        (
            "completion, runtime",
            back_up,
            TeardownSuspendWrite::Complete,
            runtime,
        ),
        (
            "completion, rollback then runtime",
            back_up,
            TeardownSuspendWrite::Complete,
            rollback_then_runtime,
        ),
        (
            "completion, job",
            back_up,
            TeardownSuspendWrite::Complete,
            job,
        ),
    ] {
        let conn = crate::db::test_conn();
        let id = suspended_by_pod_a(&conn);
        let service = service_with_runtime_probe(conn, true);
        setup(&service, &id);

        let outcome = begin_with_change_before(&service, &id, write, change)
            .await
            .map(|response| response.outcome())
            .map_err(|error| error.to_string());
        if outcome != Ok(crate::proto::TeardownSuspendOutcome::Superseded) {
            unexpected.push((name, outcome));
        }
    }
    assert!(unexpected.is_empty(), "{unexpected:#?}");
}
