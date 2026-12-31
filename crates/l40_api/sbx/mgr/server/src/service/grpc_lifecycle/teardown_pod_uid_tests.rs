//! PrepareTeardownSuspend for a request that names its pod UID.

use pplx_space_accounts::NodeId;
use pplx_space_k8s_ids::PodUid;
use pplx_space_node_model::NodeManagedBy;
use pplx_space_sandbox_model::{
    ExecutionGeneration, RouteGeneration, SandboxActivationAttemptId, SandboxId,
    SpaceApiRouteIdentity,
};
use pplx_space_sbx_mgr_client::proto::{
    PrepareTeardownSuspendResponse, TeardownSuspendAction, TeardownSuspendOutcome,
};

use crate::db::test_fixtures::state_write_fixtures::{
    assert_unchanged, insert_row, insert_suspended_with_artifact, snapshot,
};
use crate::service::SandboxManagerService;
use crate::service::activation_support::internal_request;
use crate::service::tests::service_tests::{
    insert_test_sandbox, node_ctl_request, prepare_teardown_suspend_request, tmplmgr_request,
};
use crate::state::SandboxState;

/// A service, the Sandbox it holds and that Sandbox's runtime generation.
type Setup = (SandboxManagerService, SandboxId, i64);

const GENERATION: i64 = 7;
const OWN: &str = "pod-uid-own";
const OTHER: &str = "pod-uid-other";

fn generation() -> ExecutionGeneration {
    ExecutionGeneration::new(GENERATION).unwrap()
}

/// Names `uid`, or no pod, in the route of `sandbox_id` at [`GENERATION`].
fn name_pod(conn: &crate::db::Connection, sandbox_id: SandboxId, uid: Option<&str>) {
    crate::db::update_space_api_route_identity(
        conn,
        sandbox_id,
        &SpaceApiRouteIdentity {
            route_generation: Some(RouteGeneration::new(GENERATION.unsigned_abs()).unwrap()),
            current_node_id: Some(NodeId::new()),
            execution_generation: Some(generation()),
            activation_attempt_id: Some(SandboxActivationAttemptId::new()),
            substrate_kind: Some(NodeManagedBy::Kubernetes),
            pod_uid: uid.map(|uid| PodUid::parse(uid).unwrap()),
            ..SpaceApiRouteIdentity::default()
        },
        crate::auto_lifecycle_delete_receipts::RouteIdentityProvenance::ClusterFenced,
    )
    .unwrap();
}

/// Writes a route naming `uid` at [`GENERATION`] straight into the row,
/// whatever its state, as an activation's route write leaves it.
fn write_route_pod(conn: &crate::db::Connection, sandbox_id: SandboxId, uid: &str) {
    conn.execute(
        "UPDATE sandboxes
            SET space_api_route_pod_uid = ?1, space_api_route_execution_generation = ?2
          WHERE id = ?3",
        crate::db::fixture::params![uid, GENERATION, sandbox_id.to_string()],
    )
    .unwrap();
}

/// A paused sandbox whose route names `uid` at [`GENERATION`].
fn paused(uid: Option<&str>) -> (crate::db::Connection, SandboxId) {
    let conn = crate::db::test_conn();
    let sandbox_id = SandboxId::new();
    insert_test_sandbox(&conn, &sandbox_id.to_string(), SandboxState::Paused);
    name_pod(&conn, sandbox_id, uid);
    (conn, sandbox_id)
}

async fn prepare(
    service: &SandboxManagerService,
    sandbox_id: SandboxId,
    generation: i64,
    action: TeardownSuspendAction,
    pod_uid: Option<&str>,
) -> Result<PrepareTeardownSuspendResponse, tonic::Status> {
    let mut request = prepare_teardown_suspend_request(sandbox_id.to_string(), generation, action);
    request.pod_uid = pod_uid.map(str::to_owned);
    service
        .prepare_teardown_suspend(internal_request(request))
        .await
        .map(tonic::Response::into_inner)
}

fn outcome(response: &PrepareTeardownSuspendResponse) -> TeardownSuspendOutcome {
    TeardownSuspendOutcome::try_from(response.outcome).unwrap()
}

/// A job this generation can no longer finish is closed by the next poll.
/// Another pod's poll is answered SUPERSEDED before that close, and writes
/// nothing.
#[tokio::test]
async fn teardown_suspend_answers_another_pod_before_closing_the_generation_job() {
    let (conn, sandbox_id) = paused(Some(OTHER));
    let id = sandbox_id.to_string();
    crate::db::begin_teardown_suspend_operation(&conn, &id, generation()).unwrap();
    crate::db::test_fixtures::other_release::lifecycle_under_running_teardown(
        &conn,
        &id,
        SandboxState::Quarantined,
    );
    let service = SandboxManagerService::for_test(conn);
    let before = snapshot(&service.db.lock().unwrap());

    for action in [
        TeardownSuspendAction::BeginOrJoin,
        TeardownSuspendAction::ObserveOnly,
    ] {
        let response = prepare(&service, sandbox_id, GENERATION, action, Some(OWN))
            .await
            .unwrap();
        assert_eq!(
            outcome(&response),
            TeardownSuspendOutcome::Superseded,
            "{action:?}"
        );
        assert!(response.pod_uid_rule_applied, "{action:?}");
        assert_unchanged(
            &format!("{action:?} for another pod"),
            &before,
            &service.db.lock().unwrap(),
        );
    }
    assert!(service.teardown_suspend_drivers.is_empty());

    // The pod the route names closes the job, as a request without a pod
    // UID does.
    let error = prepare(
        &service,
        sandbox_id,
        GENERATION,
        TeardownSuspendAction::ObserveOnly,
        Some(OTHER),
    )
    .await
    .unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert_eq!(
        crate::db::latest_teardown_suspend_operation(&service.db.lock().unwrap(), &id)
            .unwrap()
            .unwrap()
            .status,
        crate::db::TeardownSuspendOperationStatus::Failed
    );
}

/// A pod polls while it owns the sandbox, then another pod takes the sandbox
/// at the same generation. The first pod's next poll, which asks to begin, is
/// answered SUPERSEDED, and no suspend of the other pod's runtime begins.
#[tokio::test]
async fn teardown_suspend_poll_after_another_pod_took_the_generation_begins_nothing() {
    let (conn, sandbox_id) = paused(Some(OWN));
    let service = SandboxManagerService::for_test(conn);

    let first = prepare(
        &service,
        sandbox_id,
        GENERATION,
        TeardownSuspendAction::ObserveOnly,
        Some(OWN),
    )
    .await
    .unwrap();
    assert_eq!(outcome(&first), TeardownSuspendOutcome::Pending);
    assert!(first.pod_uid_rule_applied);

    name_pod(&service.db.lock().unwrap(), sandbox_id, Some(OTHER));
    let before = snapshot(&service.db.lock().unwrap());
    let response = prepare(
        &service,
        sandbox_id,
        GENERATION,
        TeardownSuspendAction::BeginOrJoin,
        Some(OWN),
    )
    .await
    .unwrap();
    assert_eq!(outcome(&response), TeardownSuspendOutcome::Superseded);
    assert!(response.pod_uid_rule_applied);
    assert_unchanged(
        "poll after another pod took the generation",
        &before,
        &service.db.lock().unwrap(),
    );
    assert!(
        crate::db::latest_teardown_suspend_operation(
            &service.db.lock().unwrap(),
            &sandbox_id.to_string()
        )
        .unwrap()
        .is_none()
    );
    assert!(service.teardown_suspend_drivers.is_empty());
}

/// Every answer to a request with a pod UID says the rule was applied, also
/// where the generation alone decides: no row, an older requested
/// generation, and a route without a pod UID. Those answers match a request
/// without a pod UID, which leaves the flag false.
#[tokio::test]
async fn teardown_suspend_marks_every_answer_to_a_request_with_a_pod_uid() {
    let absent = || {
        (
            SandboxManagerService::for_test(crate::db::test_conn()),
            SandboxId::new(),
            GENERATION,
        )
    };
    let older_request = || {
        let (conn, sandbox_id) = paused(Some(OTHER));
        (
            SandboxManagerService::for_test(conn),
            sandbox_id,
            GENERATION - 1,
        )
    };
    let no_route_pod = || {
        let (conn, sandbox_id) = paused(None);
        (
            SandboxManagerService::for_test(conn),
            sandbox_id,
            GENERATION,
        )
    };
    let cases: [(&str, &dyn Fn() -> Setup, _); 3] = [
        ("no row", &absent, TeardownSuspendOutcome::Pending),
        (
            "older requested generation",
            &older_request,
            TeardownSuspendOutcome::Superseded,
        ),
        (
            "route without a pod UID",
            &no_route_pod,
            TeardownSuspendOutcome::Pending,
        ),
    ];
    for (case, setup, expected) in cases {
        for pod_uid in [Some(OWN), None] {
            let (service, sandbox_id, generation) = setup();
            let before = snapshot(&service.db.lock().unwrap());
            let response = prepare(
                &service,
                sandbox_id,
                generation,
                TeardownSuspendAction::ObserveOnly,
                pod_uid,
            )
            .await
            .unwrap();
            assert_eq!(outcome(&response), expected, "{case}, {pod_uid:?}");
            assert_eq!(
                response.pod_uid_rule_applied,
                pod_uid.is_some(),
                "{case}, {pod_uid:?}"
            );
            assert_unchanged(case, &before, &service.db.lock().unwrap());
        }
    }
}

/// A caller that isn't allowed to send PrepareTeardownSuspend is refused
/// before its pod UID is read, so an empty or blank one still gets
/// PermissionDenied. An allowed caller with an empty or blank pod UID gets
/// InvalidArgument. Neither writes anything.
#[tokio::test]
async fn teardown_suspend_authorizes_before_reading_the_pod_uid() {
    let (conn, sandbox_id) = paused(Some(OWN));
    let service = SandboxManagerService::for_test(conn);
    let before = snapshot(&service.db.lock().unwrap());
    let request = |pod_uid: &str| {
        let mut request = prepare_teardown_suspend_request(
            sandbox_id.to_string(),
            GENERATION,
            TeardownSuspendAction::BeginOrJoin,
        );
        request.pod_uid = Some(pod_uid.to_owned());
        request
    };
    for pod_uid in ["", "  "] {
        for (caller, request) in [
            ("template manager", tmplmgr_request(request(pod_uid))),
            ("node-ctl", node_ctl_request(request(pod_uid))),
        ] {
            let error = service
                .prepare_teardown_suspend(request)
                .await
                .expect_err(caller);
            assert_eq!(
                error.code(),
                tonic::Code::PermissionDenied,
                "{caller}, {pod_uid:?}: {error}"
            );
        }
        let error = service
            .prepare_teardown_suspend(internal_request(request(pod_uid)))
            .await
            .expect_err("root");
        assert_eq!(
            error.code(),
            tonic::Code::InvalidArgument,
            "root, {pod_uid:?}: {error}"
        );
        assert!(error.message().contains("invalid pod_uid"), "{error}");
    }
    assert_unchanged("refused callers", &before, &service.db.lock().unwrap());
    assert!(service.teardown_suspend_drivers.is_empty());
}

/// A's suspended backup, whose backup has finished, under an activation of
/// pod B at [`GENERATION`] that restores it: the row is `restoring` and its
/// route names B.
fn restoring_for_other_pod() -> (
    SandboxManagerService,
    SandboxId,
    pplx_space_snapshot_model::LocalArtifactId,
    pplx_space_sandbox_model::SandboxCleanupEpisodeId,
) {
    let conn = crate::db::test_conn();
    let (id, artifact) = insert_suspended_with_artifact(&conn);
    crate::db::mark_local_artifact_backup_completed(&conn, &artifact.to_string()).unwrap();
    let episode = crate::db::begin_activation_with_route_evidence(
        &conn,
        &id,
        SandboxState::Suspended,
        crate::db::ActivationKind::Restore,
        Some(generation()),
        Some(SandboxActivationAttemptId::new()),
        crate::db::ActivationRouteAdmission::default(),
    )
    .unwrap()
    .unwrap();
    let sandbox_id: SandboxId = id.parse().unwrap();
    write_route_pod(&conn, sandbox_id, OTHER);
    (
        SandboxManagerService::for_test(conn),
        sandbox_id,
        artifact,
        episode.id,
    )
}

fn route_pod_uid(service: &SandboxManagerService, sandbox_id: SandboxId) -> Option<String> {
    service
        .db
        .lock()
        .unwrap()
        .query_row(
            "SELECT space_api_route_pod_uid FROM sandboxes WHERE id = ?1",
            [sandbox_id.to_string()],
            |row| row.get(0),
        )
        .unwrap()
}

/// A DURABLE answer naming `artifact`, from a completed job for
/// [`GENERATION`].
fn assert_durable_on(
    service: &SandboxManagerService,
    sandbox_id: SandboxId,
    response: &PrepareTeardownSuspendResponse,
    artifact: pplx_space_snapshot_model::LocalArtifactId,
) {
    assert_eq!(outcome(response), TeardownSuspendOutcome::Durable);
    assert!(response.pod_uid_rule_applied);
    assert_eq!(
        response
            .published_artifact
            .as_ref()
            .expect("a durable answer names its artifact")
            .local_artifact_id,
        artifact.to_string()
    );
    let operation = crate::db::latest_teardown_suspend_operation(
        &service.db.lock().unwrap(),
        &sandbox_id.to_string(),
    )
    .unwrap()
    .expect("a job binds the artifact");
    assert_eq!(operation.execution_generation, generation());
    assert_eq!(
        operation.status,
        crate::db::TeardownSuspendOperationStatus::Completed
    );
}

/// Pod B's activation restores A's backup and rolls back, which leaves the
/// row `suspended` on that backup with the route still naming B. A's request
/// binds the backup to a job for its generation and is answered DURABLE.
#[tokio::test]
async fn teardown_suspend_binds_the_backup_after_another_pods_activation_rolls_back() {
    let (service, sandbox_id, artifact, episode) = restoring_for_other_pod();
    assert!(
        crate::db::rollback_restoring_episode(
            &service.db.lock().unwrap(),
            &sandbox_id.to_string(),
            SandboxState::Suspended,
            episode,
        )
        .unwrap()
    );
    assert_eq!(route_pod_uid(&service, sandbox_id).as_deref(), Some(OTHER));

    let response = prepare(
        &service,
        sandbox_id,
        GENERATION,
        TeardownSuspendAction::BeginOrJoin,
        Some(OWN),
    )
    .await
    .unwrap();
    assert_durable_on(&service, sandbox_id, &response, artifact);
}

/// A asks while pod B's activation restores A's backup: PENDING, with
/// nothing written and no driver. If B's activation then rolls back, A's
/// next request is answered DURABLE on its backup; if B starts, SUPERSEDED.
#[tokio::test]
async fn teardown_suspend_waits_out_another_pods_activation() {
    for rolls_back in [true, false] {
        let (service, sandbox_id, artifact, episode) = restoring_for_other_pod();
        let id = sandbox_id.to_string();
        let before = snapshot(&service.db.lock().unwrap());
        for action in [
            TeardownSuspendAction::BeginOrJoin,
            TeardownSuspendAction::ObserveOnly,
        ] {
            let response = prepare(&service, sandbox_id, GENERATION, action, Some(OWN))
                .await
                .unwrap();
            assert_eq!(
                outcome(&response),
                TeardownSuspendOutcome::Pending,
                "{action:?}"
            );
            assert!(response.pod_uid_rule_applied, "{action:?}");
            assert_unchanged(
                &format!("{action:?} during another pod's activation"),
                &before,
                &service.db.lock().unwrap(),
            );
        }
        assert!(service.teardown_suspend_drivers.is_empty());

        if rolls_back {
            assert!(
                crate::db::rollback_restoring_episode(
                    &service.db.lock().unwrap(),
                    &id,
                    SandboxState::Suspended,
                    episode,
                )
                .unwrap()
            );
            let response = prepare(
                &service,
                sandbox_id,
                GENERATION,
                TeardownSuspendAction::BeginOrJoin,
                Some(OWN),
            )
            .await
            .unwrap();
            assert_durable_on(&service, sandbox_id, &response, artifact);
        } else {
            assert!(
                crate::db::mark_restore_succeeded(
                    &service.db.lock().unwrap(),
                    &id,
                    SandboxState::Started,
                    Some(episode),
                )
                .unwrap()
            );
            let before = snapshot(&service.db.lock().unwrap());
            let response = prepare(
                &service,
                sandbox_id,
                GENERATION,
                TeardownSuspendAction::BeginOrJoin,
                Some(OWN),
            )
            .await
            .unwrap();
            assert_eq!(outcome(&response), TeardownSuspendOutcome::Superseded);
            assert!(response.pod_uid_rule_applied);
            assert_unchanged(
                "after another pod started",
                &before,
                &service.db.lock().unwrap(),
            );
            assert!(service.teardown_suspend_drivers.is_empty());
        }
    }
}

/// Pod B suspends normally, which keeps its route naming B. A's request at
/// the same generation joins B's backup and is answered DURABLE on it.
#[tokio::test]
async fn teardown_suspend_joins_the_backup_another_pod_suspended() {
    let (conn, sandbox_id) = paused(Some(OTHER));
    let id = sandbox_id.to_string();
    assert!(
        crate::db::begin_suspend(
            &conn,
            &id,
            pplx_space_snapshot_model::LocalArtifactId::new()
        )
        .unwrap()
    );
    let artifact = pplx_space_snapshot_model::LocalArtifactId::new();
    crate::db::complete_row_intent_cleanup_for_job(
        &conn,
        &id,
        crate::db::CleanupCompletion::MarkSuspended,
        Some((artifact, "/snapshot")),
        None,
        None,
    )
    .unwrap();
    crate::db::mark_local_artifact_backup_completed(&conn, &artifact.to_string()).unwrap();
    let service = SandboxManagerService::for_test(conn);
    assert_eq!(route_pod_uid(&service, sandbox_id).as_deref(), Some(OTHER));

    let response = prepare(
        &service,
        sandbox_id,
        GENERATION,
        TeardownSuspendAction::BeginOrJoin,
        Some(OWN),
    )
    .await
    .unwrap();
    assert_durable_on(&service, sandbox_id, &response, artifact);
}

/// Every row state, and a cleanup over `deleting` and over `suspending`,
/// with the route naming another pod. A `suspended` row no
/// cleanup owns is answered as a request without a pod UID is. A `restoring`
/// row, or one a cleanup other than a delete owns, is PENDING; every other
/// state is SUPERSEDED. Neither writes anything or starts a driver, and
/// every answer sets `pod_uid_rule_applied`.
#[tokio::test]
async fn teardown_suspend_answers_another_pod_by_the_row_state() {
    use crate::state::{CleanupState, SandboxStatus, Teardown};
    let setup = |state: SandboxStatus| {
        let conn = crate::db::test_conn();
        // An insert stores a cleanup only over `stopping`; the others are
        // required by their cleanup's writer.
        let id = match state {
            SandboxStatus::Owned {
                teardown: teardown @ (Teardown::Deleting | Teardown::Suspending),
                ..
            } => {
                let (from, completion) = match teardown {
                    Teardown::Deleting => (
                        SandboxState::Started,
                        crate::db::CleanupCompletion::DeleteRow,
                    ),
                    _ => (
                        SandboxState::Suspending,
                        crate::db::CleanupCompletion::MarkSuspended,
                    ),
                };
                let id = insert_row(&conn, from);
                crate::db::mark_cleanup_required(&conn, &id, true, completion, "cleanup").unwrap();
                id
            }
            _ => insert_row(&conn, state),
        };
        assert_eq!(
            crate::db::read::sandbox(&conn, &id).unwrap().unwrap().state,
            state
        );
        let sandbox_id: SandboxId = id.parse().unwrap();
        write_route_pod(&conn, sandbox_id, OTHER);
        (SandboxManagerService::for_test(conn), sandbox_id)
    };
    let cleanups = [Teardown::Deleting, Teardown::Suspending]
        .map(|teardown| SandboxStatus::owned(teardown, CleanupState::Required));
    for state in SandboxStatus::sweep().into_iter().chain(cleanups) {
        let label = format!("{state:?}");
        let expected = match state {
            SandboxStatus::Unowned(SandboxState::Suspended) => None,
            SandboxStatus::Unowned(SandboxState::Restoring) => {
                Some(TeardownSuspendOutcome::Pending)
            }
            SandboxStatus::Owned { teardown, .. } if teardown != Teardown::Deleting => {
                Some(TeardownSuspendOutcome::Pending)
            }
            _ => Some(TeardownSuspendOutcome::Superseded),
        };
        for action in [
            TeardownSuspendAction::BeginOrJoin,
            TeardownSuspendAction::ObserveOnly,
        ] {
            let (service, sandbox_id) = setup(state);
            let before = snapshot(&service.db.lock().unwrap());
            let response = prepare(&service, sandbox_id, GENERATION, action, Some(OWN)).await;
            match expected {
                Some(expected) => {
                    let response = response.unwrap();
                    assert_eq!(outcome(&response), expected, "{label} {action:?}");
                    assert!(response.pod_uid_rule_applied, "{label} {action:?}");
                    assert_unchanged(
                        &format!("{label} {action:?}"),
                        &before,
                        &service.db.lock().unwrap(),
                    );
                    assert!(
                        service.teardown_suspend_drivers.is_empty(),
                        "{label} {action:?}"
                    );
                }
                None => {
                    let (twin, twin_id) = setup(state);
                    let without = prepare(&twin, twin_id, GENERATION, action, None).await;
                    match (response, without) {
                        (Ok(response), Ok(without)) => {
                            assert_eq!(outcome(&response), outcome(&without), "{label} {action:?}");
                            assert!(response.pod_uid_rule_applied, "{label} {action:?}");
                        }
                        (Err(error), Err(without)) => {
                            assert_eq!(error.code(), without.code(), "{label} {action:?}");
                        }
                        (response, without) => {
                            panic!("{label} {action:?}: {response:?} vs {without:?}")
                        }
                    }
                }
            }
        }
    }
}

/// The generation's latest teardown job.
fn latest_job(
    service: &SandboxManagerService,
    sandbox_id: SandboxId,
) -> crate::db::TeardownSuspendOperation {
    crate::db::latest_teardown_suspend_operation(
        &service.db.lock().unwrap(),
        &sandbox_id.to_string(),
    )
    .unwrap()
    .expect("a teardown job")
}

fn job_error(
    service: &SandboxManagerService,
    job: &crate::db::TeardownSuspendOperation,
) -> Option<String> {
    service
        .db
        .lock()
        .unwrap()
        .query_row(
            "SELECT error FROM jobs WHERE job_id = ?1",
            [job.job_id.to_string()],
            |row| row.get(0),
        )
        .unwrap()
}

/// Asserts `job` ended because another pod holds the sandbox.
fn assert_ended_for_other_pod(
    service: &SandboxManagerService,
    sandbox_id: SandboxId,
    job: &crate::db::TeardownSuspendOperation,
) {
    let ended = latest_job(service, sandbox_id);
    assert_eq!(ended.job_id, job.job_id);
    assert_eq!(
        ended.status,
        crate::db::TeardownSuspendOperationStatus::Failed
    );
    assert_eq!(
        job_error(service, job).as_deref(),
        Some(crate::db::TeardownSuspendFailure::OtherPod.as_str())
    );
}

async fn wait_for_driver(service: &SandboxManagerService, sandbox_id: SandboxId) {
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while service.teardown_suspend_drivers.contains_key(&sandbox_id) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the driver settles");
}

async fn stop_drivers(service: &SandboxManagerService) {
    service.shutdown_token.cancel();
    service.task_tracker.close();
    service.task_tracker.wait().await;
}

/// The columns a pause or capture of the runtime would change.
fn runtime_columns(
    service: &SandboxManagerService,
    sandbox_id: SandboxId,
) -> (String, Option<String>, Option<String>, String) {
    service
        .db
        .lock()
        .unwrap()
        .query_row(
            "SELECT state, current_local_artifact_id, space_api_route_pod_uid, updated_at
               FROM sandboxes WHERE id = ?1",
            [sandbox_id.to_string()],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .unwrap()
}

/// A's BEGIN_OR_JOIN opens a job and admits its driver, which waits for the
/// wake lock. Meanwhile pod B's activation reaches `started` at the same
/// generation. Once the lock is free, the driver ends A's job without
/// pausing or capturing B's runtime, and B's own BEGIN_OR_JOIN then opens a
/// job for B.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn teardown_suspend_driver_ends_the_job_once_another_pod_started_at_the_generation() {
    let (conn, sandbox_id) = paused(Some(OWN));
    let id = sandbox_id.to_string();
    let service = SandboxManagerService::for_test(conn);

    let wake = service.auto_lifecycle.wake_lock(&id).lock_owned().await;
    let response = prepare(
        &service,
        sandbox_id,
        GENERATION,
        TeardownSuspendAction::BeginOrJoin,
        Some(OWN),
    )
    .await
    .unwrap();
    assert_eq!(outcome(&response), TeardownSuspendOutcome::Pending);
    assert!(service.teardown_suspend_drivers.contains_key(&sandbox_id));
    let job = latest_job(&service, sandbox_id);
    assert_eq!(job.pod_uid, Some(PodUid::parse(OWN).unwrap()));

    // B's activation at the same generation: the row is `started` and its
    // route names B.
    {
        let db = service.db.lock().unwrap();
        db.execute(
            "UPDATE sandboxes SET state = 'started' WHERE id = ?1",
            [&id],
        )
        .unwrap();
        write_route_pod(&db, sandbox_id, OTHER);
    }
    let started = runtime_columns(&service, sandbox_id);
    drop(wake);
    wait_for_driver(&service, sandbox_id).await;
    assert_ended_for_other_pod(&service, sandbox_id, &job);
    assert_eq!(runtime_columns(&service, sandbox_id), started);

    let wake = service.auto_lifecycle.wake_lock(&id).lock_owned().await;
    let response = prepare(
        &service,
        sandbox_id,
        GENERATION,
        TeardownSuspendAction::BeginOrJoin,
        Some(OTHER),
    )
    .await
    .unwrap();
    assert_eq!(outcome(&response), TeardownSuspendOutcome::Pending);
    let own_job = latest_job(&service, sandbox_id);
    assert_ne!(own_job.job_id, job.job_id);
    assert_eq!(own_job.pod_uid, Some(PodUid::parse(OTHER).unwrap()));
    assert_eq!(
        own_job.status,
        crate::db::TeardownSuspendOperationStatus::Running
    );
    drop(wake);
    stop_drivers(&service).await;
}

/// B's request without a pod UID joins the job A's request opened, which
/// keeps A's pod. The driver ends that job once the route names B, and B's
/// next request opens its own job, which records no pod.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn teardown_suspend_request_without_a_pod_uid_joins_and_keeps_the_recorded_pod() {
    let (conn, sandbox_id) = paused(Some(OWN));
    let id = sandbox_id.to_string();
    let service = SandboxManagerService::for_test(conn);

    let wake = service.auto_lifecycle.wake_lock(&id).lock_owned().await;
    prepare(
        &service,
        sandbox_id,
        GENERATION,
        TeardownSuspendAction::BeginOrJoin,
        Some(OWN),
    )
    .await
    .unwrap();
    let job = latest_job(&service, sandbox_id);
    write_route_pod(&service.db.lock().unwrap(), sandbox_id, OTHER);
    let response = prepare(
        &service,
        sandbox_id,
        GENERATION,
        TeardownSuspendAction::BeginOrJoin,
        None,
    )
    .await
    .unwrap();
    assert_eq!(outcome(&response), TeardownSuspendOutcome::Pending);
    let joined = latest_job(&service, sandbox_id);
    assert_eq!(joined.job_id, job.job_id);
    assert_eq!(joined.pod_uid, Some(PodUid::parse(OWN).unwrap()));
    drop(wake);
    wait_for_driver(&service, sandbox_id).await;
    assert_ended_for_other_pod(&service, sandbox_id, &job);

    let wake = service.auto_lifecycle.wake_lock(&id).lock_owned().await;
    let response = prepare(
        &service,
        sandbox_id,
        GENERATION,
        TeardownSuspendAction::BeginOrJoin,
        None,
    )
    .await
    .unwrap();
    assert_eq!(outcome(&response), TeardownSuspendOutcome::Pending);
    let next = latest_job(&service, sandbox_id);
    assert_ne!(next.job_id, job.job_id);
    assert_eq!(next.pod_uid, None);
    drop(wake);
    stop_drivers(&service).await;
}

/// B's activation at the request's generation left the row `starting` with
/// a disk pin from a stop, which the release evidence doesn't read. A's
/// request is answered SUPERSEDED from the route before that read.
#[tokio::test]
async fn teardown_suspend_answers_another_pod_before_reading_the_release_evidence() {
    let conn = crate::db::test_conn();
    let id = insert_row(&conn, SandboxState::Starting);
    let sandbox_id: SandboxId = id.parse().unwrap();
    write_route_pod(&conn, sandbox_id, OTHER);
    conn.execute(
        "UPDATE sandboxes
            SET current_local_artifact_id = ?1, current_local_artifact_kind = 'disk',
                current_local_artifact_origin = 'stop'
          WHERE id = ?2",
        crate::db::fixture::params![
            pplx_space_snapshot_model::LocalArtifactId::new().to_string(),
            id
        ],
    )
    .unwrap();
    let service = SandboxManagerService::for_test(conn);
    let before = snapshot(&service.db.lock().unwrap());
    for action in [
        TeardownSuspendAction::BeginOrJoin,
        TeardownSuspendAction::ObserveOnly,
    ] {
        let response = prepare(&service, sandbox_id, GENERATION, action, Some(OWN))
            .await
            .unwrap();
        assert_eq!(
            outcome(&response),
            TeardownSuspendOutcome::Superseded,
            "{action:?}"
        );
        assert!(response.pod_uid_rule_applied, "{action:?}");
    }
    assert_unchanged(
        "starting for another pod",
        &before,
        &service.db.lock().unwrap(),
    );
    assert!(service.teardown_suspend_drivers.is_empty());
}

/// The close of a job its generation can no longer finish reads the route
/// on its own connection: for a request whose pod the route doesn't name,
/// it answers that pod and closes nothing. Without a pod UID it closes the
/// job.
#[tokio::test]
async fn teardown_suspend_terminal_close_answers_another_pod_without_closing() {
    let (conn, sandbox_id) = paused(Some(OTHER));
    let id = sandbox_id.to_string();
    crate::db::begin_teardown_suspend_operation(&conn, &id, generation()).unwrap();
    crate::db::test_fixtures::other_release::lifecycle_under_running_teardown(
        &conn,
        &id,
        SandboxState::Quarantined,
    );
    let service = SandboxManagerService::for_test(conn);
    let before = snapshot(&service.db.lock().unwrap());
    let own = PodUid::parse(OWN).unwrap();

    let terminal = service
        .close_terminal_teardown_suspend(&id, generation(), Some(&own))
        .unwrap();
    assert!(
        matches!(
            terminal,
            super::teardown_suspend::TerminalTeardownSuspend::OtherPod(
                crate::db::OtherPodAnswer::Superseded
            )
        ),
        "{terminal:?}"
    );
    assert_unchanged(
        "close for another pod",
        &before,
        &service.db.lock().unwrap(),
    );

    // The pod the route names closes the job, as a request without a pod
    // UID does.
    let other = PodUid::parse(OTHER).unwrap();
    let error = service
        .close_terminal_teardown_suspend(&id, generation(), Some(&other))
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert_eq!(
        latest_job(&service, sandbox_id).status,
        crate::db::TeardownSuspendOperationStatus::Failed
    );
}

/// A job for the generation, opened by a request without a pod UID, runs
/// while the row is `suspending` or `suspended`. A's OBSERVE_ONLY that names
/// its pod writes nothing and admits no driver. A's BEGIN_OR_JOIN records A
/// on the job before admitting its driver. Once pod B's activation reaches
/// `started` at the same generation, the driver ends the job without pausing
/// or capturing B's runtime.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn teardown_suspend_join_records_the_pod_on_a_job_that_records_none() {
    for state in ["suspending", "suspended"] {
        let (conn, sandbox_id) = paused(Some(OWN));
        let id = sandbox_id.to_string();
        crate::db::begin_teardown_suspend_operation(&conn, &id, generation()).unwrap();
        conn.execute(
            "UPDATE sandboxes SET state = ?1 WHERE id = ?2",
            crate::db::fixture::params![state, id],
        )
        .unwrap();
        let service = SandboxManagerService::for_test(conn);
        let job = latest_job(&service, sandbox_id);
        assert_eq!(job.pod_uid, None, "{state}");

        let before = snapshot(&service.db.lock().unwrap());
        let response = prepare(
            &service,
            sandbox_id,
            GENERATION,
            TeardownSuspendAction::ObserveOnly,
            Some(OWN),
        )
        .await
        .unwrap();
        assert_eq!(
            outcome(&response),
            TeardownSuspendOutcome::Pending,
            "{state}"
        );
        assert!(response.pod_uid_rule_applied, "{state}");
        assert_unchanged(state, &before, &service.db.lock().unwrap());
        assert!(service.teardown_suspend_drivers.is_empty(), "{state}");

        let wake = service.auto_lifecycle.wake_lock(&id).lock_owned().await;
        let response = prepare(
            &service,
            sandbox_id,
            GENERATION,
            TeardownSuspendAction::BeginOrJoin,
            Some(OWN),
        )
        .await
        .unwrap();
        assert_eq!(
            outcome(&response),
            TeardownSuspendOutcome::Pending,
            "{state}"
        );
        let joined = latest_job(&service, sandbox_id);
        assert_eq!(joined.job_id, job.job_id, "{state}");
        assert_eq!(joined.pod_uid, Some(PodUid::parse(OWN).unwrap()), "{state}");

        {
            let db = service.db.lock().unwrap();
            db.execute(
                "UPDATE sandboxes SET state = 'started' WHERE id = ?1",
                [&id],
            )
            .unwrap();
            write_route_pod(&db, sandbox_id, OTHER);
        }
        let started = runtime_columns(&service, sandbox_id);
        drop(wake);
        wait_for_driver(&service, sandbox_id).await;
        assert_ended_for_other_pod(&service, sandbox_id, &job);
        assert_eq!(runtime_columns(&service, sandbox_id), started, "{state}");
        stop_drivers(&service).await;
    }
}

/// A's job ends because pod B's activation took the generation. B then
/// suspends normally. B's BEGIN_OR_JOIN while that suspend has pinned its
/// artifact and not yet finished is PENDING. Once it finishes, B's
/// BEGIN_OR_JOIN at the same generation binds that backup and is answered
/// DURABLE on it.
#[tokio::test]
async fn teardown_suspend_binds_the_backup_after_a_job_ended_for_another_pod() {
    let (conn, sandbox_id) = paused(Some(OWN));
    let id = sandbox_id.to_string();
    let own = PodUid::parse(OWN).unwrap();
    crate::db::begin_teardown_suspend_operation_for_pod(&conn, &id, generation(), &own).unwrap();
    write_route_pod(&conn, sandbox_id, OTHER);
    assert_eq!(
        crate::db::end_teardown_suspend_for_other_pod(&conn, &id, generation()).unwrap(),
        Some(crate::db::OtherPodAnswer::Superseded)
    );
    let artifact = pplx_space_snapshot_model::LocalArtifactId::new();
    assert!(crate::db::begin_suspend(&conn, &id, artifact).unwrap());
    crate::db::pin_suspended_artifact_for_cleanup(&conn, &id, artifact, "/snapshot").unwrap();
    let service = SandboxManagerService::for_test(conn);
    let ended = latest_job(&service, sandbox_id);
    assert_ended_for_other_pod(&service, sandbox_id, &ended);
    let response = prepare(
        &service,
        sandbox_id,
        GENERATION,
        TeardownSuspendAction::BeginOrJoin,
        Some(OTHER),
    )
    .await
    .unwrap();
    assert_eq!(outcome(&response), TeardownSuspendOutcome::Pending);
    assert_ended_for_other_pod(&service, sandbox_id, &ended);

    {
        let conn = service.db.lock().unwrap();
        crate::db::complete_row_intent_cleanup_for_job(
            &conn,
            &id,
            crate::db::CleanupCompletion::MarkSuspended,
            Some((artifact, "/snapshot")),
            None,
            None,
        )
        .unwrap();
        crate::db::mark_local_artifact_backup_completed(&conn, &artifact.to_string()).unwrap();
    }

    let response = prepare(
        &service,
        sandbox_id,
        GENERATION,
        TeardownSuspendAction::BeginOrJoin,
        Some(OTHER),
    )
    .await
    .unwrap();
    assert_durable_on(&service, sandbox_id, &response, artifact);
    assert_ne!(latest_job(&service, sandbox_id).job_id, ended.job_id);
}

/// A drive refused because another pod holds the sandbox has already ended
/// its job. Its settle leaves the job B's request opened at the same
/// generation due now.
#[tokio::test]
async fn teardown_suspend_settle_of_a_drive_ended_for_another_pod_leaves_the_next_job_due() {
    let (conn, sandbox_id) = paused(Some(OTHER));
    let id = sandbox_id.to_string();
    let other = PodUid::parse(OTHER).unwrap();
    crate::db::begin_teardown_suspend_operation_for_pod(&conn, &id, generation(), &other).unwrap();
    let service = SandboxManagerService::for_test(conn);

    let error = service
        .settle_teardown_suspend_drive(
            sandbox_id,
            generation(),
            Err(super::teardown_suspend::teardown_suspend_other_pod_status(
                crate::db::OtherPodAnswer::Superseded,
            )),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::Aborted);
    let job = latest_job(&service, sandbox_id);
    assert_eq!(
        job.status,
        crate::db::TeardownSuspendOperationStatus::Running
    );
    assert!(
        crate::db::teardown_suspend_retry_due(&service.db.lock().unwrap(), &id, generation())
            .unwrap()
    );
    assert_eq!(job_error(&service, &job), None);
}
