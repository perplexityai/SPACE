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

use crate::db::test_fixtures::state_write_fixtures::{assert_unchanged, snapshot};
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
