//! GuardedCreate and GuardedWake on a STARTED or PAUSED sandbox compare the
//! pod UID its route names with the one the request names; Create and Wake
//! don't.

use super::create_after_lookup_tests::{
    BUILD, Fixture, TemplateBuild, create_request, enter_isolated_test_process,
};
use super::*;
use crate::db::PolicyAuthority;
use crate::db::test_fixtures::state_write_fixtures::{Snapshot, snapshot};
use crate::node_manager_transport::fake::FakeNodeManager;
use crate::service::activation_support::{WakeStartConfig, internal_request};
use crate::service::tests::service_tests::{
    insert_test_sandbox, node_api_trusted_lifecycle_request, node_ctl_request, tmplmgr_request,
};
use pplx_space_auto_lifecycle::{
    AutoLifecycleConditionSet, AutoLifecycleConditionSetId, AutoLifecycleIdleAction,
    AutoLifecycleStage,
};
use pplx_space_k8s_ids::PodUid;
use pplx_space_net_common::{
    EffectiveNetworkPolicyRef, EffectiveNetworkPolicyRefScope, NetworkPolicyV1, network_policy_hash,
};
use pplx_space_sandbox_model::{
    ExecutionGeneration, RouteGeneration, SandboxActivationAttemptId, SpaceApiRouteIdentity,
};

const POD_A: &str = "pod-a";
const POD_B: &str = "pod-b";

fn pod(uid: &str) -> PodUid {
    PodUid::parse(uid).unwrap()
}

fn policy(allowed: &str) -> NetworkPolicyV1 {
    serde_json::from_value(serde_json::json!({
        "version": "v1",
        "egress": {"default_action": "deny", "allow": [{"domain": allowed}]}
    }))
    .unwrap()
}

/// The route a live row names: pod `uid` (or none) at execution generation 4,
/// with the activation attempt derived from the sandbox ID, so every route
/// of one sandbox names the same attempt.
fn route(id: &str, uid: Option<&str>) -> SpaceApiRouteIdentity {
    let sandbox_id: SandboxId = id.parse().unwrap();
    SpaceApiRouteIdentity {
        sandbox_id: Some(sandbox_id),
        route_generation: Some(RouteGeneration::new(4).unwrap()),
        substrate_kind: Some(pplx_space_node_model::NodeManagedBy::Kubernetes),
        execution_generation: Some(ExecutionGeneration::new(4).unwrap()),
        pod_uid: uid.map(pod),
        activation_attempt_id: Some(attempt(id)),
        current_node_id: None,
    }
}

fn attempt(id: &str) -> SandboxActivationAttemptId {
    id.parse().unwrap()
}

fn name_pod(conn: &crate::db::Connection, id: &str, uid: Option<&str>) {
    crate::db::update_space_api_route_identity(
        conn,
        id.parse().unwrap(),
        &route(id, uid),
        crate::auto_lifecycle_delete_receipts::RouteIdentityProvenance::ClusterFenced,
    )
    .unwrap();
}

fn assert_unchanged(case: &str, before: &Snapshot, conn: &crate::db::Connection) {
    crate::db::test_fixtures::state_write_fixtures::assert_unchanged(case, before, conn);
}

// ---------------------------------------------------------------- GuardedCreate

/// A row of the template and owner `create_request` names, in `state`,
/// holding an override at generation 5, and whose lifecycle differs from the
/// template default, so an accepted reuse rewrites it. A live row's route
/// names `uid`.
fn reusable(state: SandboxState, uid: Option<&str>) -> (String, Fixture, TemplateBuild) {
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    crate::db::seed_historical_lifecycle_rows(&conn, |conn| {
        super::create_after_lookup_tests::insert_created_row(
            conn,
            &id,
            state,
            BUILD,
            &SandboxOwner::parse(super::create_after_lookup_tests::OWNER.to_owned()).unwrap(),
            None,
        );
    });
    crate::db::set_network_policy_fields(
        &conn,
        &id,
        Some(&policy("api.example.test")),
        5,
        PolicyAuthority::Cluster,
    )
    .unwrap();
    if matches!(state, SandboxState::Started | SandboxState::Paused) {
        name_pod(&conn, &id, uid);
    }
    let build = TemplateBuild::new();
    let fixture = Fixture::new(conn, build.resolver(BUILD), FakeNodeManager::default());
    (id, fixture, build)
}

/// A reuse of `id` whose reference names the override the row holds, for pod
/// `uid` (or none).
fn reuse_request(id: &str, uid: Option<&str>) -> CreateRequest {
    let held = policy("api.example.test");
    CreateRequest {
        sandbox_id: Some(id.to_owned()),
        network_policy: Some((&held).into()),
        network_policy_authority: PolicyAuthority::Cluster.as_proto_i32(),
        network_policy_generation: 5,
        expected_policy_ref: EffectiveNetworkPolicyRef::cluster(
            EffectiveNetworkPolicyRefScope::Sandbox,
            id,
            5,
            network_policy_hash(&held),
        )
        .unwrap()
        .to_string(),
        route_identity: uid.map(|uid| crate::proto::SpaceApiRouteIdentity {
            pod_uid: Some(uid.to_owned()),
            ..Default::default()
        }),
        ..create_request()
    }
}

async fn guarded_create(
    fixture: &Fixture,
    request: CreateRequest,
) -> Result<CreateResponse, Status> {
    tokio::time::timeout(
        super::create_after_lookup_tests::CREATE_WAIT,
        fixture.service.guarded_create(internal_request(request)),
    )
    .await
    .expect("GuardedCreate finished")
    .map(Response::into_inner)
}

fn snapshot_of(fixture: &Fixture) -> Snapshot {
    snapshot(&fixture.service.db_conn().unwrap())
}

/// The (row pod, request pod) pairs GuardedCreate and GuardedWake refuse on
/// a live row.
const OTHER_POD: [(Option<&str>, Option<&str>); 3] = [
    (Some(POD_A), Some(POD_B)),
    (None, Some(POD_B)),
    (Some(POD_A), None),
];

/// A GuardedCreate that would rewrite a live row's lifecycle is refused
/// with `FailedPrecondition` when the row runs for another pod, or names
/// none, or the request names none, and leaves every row of every table as
/// it was.
#[tokio::test]
async fn guarded_create_refuses_a_live_sandbox_of_another_pod_before_it_writes() {
    if !enter_isolated_test_process() {
        return;
    }
    for state in [SandboxState::Started, SandboxState::Paused] {
        for (row_pod, request_pod) in OTHER_POD {
            let case = format!("{state}: row {row_pod:?}, request {request_pod:?}");
            let (id, fixture, _build) = reusable(state, row_pod);
            let before = snapshot_of(&fixture);

            let error = guarded_create(&fixture, reuse_request(&id, request_pod))
                .await
                .expect_err(&case);

            assert_eq!(
                error.code(),
                tonic::Code::FailedPrecondition,
                "{case}: {error}"
            );
            assert!(
                error.message().contains("GuardedCreate: sandbox"),
                "{case}: {error}"
            );
            assert_unchanged(&case, &before, &fixture.service.db_conn().unwrap());
        }
    }
}

/// The same refusal when the reuse writes nothing: the row already holds the
/// requested lifecycle (a Create accepted it first).
#[tokio::test]
async fn guarded_create_refuses_a_live_sandbox_of_another_pod_when_nothing_changes() {
    if !enter_isolated_test_process() {
        return;
    }
    for state in [SandboxState::Started, SandboxState::Paused] {
        for (row_pod, request_pod) in OTHER_POD {
            let case = format!("{state}: row {row_pod:?}, request {request_pod:?}");
            let (id, fixture, _build) = reusable(state, row_pod);
            let created = fixture
                .create(reuse_request(&id, request_pod))
                .await
                .unwrap_or_else(|error| panic!("{case}: Create: {error}"));
            assert!(created.reused_existing, "{case}");
            let before = snapshot_of(&fixture);

            let error = guarded_create(&fixture, reuse_request(&id, request_pod))
                .await
                .expect_err(&case);

            assert_eq!(
                error.code(),
                tonic::Code::FailedPrecondition,
                "{case}: {error}"
            );
            assert_unchanged(&case, &before, &fixture.service.db_conn().unwrap());
        }
    }
}

/// A GuardedCreate for the pod the live row runs for reuses it as Create
/// does, rewriting its lifecycle; so does one on a row with no runtime,
/// whatever pod either names.
#[tokio::test]
async fn guarded_create_reuses_a_live_sandbox_of_its_own_pod_and_a_dormant_one() {
    if !enter_isolated_test_process() {
        return;
    }
    for (state, row_pod, request_pod) in [
        (SandboxState::Started, Some(POD_A), Some(POD_A)),
        (SandboxState::Paused, Some(POD_A), Some(POD_A)),
        (SandboxState::Created, None, Some(POD_B)),
        (SandboxState::Created, None, None),
    ] {
        let case = format!("{state}: row {row_pod:?}, request {request_pod:?}");
        let (id, fixture, _build) = reusable(state, row_pod);
        let before = fixture.row(&id).unwrap();

        let created = guarded_create(&fixture, reuse_request(&id, request_pod))
            .await
            .unwrap_or_else(|error| panic!("{case}: {error}"));

        assert!(created.reused_existing, "{case}");
        let after = fixture.row(&id).unwrap();
        assert_ne!(after.auto_lifecycle, before.auto_lifecycle, "{case}");
        assert_eq!(after.state, before.state, "{case}");
    }
}

/// Create doesn't compare the pod UID: it reuses a live row of another pod,
/// or of none, as before.
#[tokio::test]
async fn create_reuses_a_live_sandbox_of_another_pod() {
    if !enter_isolated_test_process() {
        return;
    }
    for state in [SandboxState::Started, SandboxState::Paused] {
        for (row_pod, request_pod) in OTHER_POD {
            let case = format!("{state}: row {row_pod:?}, request {request_pod:?}");
            let (id, fixture, _build) = reusable(state, row_pod);
            let before = fixture.row(&id).unwrap();

            let created = fixture
                .create(reuse_request(&id, request_pod))
                .await
                .unwrap_or_else(|error| panic!("{case}: {error}"));

            assert!(created.reused_existing, "{case}");
            let after = fixture.row(&id).unwrap();
            assert_ne!(after.auto_lifecycle, before.auto_lifecycle, "{case}");
        }
    }
}

/// The row is read again under the wake lock: a GuardedCreate that passed
/// the first compare is refused when, while it waited for the lock, the row
/// came to name another pod.
#[tokio::test]
async fn guarded_create_compares_the_row_read_under_the_wake_lock() {
    if !enter_isolated_test_process() {
        return;
    }
    let (id, fixture, _build) = reusable(SandboxState::Started, Some(POD_A));
    let wake_lock = fixture.service.auto_lifecycle.wake_lock(&id);
    let held = wake_lock.lock().await;
    let create = guarded_create(&fixture, reuse_request(&id, Some(POD_A)));
    tokio::pin!(create);
    // Drive the reuse until it waits for the wake lock.
    for _ in 0..50 {
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(10), &mut create)
                .await
                .is_err(),
            "GuardedCreate must wait for the wake lock"
        );
    }
    name_pod(&fixture.service.db_conn().unwrap(), &id, Some(POD_B));
    let before = snapshot_of(&fixture);
    drop(held);

    let error = create.await.expect_err("the row now runs for another pod");

    assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
    assert_unchanged("wake lock", &before, &fixture.service.db_conn().unwrap());
}

/// The write compares the row it reads in its own transaction: with the
/// request's pod it writes, with another it is refused and writes nothing,
/// and Create's write (no pod to compare) writes whatever the row names.
#[test]
fn the_reuse_write_compares_the_pod_in_its_transaction() {
    for (case, compared, writes) in [
        ("same pod", Some(Some(POD_A)), true),
        ("other pod", Some(Some(POD_B)), false),
        ("no pod", Some(None), false),
        ("Create", None, true),
    ] {
        let conn = crate::db::test_conn();
        let id = SandboxId::new().to_string();
        insert_test_sandbox(&conn, &id, SandboxState::Started);
        name_pod(&conn, &id, Some(POD_A));
        // A policy unlike the row's, so a write that goes ahead changes it.
        let requested = AutoLifecyclePolicy {
            wake: Default::default(),
            condition_sets: std::collections::BTreeMap::from([(
                AutoLifecycleConditionSetId::AccessIdle,
                AutoLifecycleConditionSet::access_idle(),
            )]),
            stages: vec![AutoLifecycleStage {
                condition_set: AutoLifecycleConditionSetId::AccessIdle,
                at: 300,
                action: AutoLifecycleIdleAction::Pause,
            }],
        }
        .normalized();
        let before = snapshot(&conn);
        let compared_pod = compared.map(|uid: Option<&str>| uid.map(pod));

        let result = update_existing_sandbox_create_auto_lifecycle(
            &conn,
            &id,
            SandboxState::Started,
            &requested,
            compared_pod.as_ref().map(Option::as_ref),
        );

        if writes {
            result.unwrap_or_else(|error| panic!("{case}: {error}"));
            assert_ne!(snapshot(&conn), before, "{case}");
        } else {
            let error = result.expect_err(case);
            assert_eq!(
                error.code(),
                tonic::Code::FailedPrecondition,
                "{case}: {error}"
            );
            crate::db::test_fixtures::state_write_fixtures::assert_unchanged(case, &before, &conn);
        }
    }
}

// ------------------------------------------------------------------ GuardedWake

/// A live `state` row whose route names pod `uid` (or none).
fn live(state: SandboxState, uid: Option<&str>) -> (String, SandboxManagerService) {
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    insert_test_sandbox(&conn, &id, state);
    name_pod(&conn, &id, uid);
    (id, SandboxManagerService::for_test(conn))
}

/// A Wake of `id` for pod `uid` (or none), with an activation operation.
fn wake_request(id: &str, uid: Option<&str>, blocking: bool) -> WakeRequest {
    let route = route(id, uid);
    WakeRequest {
        sandbox_id: id.to_owned(),
        blocking,
        start_context: Some(crate::proto::WakeStartContext {
            route_identity: super::super::activation_support::space_api_route_identity_to_wire(
                &route,
            ),
            operation_activation_attempt_id: uid.map(|_| {
                SandboxActivationAttemptId::new_after(attempt(id))
                    .unwrap()
                    .to_string()
            }),
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// GuardedWake of a live row that runs for another pod, or names none, is
/// refused with `FailedPrecondition`, blocking or not; nothing is bound,
/// adopted or resumed, and every row of every table is as it was.
#[tokio::test]
async fn guarded_wake_refuses_a_live_sandbox_of_another_pod() {
    for state in [SandboxState::Started, SandboxState::Paused] {
        for row_pod in [Some(POD_A), None] {
            for blocking in [true, false] {
                let case = format!("{state}: row {row_pod:?}, blocking {blocking}");
                let (id, service) = live(state, row_pod);
                let before = snapshot(&service.db_conn().unwrap());

                let error = service
                    .guarded_wake(internal_request(wake_request(&id, Some(POD_B), blocking)))
                    .await
                    .expect_err(&case);

                assert_eq!(
                    error.code(),
                    tonic::Code::FailedPrecondition,
                    "{case}: {error}"
                );
                assert!(error.message().contains("GuardedWake"), "{case}: {error}");
                assert_unchanged(&case, &before, &service.db_conn().unwrap());
            }
        }
    }
}

/// The answer of a Wake or GuardedWake, with the sandbox ID taken out so the
/// answers for two sandboxes compare.
fn outcome(id: &str, answer: Result<Response<WakeResponse>, Status>) -> (tonic::Code, String) {
    match answer {
        Ok(_) => (tonic::Code::Ok, String::new()),
        Err(error) => (error.code(), error.message().replace(id, "<id>")),
    }
}

/// The operation receipt a resident Wake leaves on the row:
/// (activation attempt, kind, target state).
fn receipt(
    service: &SandboxManagerService,
    id: &str,
) -> (Option<String>, Option<String>, Option<String>) {
    service
        .db_conn()
        .unwrap()
        .query_row(
            "SELECT transition_receipt_activation_attempt_id, transition_receipt_kind,
                    transition_receipt_target_state
               FROM sandboxes WHERE id = ?1",
            [id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap()
}

/// The unit-test service reaches no net-gateway or template manager, so a
/// Wake that gets past the row's checks ends at the first of them: a Started
/// row at the gateway push (after the operation receipt is written), a
/// Paused row when it loads the template to resume.
const AT_GATEWAY_PUSH: &str = "wake route-security synchronization failed for sandbox <id>";
const AT_RESUME: &str = "template-manager GetTemplate(seed) failed";

/// Wake doesn't compare the pod UID. On a Started row of another pod it ends
/// where it ended before GuardedWake existed, at the route check of its
/// operation receipt; on a Paused row it goes on to resume.
#[tokio::test]
async fn wake_does_not_compare_the_pod() {
    for blocking in [true, false] {
        let (id, service) = live(SandboxState::Started, Some(POD_A));
        let (code, message) = outcome(
            &id,
            service
                .wake(internal_request(wake_request(&id, Some(POD_B), blocking)))
                .await,
        );
        assert_eq!(
            (code, message.as_str()),
            (
                tonic::Code::Aborted,
                "activation route evidence does not match the selected execution"
            ),
            "Started, blocking {blocking}"
        );

        let (id, service) = live(SandboxState::Paused, Some(POD_A));
        let (code, message) = outcome(
            &id,
            service
                .wake(internal_request(wake_request(&id, Some(POD_B), blocking)))
                .await,
        );
        assert_eq!(
            code,
            tonic::Code::Internal,
            "Paused, blocking {blocking}: {message}"
        );
        assert!(
            message.starts_with(AT_RESUME),
            "Paused, blocking {blocking}: {message}"
        );
    }
}

/// GuardedWake for the pod a Started row runs for goes on as Wake: it binds
/// and adopts, writes the operation receipt and reaches the gateway push. A
/// retry of the same request after its answer was lost, with the receipt in
/// place, gets the same answer and writes nothing more. With a gateway that
/// answers, the step that follows completes and keeps the receipt.
#[tokio::test]
async fn guarded_wake_of_its_own_pod_runs_as_wake_and_its_retry_too() {
    for blocking in [true, false] {
        let case = format!("blocking {blocking}");
        let (id, service) = live(SandboxState::Started, Some(POD_A));
        let request = wake_request(&id, Some(POD_A), blocking);
        let operation = request
            .start_context
            .as_ref()
            .and_then(|context| context.operation_activation_attempt_id.clone());
        assert_eq!(receipt(&service, &id), (None, None, None), "{case}");

        let first = outcome(
            &id,
            service
                .guarded_wake(internal_request(request.clone()))
                .await,
        );
        assert_eq!(first.0, tonic::Code::Aborted, "{case}: {}", first.1);
        assert!(first.1.starts_with(AT_GATEWAY_PUSH), "{case}: {}", first.1);
        let written = (
            operation.clone(),
            Some("activation_completed".to_owned()),
            Some("started".to_owned()),
        );
        assert_eq!(receipt(&service, &id), written, "{case}");

        let after_first = snapshot(&service.db_conn().unwrap());
        let retried = outcome(
            &id,
            service
                .guarded_wake(internal_request(request.clone()))
                .await,
        );
        assert_eq!(retried, first, "{case}: the retry gets the first answer");
        assert_unchanged(&case, &after_first, &service.db_conn().unwrap());

        // The same request through plain Wake on a twin row ends the same way.
        let (twin, twin_service) = live(SandboxState::Started, Some(POD_A));
        let plain = outcome(
            &twin,
            twin_service
                .wake(internal_request(wake_request(&twin, Some(POD_A), blocking)))
                .await,
        );
        assert_eq!(plain, first, "{case}: GuardedWake answers as Wake");

        // The gateway step, with a gateway that answers, for the retry.
        let start = WakeStartConfig {
            space_api_route_identity: route(&id, Some(POD_A)),
            authoritative_route_identity: true,
            operation_activation_attempt_id: operation.as_deref().map(|id| id.parse().unwrap()),
            guarded_pod_uid: Some(pod(POD_A)),
            ..WakeStartConfig::default()
        };
        service
            .finish_resident_wake_with_gateway_push(&id, &start, None, |_, _| async {
                Ok(crate::service::network_runtime::NetGatewayRouteSecurityPushOutcome {
                    identity: crate::service::network_runtime::NetGatewayRouteIdentityPushOutcome::Applied {
                        identity_profile_version: 1,
                    },
                    verification_keys: None,
                })
            })
            .await
            .unwrap_or_else(|error| panic!("{case}: {error}"));
        assert_eq!(receipt(&service, &id), written, "{case}");
    }
}

/// GuardedWake for the pod a Paused row runs for goes on as Wake, to resume,
/// and so does its retry.
#[tokio::test]
async fn guarded_wake_of_its_own_pod_resumes_a_paused_sandbox() {
    for blocking in [true, false] {
        let case = format!("blocking {blocking}");
        let (id, service) = live(SandboxState::Paused, Some(POD_A));
        let request = wake_request(&id, Some(POD_A), blocking);
        for attempt in ["first", "retry"] {
            let (code, message) = outcome(
                &id,
                service
                    .guarded_wake(internal_request(request.clone()))
                    .await,
            );
            assert_eq!(code, tonic::Code::Internal, "{case}, {attempt}: {message}");
            assert!(
                message.starts_with(AT_RESUME),
                "{case}, {attempt}: {message}"
            );
        }
    }
}

/// A `state` row that still names pod A, as a stop or suspend can leave it:
/// the route is named while the row is Started, then the state is set.
fn dormant(state: SandboxState) -> (String, SandboxManagerService) {
    let (id, service) = live(SandboxState::Started, Some(POD_A));
    service
        .db_conn()
        .unwrap()
        .execute(
            "UPDATE sandboxes SET state = ?2 WHERE id = ?1",
            crate::db::fixture::params![id, state.as_str()],
        )
        .unwrap();
    (id, service)
}

/// On a row with no live runtime, GuardedWake doesn't compare the pod and
/// answers as Wake does.
#[tokio::test]
async fn guarded_wake_of_a_dormant_sandbox_runs_as_wake() {
    for state in [SandboxState::Suspended, SandboxState::Stopped] {
        let (id, service) = dormant(state);
        let guarded = outcome(
            &id,
            service
                .guarded_wake(internal_request(wake_request(&id, Some(POD_B), true)))
                .await,
        );
        let (twin, twin_service) = dormant(state);
        let plain = outcome(
            &twin,
            twin_service
                .wake(internal_request(wake_request(&twin, Some(POD_B), true)))
                .await,
        );
        assert!(!guarded.1.contains("GuardedWake"), "{state}: {}", guarded.1);
        assert_eq!(guarded, plain, "{state}");
    }
}

/// Without a pod UID, GuardedWake is refused with `InvalidArgument` before it
/// reads the row.
#[tokio::test]
async fn guarded_wake_requires_a_pod_uid() {
    let (id, service) = live(SandboxState::Started, Some(POD_A));
    let before = snapshot(&service.db_conn().unwrap());
    for (case, request) in [
        (
            "no start context",
            WakeRequest {
                sandbox_id: id.clone(),
                ..Default::default()
            },
        ),
        ("no pod", wake_request(&id, None, true)),
    ] {
        let error = service
            .guarded_wake(internal_request(request))
            .await
            .expect_err(case);
        assert_eq!(
            error.code(),
            tonic::Code::InvalidArgument,
            "{case}: {error}"
        );
        assert_eq!(
            error.message(),
            "GuardedWake requires start_context.route_identity.pod_uid",
            "{case}"
        );
    }
    assert_unchanged("no pod", &before, &service.db_conn().unwrap());
}

/// Only root and the local operator role may send GuardedWake; the services
/// that send Wake are refused.
#[tokio::test]
async fn guarded_wake_admits_only_root_and_the_operator_role() {
    let (id, service) = live(SandboxState::Started, Some(POD_A));
    let before = snapshot(&service.db_conn().unwrap());
    let request = || wake_request(&id, Some(POD_B), true);
    for (caller, request) in [
        ("template manager", tmplmgr_request(request())),
        ("node-ctl", node_ctl_request(request())),
        ("node-api", node_api_trusted_lifecycle_request(request())),
    ] {
        let error = service.guarded_wake(request).await.expect_err(caller);
        assert_eq!(error.code(), tonic::Code::PermissionDenied, "{caller}");
    }
    assert_unchanged("callers", &before, &service.db_conn().unwrap());
}
