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
use crate::service::start_support::ActivationAdmissionKind;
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
    let handles = std::sync::Arc::strong_count(&wake_lock);
    let create = guarded_create(&fixture, reuse_request(&id, Some(POD_A)));
    tokio::pin!(create);
    // Drive the reuse until it holds a handle of the wake lock, which the
    // test holds.
    let waits = async {
        while std::sync::Arc::strong_count(&wake_lock) == handles {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    };
    tokio::select! {
        biased;
        answer = &mut create => panic!("GuardedCreate waits for the wake lock: {answer:?}"),
        waited = tokio::time::timeout(std::time::Duration::from_secs(5), waits) => {
            waited.expect("GuardedCreate reaches the wake lock");
        }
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
        let guarded_pod =
            super::super::start::GuardedStartPod::new(pod(POD_A), SandboxState::Started, None);
        service
            .finish_resident_wake_with_gateway_push(&id, &start, None, Some(&guarded_pod), |_, _| async {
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

/// Only root may send GuardedWake: it always carries a start context, which
/// the operator role may not send. Root gets past GuardedWake's own check;
/// the operator role and the services that send Wake are refused there.
#[tokio::test]
async fn guarded_wake_admits_only_root() {
    const OPERATOR_ROLE_UID: u32 = 3_999_102;
    let (id, mut service) = live(SandboxState::Started, Some(POD_A));
    service.peer_authorizer = pplx_space_uds_peer_auth::UdsPeerAuthorizer::new(
        "space-sandbox-manager",
        [
            pplx_space_host_layout::identities::users::SPACE_NODEAPI,
            pplx_space_host_layout::identities::users::SPACE_TMPLMGR,
            pplx_space_host_layout::identities::users::SPACE_NODECTL,
        ]
        .map(|user| {
            pplx_space_uds_peer_auth::UdsPeerAccount::with_fallback_uid(user.name, user.uid)
        })
        .into_iter()
        .chain([
            pplx_space_uds_peer_auth::UdsPeerAccount::role_with_fallback_uid(
                "guarded-wake-test-operator",
                pplx_space_uds_peer_auth::LocalRole::Operator,
                OPERATOR_ROLE_UID,
            ),
        ]),
    );
    let before = snapshot(&service.db_conn().unwrap());
    let request = || wake_request(&id, Some(POD_B), true);
    let operator_request = {
        let mut request = Request::new(request());
        request
            .extensions_mut()
            .insert(pplx_space_uds_peer_auth::PeerIdentity::new(
                OPERATOR_ROLE_UID,
                OPERATOR_ROLE_UID,
                None,
            ));
        request
    };
    for (caller, request) in [
        ("operator role", operator_request),
        ("template manager", tmplmgr_request(request())),
        ("node-ctl", node_ctl_request(request())),
        ("node-api", node_api_trusted_lifecycle_request(request())),
    ] {
        let error = service.guarded_wake(request).await.expect_err(caller);
        assert_eq!(
            error.code(),
            tonic::Code::PermissionDenied,
            "{caller}: {error}"
        );
        assert!(
            error
                .message()
                .ends_with("is not authorized for GuardedWake"),
            "{caller}: {error}"
        );
    }
    assert_unchanged("callers", &before, &service.db_conn().unwrap());

    // Root gets past it, to the pod compare.
    let error = service
        .guarded_wake(internal_request(request()))
        .await
        .expect_err("root");
    assert_eq!(
        error.code(),
        tonic::Code::FailedPrecondition,
        "root: {error}"
    );
    assert!(
        error
            .message()
            .contains("GuardedWake: sandbox runs for another pod"),
        "root: {error}"
    );
}

/// GuardedWake refuses, with `InvalidArgument` and before it reads the row,
/// the fields that send a Wake to Start before the pod compare: a STOPPED
/// target, the checkpoint fields and `runtime_upgrade`. A sandbox with no row is answered
/// `NotFound`, and nothing is staged.
#[tokio::test]
async fn guarded_wake_refuses_what_starts_before_the_compare() {
    let (id, service) = live(SandboxState::Started, Some(POD_A));
    let before = snapshot(&service.db_conn().unwrap());
    let with = |edit: fn(&mut WakeRequest)| {
        let mut request = wake_request(&id, Some(POD_A), false);
        edit(&mut request);
        request
    };
    for (case, request, message) in [
        (
            "stopped target",
            with(|request| request.target_state = crate::proto::WakeTargetState::Stopped as i32),
            "GuardedWake doesn't take target_state STOPPED",
        ),
        (
            "storage URI",
            with(|request| {
                request
                    .start_context
                    .as_mut()
                    .unwrap()
                    .suspend_restore_storage_uri = Some("s3://bucket/checkpoint".to_owned())
            }),
            "GuardedWake doesn't take suspend_restore_storage_uri, suspend_restore_source_node \
             or expected_local_artifact_id",
        ),
        (
            "source node",
            with(|request| {
                request
                    .start_context
                    .as_mut()
                    .unwrap()
                    .suspend_restore_source_node = Some("node".to_owned())
            }),
            "GuardedWake doesn't take suspend_restore_storage_uri, suspend_restore_source_node \
             or expected_local_artifact_id",
        ),
        (
            "local artifact",
            with(|request| {
                request
                    .start_context
                    .as_mut()
                    .unwrap()
                    .expected_local_artifact_id = Some("artifact".to_owned())
            }),
            "GuardedWake doesn't take suspend_restore_storage_uri, suspend_restore_source_node \
             or expected_local_artifact_id",
        ),
        (
            "runtime upgrade",
            with(|request| request.runtime_upgrade = Some(Default::default())),
            "GuardedWake doesn't take runtime_upgrade",
        ),
        (
            "runtime upgrade of a Direct sandbox",
            with(|request| {
                request.blocking = true;
                request.target_state = crate::proto::WakeTargetState::Started as i32;
                request.runtime_upgrade = Some(Default::default());
                let context = request.start_context.as_mut().unwrap();
                context.route_identity.as_mut().unwrap().substrate_kind =
                    crate::proto::SandboxSubstrateKind::Direct as i32;
            }),
            "GuardedWake doesn't take runtime_upgrade",
        ),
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
        assert_eq!(error.message(), message, "{case}");
    }
    assert_unchanged("fields", &before, &service.db_conn().unwrap());

    let missing = SandboxId::new().to_string();
    for blocking in [true, false] {
        let error = service
            .guarded_wake(internal_request(wake_request(
                &missing,
                Some(POD_A),
                blocking,
            )))
            .await
            .expect_err("missing");
        assert_eq!(
            error.code(),
            tonic::Code::NotFound,
            "blocking {blocking}: {error}"
        );
        assert!(
            error
                .message()
                .starts_with("GuardedWake: sandbox not found"),
            "{error}"
        );
    }
    assert_unchanged("missing", &before, &service.db_conn().unwrap());
}

/// A row pod A's activation is armed on: a cold start (STARTING) or a
/// restore (RESTORING) at execution generation 4 and the sandbox's attempt,
/// with operation `operation`. The route names pod A, as the activation's
/// runtime fields write leaves it.
fn armed(
    kind: crate::db::ActivationKind,
) -> (String, SandboxManagerService, SandboxActivationAttemptId) {
    let from = match kind {
        crate::db::ActivationKind::ColdStart => SandboxState::Stopped,
        crate::db::ActivationKind::Restore => SandboxState::Suspended,
    };
    let (id, service) = dormant(from);
    let operation = SandboxActivationAttemptId::new_after(attempt(&id)).unwrap();
    crate::db::begin_activation_with_route_evidence(
        &service.db_conn().unwrap(),
        &id,
        from,
        kind,
        Some(ExecutionGeneration::new(4).unwrap()),
        Some(attempt(&id)),
        crate::db::ActivationRouteAdmission {
            operation_activation_attempt_id: Some(operation),
            ..Default::default()
        },
    )
    .unwrap()
    .unwrap();
    (id, service, operation)
}

/// A Wake for pod B at the generation and attempt pod A's armed activation
/// holds, with a newer operation.
fn other_pod_wake(id: &str, blocking: bool) -> WakeRequest {
    let mut request = wake_request(id, Some(POD_B), blocking);
    let newer = SandboxActivationAttemptId::new_after(
        SandboxActivationAttemptId::new_after(attempt(id)).unwrap(),
    )
    .unwrap();
    request
        .start_context
        .as_mut()
        .unwrap()
        .operation_activation_attempt_id = Some(newer.to_string());
    request
}

/// Assert that pod A's armed activation still holds `operation`.
fn assert_armed_operation(
    service: &SandboxManagerService,
    id: &str,
    operation: SandboxActivationAttemptId,
    case: &str,
) {
    let episode = crate::db::cleanup_episode(&service.db_conn().unwrap(), id)
        .unwrap()
        .expect("the activation stays armed");
    assert_eq!(
        episode.operation_activation_attempt_id,
        Some(operation),
        "{case}"
    );
}

/// GuardedWake doesn't compare or bind on a row an activation is armed on.
/// A blocking one waits for it to settle, writing nothing, until its
/// deadline; a non-blocking one answers `WAKE_TRANSITION_WAIT` without the
/// route, which names pod A, starts nothing and records no completed wake. The armed
/// activation keeps its operation, and every row of every table is as it
/// was.
#[tokio::test]
async fn guarded_wake_does_not_bind_another_pod_to_an_armed_activation() {
    for kind in [
        crate::db::ActivationKind::Restore,
        crate::db::ActivationKind::ColdStart,
    ] {
        for blocking in [true, false] {
            let case = format!("{kind:?}, blocking {blocking}");
            let (id, service, operation) = armed(kind);
            let before = snapshot(&service.db_conn().unwrap());
            let mut request = internal_request(other_pod_wake(&id, blocking));
            request
                .metadata_mut()
                .insert("grpc-timeout", "300m".parse().unwrap());

            let unsettled_wait = std::sync::Arc::new(tokio::sync::Notify::new());

            let answer = tokio::time::timeout(
                std::time::Duration::from_secs(30),
                super::super::activation::UNSETTLED_WAIT.scope(
                    std::sync::Arc::clone(&unsettled_wait),
                    service.guarded_wake(request),
                ),
            )
            .await
            .expect("GuardedWake answers");
            // A blocking GuardedWake waited on the unsettled row; a
            // non-blocking one didn't.
            let waited = tokio::time::timeout(
                std::time::Duration::from_millis(100),
                unsettled_wait.notified(),
            )
            .await
            .is_ok();
            assert_eq!(waited, blocking, "{case}: waited on the unsettled row");

            if blocking {
                let error = answer.expect_err(&case);
                assert_eq!(
                    error.code(),
                    tonic::Code::DeadlineExceeded,
                    "{case}: {error}"
                );
                assert!(!error.message().contains("GuardedWake"), "{case}: {error}");
            } else {
                let answer = answer
                    .unwrap_or_else(|error| panic!("{case}: {error}"))
                    .into_inner();
                assert_eq!(
                    answer.transition,
                    crate::proto::WakeTransition::Wait as i32,
                    "{case}"
                );
                assert_eq!(answer.route_identity, None, "{case}");
            }
            assert_armed_operation(&service, &id, operation, &case);
            assert!(
                service.auto_lifecycle.last_wake_completed_at(&id).is_none(),
                "{case}: no completed wake is recorded"
            );
            if !blocking {
                take_inventory_publish(&service, &id, &case);
            }
            assert_unchanged(&case, &before, &service.db_conn().unwrap());
        }
    }
}

/// An answered Wake, `WAKE_TRANSITION_WAIT` included, queues the node's
/// inventory publish for the sandbox, as before. Check that it was queued,
/// then take it back out so the rest of the database can be compared whole.
fn take_inventory_publish(service: &SandboxManagerService, id: &str, case: &str) {
    let db = service.db_conn().unwrap();
    let removed = db
        .execute(
            "DELETE FROM node_dirty_refs
             WHERE element_kind = 'sandbox_inventory' AND element_value = ?1",
            [id],
        )
        .unwrap();
    assert_eq!(
        removed, 1,
        "{case}: the answer queues the inventory publish"
    );
    db.execute("UPDATE node_dirty_ref_revision SET value = value - 1", [])
        .unwrap();
}

/// Once pod A's activation settles, a blocking GuardedWake for pod B that
/// waited on it compares the row and is refused, writing nothing; and a
/// GuardedWake for pod A, as a retry of its Create after the cold start or
/// restore completed, goes on as Wake.
#[tokio::test]
async fn guarded_wake_compares_once_the_activation_settles() {
    for kind in [
        crate::db::ActivationKind::Restore,
        crate::db::ActivationKind::ColdStart,
    ] {
        let case = format!("{kind:?}");
        let (id, service, _) = armed(kind);
        let unsettled_wait = std::sync::Arc::new(tokio::sync::Notify::new());
        let waiting = tokio::spawn(super::super::activation::UNSETTLED_WAIT.scope(
            std::sync::Arc::clone(&unsettled_wait),
            {
                let service = service.clone();
                let request = internal_request(other_pod_wake(&id, true));
                async move { service.guarded_wake(request).await }
            },
        ));
        tokio::time::timeout(
            std::time::Duration::from_secs(30),
            unsettled_wait.notified(),
        )
        .await
        .expect("GuardedWake waits on the unsettled row");
        assert!(
            !waiting.is_finished(),
            "{case}: GuardedWake waits for the row"
        );
        {
            let conn = service.db_conn().unwrap();
            let episode = crate::db::cleanup_episode(&conn, &id).unwrap().unwrap();
            let settled = match kind {
                crate::db::ActivationKind::ColdStart => {
                    crate::db::mark_start_succeeded(&conn, &id, Some(episode.id)).unwrap()
                }
                crate::db::ActivationKind::Restore => crate::db::mark_restore_succeeded(
                    &conn,
                    &id,
                    SandboxState::Started,
                    Some(episode.id),
                )
                .unwrap(),
            };
            assert!(settled, "{case}");
            name_pod(&conn, &id, Some(POD_A));
        }
        let settled = snapshot(&service.db_conn().unwrap());

        let error = tokio::time::timeout(std::time::Duration::from_secs(30), waiting)
            .await
            .expect("GuardedWake answers")
            .unwrap()
            .expect_err(&case);
        assert_eq!(
            error.code(),
            tonic::Code::FailedPrecondition,
            "{case}: {error}"
        );
        assert!(error.message().contains("GuardedWake"), "{case}: {error}");
        assert_unchanged(&case, &settled, &service.db_conn().unwrap());

        for blocking in [true, false] {
            let (code, message) = outcome(
                &id,
                service
                    .guarded_wake(internal_request(wake_request(&id, Some(POD_A), blocking)))
                    .await,
            );
            assert_eq!(
                code,
                tonic::Code::Aborted,
                "{case}, retry, blocking {blocking}: {message}"
            );
            assert!(
                message.starts_with(AT_GATEWAY_PUSH),
                "{case}, retry, blocking {blocking}: {message}"
            );
        }
    }
}

/// Start doesn't take the wake lock, so the row can come to run for another
/// pod between GuardedWake's compare and its route adoption. The adoption
/// write compares again and refuses it with `FailedPrecondition`, writing
/// nothing. Wake, which doesn't compare, writes the adoption as before and
/// ends at the route check of its operation receipt.
#[tokio::test]
async fn the_adoption_write_compares_the_pod_again() {
    for guarded in [true, false] {
        let case = if guarded { "GuardedWake" } else { "Wake" };
        let (id, service) = live(SandboxState::Started, Some(POD_A));
        let barrier = std::sync::Arc::new(crate::service::cleanup_executor::TestAdmissionBarrier {
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Semaphore::new(0),
        });
        let wake = tokio::spawn(super::super::activation::ADOPT_BARRIER.scope(
            std::sync::Arc::clone(&barrier),
            {
                let service = service.clone();
                let request = internal_request(wake_request(&id, Some(POD_A), true));
                async move {
                    if guarded {
                        service.guarded_wake(request).await
                    } else {
                        service.wake(request).await
                    }
                }
            },
        ));
        tokio::time::timeout(
            std::time::Duration::from_secs(30),
            barrier.entered.notified(),
        )
        .await
        .expect("the Wake reaches its adoption");
        let swapped = {
            let conn = service.db_conn().unwrap();
            name_pod(&conn, &id, Some(POD_B));
            snapshot(&conn)
        };
        barrier.release.add_permits(1);
        let (code, message) = outcome(
            &id,
            tokio::time::timeout(std::time::Duration::from_secs(30), wake)
                .await
                .expect("the Wake answers")
                .unwrap(),
        );
        if guarded {
            assert_eq!(code, tonic::Code::FailedPrecondition, "{case}: {message}");
            assert!(
                message.starts_with("GuardedWake: sandbox runs for another pod"),
                "{message}"
            );
            assert_unchanged(case, &swapped, &service.db_conn().unwrap());
        } else {
            assert_eq!(
                (code, message.as_str()),
                (
                    tonic::Code::Aborted,
                    "activation route evidence does not match the selected execution"
                ),
                "{case}"
            );
            assert_ne!(
                snapshot(&service.db_conn().unwrap()),
                swapped,
                "{case}: adopted"
            );
        }
    }
}

/// GuardedWake compares the pod UID again before route adoption, also when
/// adoption has nothing to write: here the row comes to name pod B at the
/// same generations, attempt and node, so the adoption of pod A's request
/// finds the route current, or the request names no activation attempt and
/// isn't adopted. Neither request carries an operation. The Wake is refused with
/// `FailedPrecondition` before it records a completed wake, and every row of
/// every table is as it was after the swap.
#[tokio::test]
async fn guarded_wake_compares_the_pod_before_adoption_that_writes_nothing() {
    for provisional in [false, true] {
        let case = if provisional {
            "provisional attempt"
        } else {
            "unchanged route"
        };
        let (id, service) = live(SandboxState::Started, Some(POD_A));
        let mut request = wake_request(&id, Some(POD_A), true);
        let start = request.start_context.as_mut().unwrap();
        start.operation_activation_attempt_id = None;
        if provisional {
            start.route_identity.as_mut().unwrap().activation_attempt_id = None;
        }
        let barrier = std::sync::Arc::new(crate::service::cleanup_executor::TestAdmissionBarrier {
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Semaphore::new(0),
        });
        let wake = tokio::spawn(super::super::activation::ADOPT_BARRIER.scope(
            std::sync::Arc::clone(&barrier),
            {
                let service = service.clone();
                let request = internal_request(request);
                async move { service.guarded_wake(request).await }
            },
        ));
        tokio::time::timeout(
            std::time::Duration::from_secs(30),
            barrier.entered.notified(),
        )
        .await
        .expect("the Wake reaches its adoption");
        let swapped = {
            // The route adoption would write, node ID included, so the
            // adoption finds it current.
            let conn = service.db_conn().unwrap();
            crate::db::update_space_api_route_identity(
                &conn,
                id.parse().unwrap(),
                &SpaceApiRouteIdentity {
                    current_node_id: service.local_node_id,
                    ..route(&id, Some(POD_B))
                },
                crate::auto_lifecycle_delete_receipts::RouteIdentityProvenance::ClusterFenced,
            )
            .unwrap();
            snapshot(&conn)
        };
        barrier.release.add_permits(1);
        let (code, message) = outcome(
            &id,
            tokio::time::timeout(std::time::Duration::from_secs(30), wake)
                .await
                .expect("the Wake answers")
                .unwrap(),
        );
        assert_eq!(code, tonic::Code::FailedPrecondition, "{case}: {message}");
        assert!(
            message.starts_with("GuardedWake: sandbox runs for another pod"),
            "{case}: {message}"
        );
        assert!(
            service.auto_lifecycle.last_wake_completed_at(&id).is_none(),
            "{case}: no completed wake is recorded"
        );
        assert_unchanged(case, &swapped, &service.db_conn().unwrap());
    }
}

/// Start and Stop don't take the wake lock, so after a resident Wake's own
/// writes and its gateway push the row can come to run for another pod
/// before the Wake reads the row its answer is built from. GuardedWake
/// compares that row and answers `FailedPrecondition`, blocking or not,
/// writing nothing more; Wake answers with the route the row holds. With no
/// swap, GuardedWake answers as Wake does.
#[tokio::test]
async fn guarded_wake_compares_the_row_its_answer_is_built_from() {
    for blocking in [true, false] {
        for (guarded, swap) in [(true, true), (false, true), (true, false)] {
            let case = format!("guarded {guarded}, swap {swap}, blocking {blocking}");
            let (id, service) = live(SandboxState::Started, Some(POD_A));
            let barrier =
                std::sync::Arc::new(crate::service::cleanup_executor::TestAdmissionBarrier {
                    entered: tokio::sync::Notify::new(),
                    release: tokio::sync::Semaphore::new(0),
                });
            let wake = tokio::spawn(super::super::activation::ROUTE_PUSH_APPLIED.scope(
                (),
                super::super::activation::ANSWER_BARRIER.scope(std::sync::Arc::clone(&barrier), {
                    let service = service.clone();
                    let request = internal_request(wake_request(&id, Some(POD_A), blocking));
                    async move {
                        if guarded {
                            service.guarded_wake(request).await
                        } else {
                            service.wake(request).await
                        }
                    }
                }),
            ));
            tokio::time::timeout(
                std::time::Duration::from_secs(30),
                barrier.entered.notified(),
            )
            .await
            .expect("the Wake reaches its answer");
            let written = {
                let conn = service.db_conn().unwrap();
                if swap {
                    name_pod(&conn, &id, Some(POD_B));
                }
                snapshot(&conn)
            };
            barrier.release.add_permits(1);
            let answer = tokio::time::timeout(std::time::Duration::from_secs(30), wake)
                .await
                .expect("the Wake answers")
                .unwrap();
            if guarded && swap {
                let (code, message) = outcome(&id, answer);
                assert_eq!(code, tonic::Code::FailedPrecondition, "{case}: {message}");
                assert!(
                    message.starts_with("GuardedWake: sandbox runs for another pod"),
                    "{case}: {message}"
                );
                assert_unchanged(&case, &written, &service.db_conn().unwrap());
            } else {
                let answer = answer
                    .unwrap_or_else(|error| panic!("{case}: {error}"))
                    .into_inner();
                assert_eq!(
                    answer
                        .route_identity
                        .and_then(|route| route.pod_uid)
                        .as_deref(),
                    Some(if swap { POD_B } else { POD_A }),
                    "{case}"
                );
            }
        }
    }
}

/// Create commits CREATED before it retires its armed episode, so in that
/// window no transition moves the row and the armed episode alone makes it
/// unsettled. A blocking GuardedWake waits on it until its deadline and
/// starts nothing; a non-blocking one answers `WAKE_TRANSITION_WAIT`. Every
/// row of every table is as it was.
#[tokio::test]
async fn guarded_wake_waits_on_a_created_row_with_an_armed_create() {
    for blocking in [true, false] {
        let case = format!("blocking {blocking}");
        let conn = crate::db::test_conn();
        let sandbox_id = SandboxId::new();
        let id = sandbox_id.to_string();
        crate::db::test_fixtures::crashed::created_with_armed_create_cleanup(
            &conn,
            crate::db::InsertSandboxParams {
                guest_image: Default::default(),
                id: &id,
                uuid8: &pplx_space_sandbox_model::SandboxRuntimeLabel::from_sandbox_id(sandbox_id),
                state: SandboxState::Creating.into(),
                template: "seed",
                template_hash: Some("hash"),
                user: &pplx_space_accounts::SandboxOwner::parse("user").unwrap(),
                runtime: pplx_space_execution_spec::RuntimeKind::Firecracker.alias(),
                snapshots_enabled: false,
                rootfs_size_mb: None,
                disk_io_limits: Default::default(),
                pool_template: None,
                volume_encryption: false,
                process_env: &std::collections::BTreeMap::new(),
                auto_lifecycle: &pplx_space_auto_lifecycle::AutoLifecyclePolicy::disabled(),
                network_policy_override: None,
                network_policy_generation: 0,
                network_policy_authority: PolicyAuthority::Cluster,
                auto_lifecycle_authority: PolicyAuthority::Cluster,
            },
        );
        let service = SandboxManagerService::for_test(conn);
        let before = snapshot(&service.db_conn().unwrap());
        let mut request = internal_request(wake_request(&id, Some(POD_B), blocking));
        request
            .metadata_mut()
            .insert("grpc-timeout", "300m".parse().unwrap());
        let unsettled_wait = std::sync::Arc::new(tokio::sync::Notify::new());

        let answer = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            super::super::activation::UNSETTLED_WAIT.scope(
                std::sync::Arc::clone(&unsettled_wait),
                service.guarded_wake(request),
            ),
        )
        .await
        .expect("GuardedWake answers");
        let waited = tokio::time::timeout(
            std::time::Duration::from_millis(100),
            unsettled_wait.notified(),
        )
        .await
        .is_ok();
        assert_eq!(waited, blocking, "{case}: waited on the unsettled row");

        if blocking {
            let error = answer.expect_err(&case);
            assert_eq!(
                error.code(),
                tonic::Code::DeadlineExceeded,
                "{case}: {error}"
            );
        } else {
            let answer = answer
                .unwrap_or_else(|error| panic!("{case}: {error}"))
                .into_inner();
            assert_eq!(
                answer.transition,
                crate::proto::WakeTransition::Wait as i32,
                "{case}"
            );
            take_inventory_publish(&service, &id, &case);
        }
        assert!(
            service.auto_lifecycle.last_wake_completed_at(&id).is_none(),
            "{case}: no completed wake is recorded"
        );
        assert_unchanged(&case, &before, &service.db_conn().unwrap());
    }
}

// ------------------------------------------- GuardedWake after its lock waits

/// `request` with a network namespace, so its Start gets past the checks of
/// its request and reaches its locks.
fn with_netns(mut request: WakeRequest) -> WakeRequest {
    request.start_context.as_mut().unwrap().netns_path = Some("/var/run/netns/test".to_owned());
    request
}

/// A barrier that holds its task until the test releases it.
fn hold() -> std::sync::Arc<crate::service::cleanup_executor::TestAdmissionBarrier> {
    std::sync::Arc::new(crate::service::cleanup_executor::TestAdmissionBarrier {
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Semaphore::new(0),
    })
}

/// Waits until a second handle keeps `id`'s artifact lock alive: the test
/// holds it, so the other one is a caller waiting for it.
async fn until_artifact_lock_waited(service: &SandboxManagerService, id: &str, held: usize) {
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while service.write_gate.artifact_lock_handles(id) == held {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the Wake waits for the artifact lock");
}

/// `id`'s Wake for pod B with a network namespace and a newer execution, so
/// its Start gets past the checks of its request.
fn dormant_wake(id: &str) -> Request<WakeRequest> {
    let mut request = with_netns(wake_request(id, Some(POD_B), true));
    let route = request
        .start_context
        .as_mut()
        .unwrap()
        .route_identity
        .as_mut()
        .unwrap();
    route.execution_generation = Some(5);
    route.route_generation = Some(5);
    internal_request(request)
}

/// On a row with no live runtime, GuardedWake doesn't compare the pod and
/// goes on into its cold start or restore as Wake does: the unit-test
/// service ends a cold start at the template, and both reach a restore's
/// artifact lock.
#[tokio::test]
async fn guarded_wake_of_a_dormant_sandbox_starts_as_wake() {
    let mut answers = Vec::new();
    for guarded in [true, false] {
        let (id, service) = dormant(SandboxState::Stopped);
        let request = dormant_wake(&id);
        let (code, message) = outcome(
            &id,
            if guarded {
                service.guarded_wake(request).await
            } else {
                service.wake(request).await
            },
        );
        // The test's template-manager socket is per service.
        let message = message.split(" at /tmp/").next().unwrap().to_owned();
        answers.push((code, message));
    }
    assert!(
        answers[0]
            .1
            .starts_with("cannot connect to template-manager"),
        "{answers:?}"
    );
    assert_eq!(answers[0], answers[1]);

    for guarded in [true, false] {
        let (id, service) = dormant(SandboxState::Suspended);
        let held = service
            .write_gate
            .lock_for_activation(&id, ActivationAdmissionKind::Restore)
            .await;
        let handles = service.write_gate.artifact_lock_handles(&id);
        let wake = tokio::spawn({
            let service = service.clone();
            let request = dormant_wake(&id);
            async move {
                if guarded {
                    service.guarded_wake(request).await
                } else {
                    service.wake(request).await
                }
            }
        });
        until_artifact_lock_waited(&service, &id, handles).await;
        wake.abort();
        drop(held);
    }
}

/// A GuardedWake's restore that waited on the artifact lock compares the row
/// it reads once it has the lock. Here another pod's restore armed the row
/// while it waited: the Wake goes back to waiting, blocking, or answers
/// `WAKE_TRANSITION_WAIT`, writing nothing, and the other restore finishes;
/// the blocking Wake then compares the STARTED row and is refused.
#[tokio::test]
async fn a_guarded_restore_queued_on_the_artifact_lock_waits_for_another_restore() {
    for blocking in [true, false] {
        let case = format!("blocking {blocking}");
        let (id, service) = dormant(SandboxState::Suspended);
        let held = service
            .write_gate
            .lock_for_activation(&id, ActivationAdmissionKind::Restore)
            .await;
        let handles = service.write_gate.artifact_lock_handles(&id);
        let unsettled_wait = std::sync::Arc::new(tokio::sync::Notify::new());
        let wake = tokio::spawn(super::super::activation::UNSETTLED_WAIT.scope(
            std::sync::Arc::clone(&unsettled_wait),
            {
                let service = service.clone();
                let mut request =
                    internal_request(with_netns(wake_request(&id, Some(POD_A), blocking)));
                request
                    .metadata_mut()
                    .insert("grpc-timeout", "1500m".parse().unwrap());
                async move { service.guarded_wake(request).await }
            },
        ));
        until_artifact_lock_waited(&service, &id, handles).await;
        let (armed, episode) = {
            let conn = service.db_conn().unwrap();
            crate::db::begin_activation_with_route_evidence(
                &conn,
                &id,
                SandboxState::Suspended,
                crate::db::ActivationKind::Restore,
                Some(ExecutionGeneration::new(4).unwrap()),
                Some(attempt(&id)),
                crate::db::ActivationRouteAdmission::default(),
            )
            .unwrap()
            .unwrap();
            let episode = crate::db::cleanup_episode(&conn, &id).unwrap().unwrap();
            (snapshot(&conn), episode)
        };
        drop(held);

        if blocking {
            tokio::time::timeout(std::time::Duration::from_secs(2), unsettled_wait.notified())
                .await
                .expect("GuardedWake waits on the armed row");
            assert!(!wake.is_finished(), "{case}: GuardedWake waits for the row");
        } else {
            let answer = tokio::time::timeout(std::time::Duration::from_secs(2), wake)
                .await
                .expect("GuardedWake answers")
                .unwrap()
                .unwrap_or_else(|error| panic!("{case}: {error}"))
                .into_inner();
            assert_eq!(
                answer.transition,
                crate::proto::WakeTransition::Wait as i32,
                "{case}"
            );
            take_inventory_publish(&service, &id, &case);
            assert_unchanged(&case, &armed, &service.db_conn().unwrap());
            assert!(
                service.auto_lifecycle.last_wake_completed_at(&id).is_none(),
                "{case}: no completed wake is recorded"
            );
            continue;
        }
        assert_unchanged(&case, &armed, &service.db_conn().unwrap());

        let finished = {
            let conn = service.db_conn().unwrap();
            assert!(
                crate::db::mark_restore_succeeded(
                    &conn,
                    &id,
                    SandboxState::Started,
                    Some(episode.id)
                )
                .unwrap(),
                "{case}: the other restore finishes"
            );
            name_pod(&conn, &id, Some(POD_B));
            snapshot(&conn)
        };
        let error = tokio::time::timeout(std::time::Duration::from_secs(2), wake)
            .await
            .expect("GuardedWake answers")
            .unwrap()
            .expect_err(&case);
        assert_eq!(
            error.code(),
            tonic::Code::FailedPrecondition,
            "{case}: {error}"
        );
        assert!(error.message().contains("GuardedWake"), "{case}: {error}");
        assert_unchanged(&case, &finished, &service.db_conn().unwrap());
    }
}

/// A GuardedWake's restore that waited on the artifact lock decided from a
/// SUSPENDED row. Here a restore for the same pod finished while it waited,
/// so the row it reads once it has the lock is settled, names its pod and is
/// STARTED. The restore claims nothing and the Wake decides again from that
/// row: blocking, it runs as the Wake of a STARTED row, which the unit-test
/// service ends at the gateway push; non-blocking, it answers
/// `WAKE_TRANSITION_WAIT`.
#[tokio::test]
async fn a_guarded_restore_that_finds_the_row_started_for_its_pod_decides_again() {
    for blocking in [true, false] {
        let case = format!("blocking {blocking}");
        let (id, service) = dormant(SandboxState::Suspended);
        let held = service
            .write_gate
            .lock_for_activation(&id, ActivationAdmissionKind::Restore)
            .await;
        let handles = service.write_gate.artifact_lock_handles(&id);
        let wake = tokio::spawn({
            let service = service.clone();
            let request = internal_request(with_netns(wake_request(&id, Some(POD_A), blocking)));
            async move { service.guarded_wake(request).await }
        });
        until_artifact_lock_waited(&service, &id, handles).await;
        let started = {
            let conn = service.db_conn().unwrap();
            crate::db::begin_activation_with_route_evidence(
                &conn,
                &id,
                SandboxState::Suspended,
                crate::db::ActivationKind::Restore,
                Some(ExecutionGeneration::new(4).unwrap()),
                Some(attempt(&id)),
                crate::db::ActivationRouteAdmission::default(),
            )
            .unwrap()
            .unwrap();
            let episode = crate::db::cleanup_episode(&conn, &id).unwrap().unwrap();
            assert!(
                crate::db::mark_restore_succeeded(
                    &conn,
                    &id,
                    SandboxState::Started,
                    Some(episode.id)
                )
                .unwrap(),
                "{case}: the other restore finishes"
            );
            name_pod(&conn, &id, Some(POD_A));
            snapshot(&conn)
        };
        drop(held);

        let answer = tokio::time::timeout(std::time::Duration::from_secs(2), wake)
            .await
            .expect("GuardedWake answers")
            .unwrap();
        if blocking {
            let (code, message) = outcome(&id, answer);
            assert_eq!(code, tonic::Code::Aborted, "{case}: {message}");
            assert!(message.starts_with(AT_GATEWAY_PUSH), "{case}: {message}");
        } else {
            let answer = answer
                .unwrap_or_else(|error| panic!("{case}: {error}"))
                .into_inner();
            assert_eq!(
                answer.transition,
                crate::proto::WakeTransition::Wait as i32,
                "{case}"
            );
            take_inventory_publish(&service, &id, &case);
            assert_unchanged(&case, &started, &service.db_conn().unwrap());
        }
    }
}

/// A GuardedWake's restore that waited on the staging lock decided from a
/// SUSPENDED row. Here another restore finished while it waited, so the row
/// it reads once it has the lock is STARTED. A row whose route names another
/// pod is refused with `FailedPrecondition`. A row that names its own pod is
/// not claimed, and the Wake decides again from it: blocking, it runs as the
/// Wake of a STARTED row, which the unit-test service ends at the gateway
/// push; non-blocking, it answers `WAKE_TRANSITION_WAIT`.
#[tokio::test]
async fn a_guarded_restore_queued_on_the_staging_lock_compares_the_row() {
    for (row_pod, blocking) in [(POD_B, true), (POD_A, true), (POD_A, false)] {
        let case = format!("row of {row_pod}, blocking {blocking}");
        let (id, service) = dormant(SandboxState::Suspended);
        let staging = service.auto_lifecycle.staging_lock(&id);
        let held = std::sync::Arc::clone(&staging).lock_owned().await;
        let holders = std::sync::Arc::strong_count(&staging);
        let wake = tokio::spawn({
            let service = service.clone();
            let mut request = with_netns(wake_request(&id, Some(POD_A), blocking));
            let route = request
                .start_context
                .as_mut()
                .unwrap()
                .route_identity
                .as_mut()
                .unwrap();
            route.execution_generation = Some(5);
            route.route_generation = Some(5);
            let request = internal_request(request);
            async move { service.guarded_wake(request).await }
        });
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while std::sync::Arc::strong_count(&staging) == holders {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the Wake waits for the staging lock");
        let started = {
            let conn = service.db_conn().unwrap();
            crate::db::begin_activation_with_route_evidence(
                &conn,
                &id,
                SandboxState::Suspended,
                crate::db::ActivationKind::Restore,
                Some(ExecutionGeneration::new(4).unwrap()),
                Some(attempt(&id)),
                crate::db::ActivationRouteAdmission::default(),
            )
            .unwrap()
            .unwrap();
            let episode = crate::db::cleanup_episode(&conn, &id).unwrap().unwrap();
            assert!(
                crate::db::mark_restore_succeeded(
                    &conn,
                    &id,
                    SandboxState::Started,
                    Some(episode.id)
                )
                .unwrap(),
                "{case}: the other restore finishes"
            );
            name_pod(&conn, &id, Some(row_pod));
            snapshot(&conn)
        };
        drop(held);

        let answer = tokio::time::timeout(std::time::Duration::from_secs(2), wake)
            .await
            .expect("GuardedWake answers")
            .unwrap();
        if row_pod == POD_B {
            let (code, message) = outcome(&id, answer);
            assert_eq!(code, tonic::Code::FailedPrecondition, "{case}: {message}");
            assert!(message.contains("GuardedWake"), "{case}: {message}");
            assert_unchanged(&case, &started, &service.db_conn().unwrap());
        } else if blocking {
            let (code, message) = outcome(&id, answer);
            assert_eq!(code, tonic::Code::Aborted, "{case}: {message}");
            assert!(message.starts_with(AT_GATEWAY_PUSH), "{case}: {message}");
        } else {
            let answer = answer
                .unwrap_or_else(|error| panic!("{case}: {error}"))
                .into_inner();
            assert_eq!(
                answer.transition,
                crate::proto::WakeTransition::Wait as i32,
                "{case}"
            );
            take_inventory_publish(&service, &id, &case);
            assert_unchanged(&case, &started, &service.db_conn().unwrap());
        }
    }
}

/// A GuardedWake's Start never restores a sandbox with no row: it answers
/// `NotFound` and creates none.
#[tokio::test]
async fn a_guarded_start_never_restores_a_missing_sandbox() {
    let (_, service) = dormant(SandboxState::Suspended);
    let id = SandboxId::new().to_string();
    let before = snapshot(&service.db_conn().unwrap());
    let start = WakeStartConfig {
        guarded_pod_uid: Some(pod(POD_A)),
        ..WakeStartConfig::default()
    };
    let mut request = start.start_request(&id, true, Some(1)).unwrap();
    request.netns_path = Some("/var/run/netns/test".to_owned());
    let error = Box::pin(service.start_sandbox_with_upgrade_authority(
        request,
        false,
        super::super::activation_support::IdentityFreeDirectActivationAuthority::Denied,
        super::super::start::StartAdmission {
            guarded_pod: Some(super::super::start::GuardedStartPod::new(
                pod(POD_A),
                SandboxState::Suspended,
                None,
            )),
            ..Default::default()
        },
    ))
    .await
    .expect_err("a missing sandbox");
    assert_eq!(error.code(), tonic::Code::NotFound, "{error}");
    assert!(service.lookup_sandbox(&id).is_err());
    assert_unchanged("missing sandbox", &before, &service.db_conn().unwrap());
}

/// A resident GuardedWake compares the row it goes on with after its route
/// adoption, before it records a completed wake or pushes the route: here
/// the row came to run for pod B after the adoption, and the Wake is refused
/// with `FailedPrecondition`, writing nothing more.
#[tokio::test]
async fn guarded_wake_compares_the_row_it_goes_on_with_after_adoption() {
    let (id, service) = live(SandboxState::Started, Some(POD_A));
    let barrier = hold();
    let wake = tokio::spawn(super::super::activation::ADOPTED_BARRIER.scope(
        std::sync::Arc::clone(&barrier),
        {
            let service = service.clone();
            let request = internal_request(wake_request(&id, Some(POD_A), true));
            async move { service.guarded_wake(request).await }
        },
    ));
    tokio::time::timeout(
        std::time::Duration::from_secs(2),
        barrier.entered.notified(),
    )
    .await
    .expect("the Wake adopts the route");
    let swapped = {
        let conn = service.db_conn().unwrap();
        name_pod(&conn, &id, Some(POD_B));
        snapshot(&conn)
    };
    barrier.release.add_permits(1);
    let (code, message) = outcome(
        &id,
        tokio::time::timeout(std::time::Duration::from_secs(2), wake)
            .await
            .expect("the Wake answers")
            .unwrap(),
    );
    assert_eq!(code, tonic::Code::FailedPrecondition, "{message}");
    assert!(
        message.starts_with("GuardedWake: sandbox runs for another pod"),
        "{message}"
    );
    assert!(
        service.auto_lifecycle.last_wake_completed_at(&id).is_none(),
        "no completed wake is recorded"
    );
    assert_unchanged("adopted", &swapped, &service.db_conn().unwrap());
}

/// A GuardedWake's resume that waited on the resume lock compares the row it
/// reads once it has the lock. A row that came to run for pod B is refused
/// with `FailedPrecondition` before the network policy refresh, writing
/// nothing; a row a transition is moving sends a non-blocking Wake back with
/// `WAKE_TRANSITION_WAIT`, resuming nothing.
#[tokio::test]
async fn a_guarded_resume_compares_the_row_after_the_resume_lock() {
    for (moved, blocking) in [(false, true), (false, false), (true, false)] {
        let case = format!("moved {moved}, blocking {blocking}");
        let (id, service) = live(SandboxState::Paused, Some(POD_A));
        let held = service
            .write_gate
            .lock_for_activation(&id, ActivationAdmissionKind::ResidentResume)
            .await;
        let handles = service.write_gate.artifact_lock_handles(&id);
        let wake = tokio::spawn({
            let service = service.clone();
            let request = internal_request(wake_request(&id, Some(POD_A), blocking));
            async move { service.guarded_wake(request).await }
        });
        until_artifact_lock_waited(&service, &id, handles).await;
        let changed = {
            let conn = service.db_conn().unwrap();
            if moved {
                crate::db::test_fixtures::state_write_fixtures::write_status(
                    &conn,
                    &id,
                    SandboxState::Pausing,
                );
            } else {
                name_pod(&conn, &id, Some(POD_B));
            }
            snapshot(&conn)
        };
        drop(held);
        let answer = tokio::time::timeout(std::time::Duration::from_secs(2), wake)
            .await
            .expect("the Wake answers")
            .unwrap();
        if moved {
            let answer = answer
                .unwrap_or_else(|error| panic!("{case}: {error}"))
                .into_inner();
            assert_eq!(
                answer.transition,
                crate::proto::WakeTransition::Wait as i32,
                "{case}"
            );
            take_inventory_publish(&service, &id, &case);
        } else {
            let (code, message) = outcome(&id, answer);
            assert_eq!(code, tonic::Code::FailedPrecondition, "{case}: {message}");
            assert!(
                message.starts_with("GuardedWake: sandbox runs for another pod"),
                "{case}: {message}"
            );
        }
        assert_unchanged(&case, &changed, &service.db_conn().unwrap());
    }
}

/// The network policy record before a GuardedWake's resume reads the row
/// under the same database guard: a row that runs for pod B is refused with
/// `FailedPrecondition` and nothing is recorded. For pod B, and without a
/// pod UID, the reference is stored.
#[tokio::test]
async fn the_policy_record_before_a_guarded_resume_compares_the_pod() {
    let (id, service) = live(SandboxState::Paused, Some(POD_B));
    let before = snapshot(&service.db_conn().unwrap());
    let record = |policy_ref: &str, pod_uid: Option<&PodUid>| {
        service.mark_network_policy_applied_for_pod(
            &id,
            super::super::auth_lookup::AppliedNetworkPolicy {
                inherited: true,
                generation: 1,
                authority: PolicyAuthority::Cluster,
                netgtw_pid: None,
                policy_ref,
            },
            pod_uid,
        )
    };
    let recorded = || {
        service
            .lookup_sandbox(&id)
            .unwrap()
            .applied_network_policy_ref
    };
    let error = record("ref-a", Some(&pod(POD_A))).expect_err("another pod");
    assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
    assert_unchanged("another pod", &before, &service.db_conn().unwrap());
    record("ref-b", Some(&pod(POD_B))).unwrap();
    assert_eq!(recorded(), "ref-b");
    record("ref-none", None).unwrap();
    assert_eq!(recorded(), "ref-none");
}

/// Runs a GuardedWake of `id` for pod A under `barrier`, set by `scope`, and
/// runs `change` on the database once the Wake is held there. Answers the
/// Wake's result.
async fn wake_changed_at(
    service: &SandboxManagerService,
    id: &str,
    blocking: bool,
    barrier: &'static tokio::task::LocalKey<
        std::sync::Arc<crate::service::cleanup_executor::TestAdmissionBarrier>,
    >,
    change: impl FnOnce(&crate::db::Connection),
) -> tokio::task::JoinHandle<Result<Response<WakeResponse>, Status>> {
    wake_changed_and_waiting(service, id, blocking, barrier, change)
        .await
        .0
}

/// [`wake_changed_at`], with the signal the Wake gives each time it waits on
/// a row that hasn't settled.
async fn wake_changed_and_waiting(
    service: &SandboxManagerService,
    id: &str,
    blocking: bool,
    barrier: &'static tokio::task::LocalKey<
        std::sync::Arc<crate::service::cleanup_executor::TestAdmissionBarrier>,
    >,
    change: impl FnOnce(&crate::db::Connection),
) -> (
    tokio::task::JoinHandle<Result<Response<WakeResponse>, Status>>,
    std::sync::Arc<tokio::sync::Notify>,
) {
    let held = hold();
    let waits = std::sync::Arc::new(tokio::sync::Notify::new());
    let wake = tokio::spawn(super::super::activation::UNSETTLED_WAIT.scope(
        std::sync::Arc::clone(&waits),
        barrier.scope(std::sync::Arc::clone(&held), {
            let service = service.clone();
            let request = internal_request(with_netns(wake_request(id, Some(POD_A), blocking)));
            async move { service.guarded_wake(request).await }
        }),
    ));
    tokio::time::timeout(std::time::Duration::from_secs(2), held.entered.notified())
        .await
        .expect("the Wake reaches the barrier");
    change(&service.db_conn().unwrap());
    held.release.add_permits(16);
    (wake, waits)
}

/// Waits until the Wake waits on a row that hasn't settled.
async fn until_waiting(
    case: &str,
    waits: &tokio::sync::Notify,
    wake: &tokio::task::JoinHandle<Result<Response<WakeResponse>, Status>>,
) {
    tokio::time::timeout(std::time::Duration::from_secs(5), waits.notified())
        .await
        .unwrap_or_else(|_| panic!("{case}: the Wake waits for the row"));
    assert!(!wake.is_finished(), "{case}: the Wake waits for the row");
}

async fn answered(
    wake: tokio::task::JoinHandle<Result<Response<WakeResponse>, Status>>,
) -> Result<Response<WakeResponse>, Status> {
    tokio::time::timeout(std::time::Duration::from_secs(5), wake)
        .await
        .expect("GuardedWake answers")
        .unwrap()
}

/// The Wake answers `WAKE_TRANSITION_WAIT`, recording no completed wake.
fn assert_waits(
    service: &SandboxManagerService,
    id: &str,
    case: &str,
    answer: Result<Response<WakeResponse>, Status>,
) {
    let answer = answer
        .unwrap_or_else(|error| panic!("{case}: {error}"))
        .into_inner();
    assert_eq!(
        answer.transition,
        crate::proto::WakeTransition::Wait as i32,
        "{case}"
    );
    take_inventory_publish(service, id, case);
    assert!(
        service.auto_lifecycle.last_wake_completed_at(id).is_none(),
        "{case}: no completed wake is recorded"
    );
}

/// A GuardedWake decided to start a STOPPED row, and another Start for the
/// same pod finishes before its Start first reads the row. That Start claims
/// nothing: a blocking Wake decides again from the STARTED row, which the
/// unit-test service ends at the gateway push, and a non-blocking one answers
/// `WAKE_TRANSITION_WAIT`.
#[tokio::test]
async fn a_guarded_start_first_reads_the_state_its_wake_decided_from() {
    for blocking in [true, false] {
        let case = format!("blocking {blocking}");
        let (id, service) = dormant(SandboxState::Stopped);
        let wake = wake_changed_at(
            &service,
            &id,
            blocking,
            &super::super::activation::START_BARRIER,
            |conn| {
                crate::db::test_fixtures::state_write_fixtures::write_status(
                    conn,
                    &id,
                    SandboxState::Started,
                );
            },
        )
        .await;
        let answer = answered(wake).await;
        if blocking {
            let (code, message) = outcome(&id, answer);
            assert_eq!(code, tonic::Code::Aborted, "{case}: {message}");
            assert!(message.starts_with(AT_GATEWAY_PUSH), "{case}: {message}");
        } else {
            assert_waits(&service, &id, &case, answer);
        }
    }
}

/// A GuardedWake decided to start a STOPPED row, and the row is staged for a
/// restore before its Start first reads it. The Start doesn't restore for
/// that decision: a non-blocking Wake answers `WAKE_TRANSITION_WAIT` and
/// every row is as it was.
#[tokio::test]
async fn a_guarded_start_does_not_restore_for_a_stopped_decision() {
    let (id, service) = dormant(SandboxState::Stopped);
    let mut staged = None;
    let wake = wake_changed_at(
        &service,
        &id,
        false,
        &super::super::activation::START_BARRIER,
        |conn| {
            crate::db::test_fixtures::state_write_fixtures::write_status(
                conn,
                &id,
                SandboxState::Suspended,
            );
            staged = Some(snapshot(conn));
        },
    )
    .await;
    assert_waits(&service, &id, "restaged", answered(wake).await);
    assert_unchanged("restaged", &staged.unwrap(), &service.db_conn().unwrap());
}

/// After its route adoption a resident GuardedWake goes on only from a row
/// still in the state it decided from. Here another activation is starting
/// the sandbox for pod B by then: a non-blocking Wake answers
/// `WAKE_TRANSITION_WAIT`; a blocking one waits, and is refused with
/// `FailedPrecondition` once the row settles for pod B. Neither records a
/// completed wake.
#[tokio::test]
async fn guarded_wake_waits_when_the_row_is_moving_after_adoption() {
    use crate::db::test_fixtures::state_write_fixtures::write_status;
    for blocking in [true, false] {
        let case = format!("blocking {blocking}");
        let (id, service) = live(SandboxState::Started, Some(POD_A));
        let (wake, waits) = wake_changed_and_waiting(
            &service,
            &id,
            blocking,
            &super::super::activation::ADOPTED_BARRIER,
            |conn| {
                name_pod(conn, &id, Some(POD_B));
                write_status(conn, &id, SandboxState::Starting);
            },
        )
        .await;
        if !blocking {
            assert_waits(&service, &id, &case, answered(wake).await);
            continue;
        }
        until_waiting(&case, &waits, &wake).await;
        write_status(&service.db_conn().unwrap(), &id, SandboxState::Started);
        let (code, message) = outcome(&id, answered(wake).await);
        assert_eq!(code, tonic::Code::FailedPrecondition, "{case}: {message}");
        assert!(
            message.starts_with("GuardedWake: sandbox runs for another pod"),
            "{case}: {message}"
        );
        assert!(
            service.auto_lifecycle.last_wake_completed_at(&id).is_none(),
            "{case}: no completed wake is recorded"
        );
    }
}

/// The row a GuardedWake's answer is built from is compared in any state: a
/// STARTING row whose route names pod B is answered with
/// `FailedPrecondition`, blocking or not, and one that names pod A with its
/// route.
#[tokio::test]
async fn guarded_wake_compares_a_moving_row_its_answer_is_built_from() {
    for blocking in [true, false] {
        for row_pod in [POD_B, POD_A] {
            let case = format!("row of {row_pod}, blocking {blocking}");
            let (id, service) = live(SandboxState::Started, Some(POD_A));
            let barrier = hold();
            let wake = tokio::spawn(super::super::activation::ROUTE_PUSH_APPLIED.scope(
                (),
                super::super::activation::ANSWER_BARRIER.scope(std::sync::Arc::clone(&barrier), {
                    let service = service.clone();
                    let request = internal_request(wake_request(&id, Some(POD_A), blocking));
                    async move { service.guarded_wake(request).await }
                }),
            ));
            tokio::time::timeout(
                std::time::Duration::from_secs(5),
                barrier.entered.notified(),
            )
            .await
            .expect("the Wake reaches its answer");
            {
                let conn = service.db_conn().unwrap();
                name_pod(&conn, &id, Some(row_pod));
                crate::db::test_fixtures::state_write_fixtures::write_status(
                    &conn,
                    &id,
                    SandboxState::Starting,
                );
            }
            barrier.release.add_permits(1);
            let answer = answered(wake).await;
            if row_pod == POD_B {
                let (code, message) = outcome(&id, answer);
                assert_eq!(code, tonic::Code::FailedPrecondition, "{case}: {message}");
            } else {
                let route = answer
                    .unwrap_or_else(|error| panic!("{case}: {error}"))
                    .into_inner()
                    .route_identity;
                assert_eq!(
                    route.and_then(|route| route.pod_uid).as_deref(),
                    Some(POD_A),
                    "{case}"
                );
            }
        }
    }
}

/// Stop doesn't take the wake lock, so the row can be STOPPING by the time a
/// resident GuardedWake adopts its route, and an activation can move it for
/// another pod. The adoption is refused then, and the Wake reads the row
/// again: a non-blocking one answers `WAKE_TRANSITION_WAIT` and the row is as
/// it was; a blocking one waits, and decides again once the row settles. When
/// pod A's route was published, pod B's conflicts with it whatever state the
/// row is in, and the Wake answers that at once.
#[tokio::test]
async fn guarded_wake_waits_when_the_row_is_moving_at_its_adoption() {
    use crate::db::test_fixtures::state_write_fixtures::write_status;
    for (row_pod, moving, published, blocking) in [
        (POD_A, SandboxState::Stopping, false, true),
        (POD_A, SandboxState::Stopping, false, false),
        (POD_B, SandboxState::Starting, false, true),
        (POD_B, SandboxState::Starting, false, false),
        (POD_B, SandboxState::Starting, true, true),
        (POD_B, SandboxState::Starting, true, false),
    ] {
        let case = format!("{moving} for {row_pod}, published {published}, blocking {blocking}");
        let (id, service) = live(SandboxState::Started, Some(POD_A));
        if published {
            service
                .adopt_authoritative_route_identity_for(
                    id.parse().unwrap(),
                    &route(&id, Some(POD_A)),
                    None,
                )
                .unwrap();
        }
        let mut moved = None;
        let (wake, waits) = wake_changed_and_waiting(
            &service,
            &id,
            blocking,
            &super::super::activation::ADOPT_BARRIER,
            |conn| {
                name_pod(conn, &id, Some(row_pod));
                write_status(conn, &id, moving);
                moved = Some(snapshot(conn));
            },
        )
        .await;
        if published {
            let (code, message) = outcome(&id, answered(wake).await);
            assert_eq!(code, tonic::Code::FailedPrecondition, "{case}: {message}");
            assert_eq!(
                message, "runtime route identity conflicts with the current stream epoch",
                "{case}"
            );
            assert!(
                futures_util::FutureExt::now_or_never(waits.notified()).is_none(),
                "{case}: the Wake doesn't wait"
            );
            assert_unchanged(&case, &moved.unwrap(), &service.db_conn().unwrap());
            continue;
        }
        if !blocking {
            assert_waits(&service, &id, &case, answered(wake).await);
            assert_unchanged(&case, &moved.unwrap(), &service.db_conn().unwrap());
            continue;
        }
        until_waiting(&case, &waits, &wake).await;
        assert_unchanged(&case, &moved.unwrap(), &service.db_conn().unwrap());
        let settled = if moving == SandboxState::Stopping {
            SandboxState::Stopped
        } else {
            SandboxState::Started
        };
        write_status(&service.db_conn().unwrap(), &id, settled);
        let (code, message) = outcome(&id, answered(wake).await);
        if row_pod == POD_B {
            assert_eq!(code, tonic::Code::FailedPrecondition, "{case}: {message}");
            assert!(
                message.starts_with("GuardedWake: sandbox runs for another pod"),
                "{case}: {message}"
            );
        } else {
            assert!(
                message.starts_with("cannot connect to template-manager"),
                "{case}: the Wake starts the stopped row: {code:?} {message}"
            );
        }
    }
}

/// A resident Wake whose route generation is older than the one the STARTED
/// row came to have is `Aborted` at once, blocking or not, guarded or not:
/// the row is settled in the state the Wake decided from, so reading it again
/// would change nothing. A plain Wake is `Aborted` on a STOPPING row too.
#[tokio::test]
async fn a_refused_adoption_on_a_settled_row_keeps_its_answer() {
    use crate::db::test_fixtures::state_write_fixtures::write_status;
    for (guarded, stopping, blocking) in [
        (true, false, true),
        (true, false, false),
        (false, false, true),
        (false, true, true),
    ] {
        let case = format!("guarded {guarded}, stopping {stopping}, blocking {blocking}");
        let (id, service) = live(SandboxState::Started, Some(POD_A));
        let held = hold();
        let waits = std::sync::Arc::new(tokio::sync::Notify::new());
        let wake = tokio::spawn(super::super::activation::UNSETTLED_WAIT.scope(
            std::sync::Arc::clone(&waits),
            super::super::activation::ADOPT_BARRIER.scope(std::sync::Arc::clone(&held), {
                let service = service.clone();
                let request =
                    internal_request(with_netns(wake_request(&id, Some(POD_A), blocking)));
                async move {
                    if guarded {
                        service.guarded_wake(request).await
                    } else {
                        service.wake(request).await
                    }
                }
            }),
        ));
        tokio::time::timeout(std::time::Duration::from_secs(5), held.entered.notified())
            .await
            .expect("the Wake reaches its adoption");
        let changed = {
            let conn = service.db_conn().unwrap();
            if stopping {
                write_status(&conn, &id, SandboxState::Stopping);
            } else {
                let mut newer = route(&id, Some(POD_A));
                newer.route_generation = Some(RouteGeneration::new(5).unwrap());
                newer.execution_generation = Some(ExecutionGeneration::new(5).unwrap());
                crate::db::update_space_api_route_identity(
                    &conn,
                    id.parse().unwrap(),
                    &newer,
                    crate::auto_lifecycle_delete_receipts::RouteIdentityProvenance::ClusterFenced,
                )
                .unwrap();
            }
            snapshot(&conn)
        };
        // One permit, given back when the Wake goes on: a Wake that decided
        // again would come back here.
        held.release.add_permits(1);
        let (code, message) = outcome(&id, answered(wake).await);
        assert_eq!(code, tonic::Code::Aborted, "{case}: {message}");
        assert!(!message.starts_with(AT_GATEWAY_PUSH), "{case}: {message}");
        assert!(
            futures_util::FutureExt::now_or_never(held.entered.notified()).is_none(),
            "{case}: the Wake adopts once"
        );
        assert!(
            futures_util::FutureExt::now_or_never(waits.notified()).is_none(),
            "{case}: the Wake doesn't wait"
        );
        assert_unchanged(&case, &changed, &service.db_conn().unwrap());
    }
}

/// A GuardedWake for the row's own pod carries an older generation than the
/// published route, and a Pause moves the row before the adoption. The
/// adoption's `Aborted` is about the generation, so the Wake answers it at
/// once, blocking or not: it doesn't wait for the Pause to end, resumes
/// nothing and records no completed wake.
#[tokio::test]
async fn an_older_generation_is_refused_while_the_row_is_pausing() {
    use crate::db::test_fixtures::state_write_fixtures::write_status;
    for blocking in [true, false] {
        let case = format!("blocking {blocking}");
        let conn = crate::db::test_conn();
        let id = SandboxId::new().to_string();
        insert_test_sandbox(&conn, &id, SandboxState::Started);
        name_pod(&conn, &id, Some(POD_A));
        let node = FakeNodeManager::default().serve();
        let service = SandboxManagerService::new_with_options(
            conn,
            crate::service::SandboxManagerServiceOptions {
                node_manager: node.connector(),
                ..crate::service::SandboxManagerServiceOptions::for_test()
            },
        );
        let mut newer = route(&id, Some(POD_A));
        newer.route_generation = Some(RouteGeneration::new(5).unwrap());
        newer.execution_generation = Some(ExecutionGeneration::new(5).unwrap());
        service
            .adopt_authoritative_route_identity_for(id.parse().unwrap(), &newer, None)
            .unwrap();
        let mut pausing = None;
        let (mut wake, waits) = wake_changed_and_waiting(
            &service,
            &id,
            blocking,
            &super::super::activation::ADOPT_BARRIER,
            |conn| {
                write_status(conn, &id, SandboxState::Pausing);
                pausing = Some(snapshot(conn));
            },
        )
        .await;
        // The Pause ends if the Wake waits for it.
        let answer = tokio::select! {
            answer = &mut wake => answer.unwrap(),
            () = waits.notified() => {
                write_status(&service.db_conn().unwrap(), &id, SandboxState::Paused);
                let answer = answered(wake).await;
                panic!("{case}: the Wake waited, then answered {answer:?}, with {:?}", node.calls());
            }
        };
        let (code, message) = outcome(&id, answer);
        assert_eq!(code, tonic::Code::Aborted, "{case}: {message}");
        assert_eq!(
            message, "runtime route generation is older than the published stream epoch",
            "{case}"
        );
        assert_unchanged(&case, &pausing.unwrap(), &service.db_conn().unwrap());
        assert!(
            !node.calls().iter().any(|call| call == "ResumeSandbox"),
            "{case}: {:?}",
            node.calls()
        );
        assert!(
            service.auto_lifecycle.last_wake_completed_at(&id).is_none(),
            "{case}: no completed wake is recorded"
        );
    }
}

/// A GuardedWake's activity timer write takes the row it was computed from.
/// When the row has moved, or is on another node execution, it writes nothing
/// and marks the row changed, so the Wake decides again.
#[tokio::test]
async fn a_guarded_timer_write_requires_the_row_it_was_computed_from() {
    for moved in [true, false] {
        let case = format!("moved {moved}");
        let (id, service) = live(SandboxState::Started, Some(POD_A));
        let read = service.lookup_sandbox(&id).unwrap();
        let guarded_pod = super::super::start::GuardedStartPod::new(
            pod(POD_A),
            SandboxState::Started,
            read.node_execution_id,
        );
        let changed = {
            let conn = service.db_conn().unwrap();
            if moved {
                name_pod(&conn, &id, Some(POD_B));
                crate::db::test_fixtures::state_write_fixtures::write_status(
                    &conn,
                    &id,
                    SandboxState::Starting,
                );
            } else {
                move_execution(&conn, &id);
            }
            snapshot(&conn)
        };
        let error = service
            .touch_runtime_state_for_guest_activity_for_pod(
                &read,
                crate::service::activation_support::GuestActivityKind::Access,
                Some(&guarded_pod),
            )
            .expect_err(&case);
        assert_eq!(error.code(), tonic::Code::Aborted, "{case}: {error}");
        assert!(guarded_pod.found_row_changed(), "{case}");
        assert_unchanged(&case, &changed, &service.db_conn().unwrap());
    }
}

/// Puts `id` on another node execution, leaving its state and route.
fn move_execution(conn: &crate::db::Connection, id: &str) {
    conn.execute(
        "UPDATE sandboxes SET node_execution_id = ?2 WHERE id = ?1",
        crate::db::fixture::params![id, SandboxActivationAttemptId::new().to_string()],
    )
    .unwrap();
}

/// A GuardedWake's restore is queued on the artifact lock while another
/// restore claims the row and rolls back, or while the row is deleted and
/// created again: the row is SUSPENDED as before, on another node execution.
/// The queued restore stops before its staging lock, which this test holds. A
/// non-blocking Wake answers `WAKE_TRANSITION_WAIT` and the row is as it was;
/// a blocking one decides again, from the row as it is now.
#[tokio::test]
async fn a_guarded_restore_queued_on_the_artifact_lock_compares_the_node_execution() {
    for (replaced, blocking) in [(false, true), (false, false), (true, true), (true, false)] {
        let case = format!("replaced {replaced}, blocking {blocking}");
        let (id, service) = dormant(SandboxState::Suspended);
        let staging = service.auto_lifecycle.staging_lock(&id);
        let _staging = std::sync::Arc::clone(&staging).lock_owned().await;
        let locked = service
            .write_gate
            .lock_for_activation(&id, ActivationAdmissionKind::Restore)
            .await;
        let handles = service.write_gate.artifact_lock_handles(&id);
        let starts = hold();
        starts.release.add_permits(16);
        let wake = tokio::spawn(super::super::activation::START_BARRIER.scope(
            std::sync::Arc::clone(&starts),
            {
                let service = service.clone();
                let request =
                    internal_request(with_netns(wake_request(&id, Some(POD_A), blocking)));
                async move { service.guarded_wake(request).await }
            },
        ));
        tokio::time::timeout(std::time::Duration::from_secs(5), starts.entered.notified())
            .await
            .expect("the Wake starts its restore");
        until_artifact_lock_waited(&service, &id, handles).await;
        let decided = service.lookup_sandbox(&id).unwrap();
        let changed = {
            let conn = service.db_conn().unwrap();
            if replaced {
                conn.execute("DELETE FROM sandboxes WHERE id = ?1", [&id])
                    .unwrap();
                insert_test_sandbox(&conn, &id, SandboxState::Suspended);
                move_execution(&conn, &id);
            } else {
                crate::service::tests::service_tests::register_full_suspend_artifact(&conn, &id);
                crate::db::begin_activation_with_route_evidence(
                    &conn,
                    &id,
                    SandboxState::Suspended,
                    crate::db::ActivationKind::Restore,
                    Some(ExecutionGeneration::new(4).unwrap()),
                    Some(attempt(&id)),
                    crate::db::ActivationRouteAdmission::default(),
                )
                .unwrap()
                .unwrap();
                let episode = crate::db::cleanup_episode(&conn, &id).unwrap().unwrap();
                crate::db::request_cleanup_episode(
                    &conn,
                    &id,
                    episode.id,
                    pplx_space_sandbox_model::SandboxQuarantineReasonCode::RestorePrepareFailed,
                    "restore prepare failed",
                )
                .unwrap();
                crate::db::complete_cleanup_episode(&conn, &id, episode.id)
                    .unwrap()
                    .expect("the rollback completes");
            }
            snapshot(&conn)
        };
        let now = service.lookup_sandbox(&id).unwrap();
        assert!(now.state.is_unowned(SandboxState::Suspended), "{case}");
        assert_ne!(now.node_execution_id, decided.node_execution_id, "{case}");
        drop(locked);
        if blocking {
            tokio::time::timeout(std::time::Duration::from_secs(5), starts.entered.notified())
                .await
                .unwrap_or_else(|_| panic!("{case}: the Wake decides again"));
            wake.abort();
        } else {
            assert_waits(&service, &id, &case, answered(wake).await);
            assert_unchanged(&case, &changed, &service.db_conn().unwrap());
        }
    }
}
