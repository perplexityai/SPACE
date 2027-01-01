//! A warm slot's Pod built with its template's policy: the shim's
//! GuardedCreate sends that policy as the template default the sandbox
//! inherits, with the template's reference, and a later GuardedWake of the
//! same Pod sends no policy. A shim without that form sends the policy as the
//! sandbox's own at generation 0. All are accepted when Sandbox Manager
//! requires guarded cluster policy writes, as they are when it doesn't.

use super::create_after_lookup_tests::{
    BUILD, Fixture, OWNER, TEMPLATE, TemplateBuild, create_request, enter_isolated_test_process,
    insert_created_row,
};
use super::*;
use crate::db::PolicyAuthority;
use crate::node_manager_transport::fake::FakeNodeManager;
use crate::service::activation_support::internal_request;
use pplx_space_k8s_ids::PodUid;
use pplx_space_net_common::{
    EffectiveNetworkPolicyRef, EffectiveNetworkPolicyRefScope, NetworkPolicyV1, network_policy_hash,
};
use pplx_space_sandbox_model::{
    ExecutionGeneration, RouteGeneration, SandboxActivationAttemptId, SpaceApiRouteIdentity,
};

/// The warm slot's Pod.
const POD: &str = "pool-pod-a";
/// The template's generation when the slot's Pod was built.
const TEMPLATE_GENERATION: u64 = 7;

/// The template's policy, which the slot's Pod is built with.
fn template_policy() -> NetworkPolicyV1 {
    serde_json::from_value(serde_json::json!({
        "version": "v1",
        "egress": {"default_action": "deny", "allow": [{"domain": "api.example.test"}]}
    }))
    .unwrap()
}

/// The route a slot Pod reports: its sandbox at execution and route
/// generation `generation`, and an activation attempt named after the
/// sandbox.
fn route(id: &str, generation: u64) -> SpaceApiRouteIdentity {
    SpaceApiRouteIdentity {
        sandbox_id: Some(id.parse().unwrap()),
        route_generation: Some(RouteGeneration::new(generation).unwrap()),
        substrate_kind: Some(pplx_space_node_model::NodeManagedBy::Kubernetes),
        execution_generation: Some(ExecutionGeneration::new(generation as i64).unwrap()),
        pod_uid: Some(PodUid::parse(POD).unwrap()),
        activation_attempt_id: Some(id.parse().unwrap()),
        current_node_id: None,
    }
}

/// The Create a slot Pod's shim sends: the template's policy at its
/// generation, as the default to inherit, named by the template's reference.
fn slot_create(id: &str) -> CreateRequest {
    let mut request = own_policy_create(id);
    request.template_network_policy = request.network_policy.take();
    request.template_network_policy_generation = TEMPLATE_GENERATION;
    request.template_network_policy_authority =
        std::mem::take(&mut request.network_policy_authority);
    request
}

/// The Create of a shim that sends a slot's policy as the sandbox's own, at
/// generation 0, with the template's reference.
fn own_policy_create(id: &str) -> CreateRequest {
    let policy = template_policy();
    CreateRequest {
        sandbox_id: Some(id.to_owned()),
        owner: OWNER.to_owned(),
        network_policy: Some((&policy).into()),
        network_policy_authority: PolicyAuthority::Cluster.as_proto_i32(),
        network_policy_generation: 0,
        expected_policy_ref: EffectiveNetworkPolicyRef::cluster(
            EffectiveNetworkPolicyRefScope::Template,
            TEMPLATE,
            TEMPLATE_GENERATION,
            network_policy_hash(&policy),
        )
        .unwrap()
        .to_string(),
        auto_lifecycle: Some(Default::default()),
        auto_lifecycle_authority: PolicyAuthority::Cluster.as_proto_i32(),
        route_identity: Some(
            super::super::activation_support::space_api_route_identity_to_wire(&route(id, 1))
                .unwrap(),
        ),
        ..create_request()
    }
}

/// A template lookup serving the policy at `generation` under `authority`.
fn templates(
    build: &TemplateBuild,
    generation: u64,
    authority: PolicyAuthority,
) -> std::sync::Arc<crate::template_resolver::fake::FakeTemplateResolver> {
    let mut response = build.response(BUILD);
    response.network_policy = Some((&template_policy()).into());
    response.network_policy_generation = generation;
    response.network_policy_authority = authority.as_proto_i32();
    std::sync::Arc::new(crate::template_resolver::fake::FakeTemplateResolver::new(
        move || {
            let mut response = tonic::Response::new(response.clone());
            pplx_space_template_mgr_client::lookup_scope::TemplateLookupScope::LocalExecution
                .receipt(&mut response);
            Ok(response)
        },
    ))
}

fn fixture(build: &TemplateBuild, require: bool) -> Fixture {
    let mut fixture = Fixture::new(
        crate::db::test_conn(),
        templates(build, TEMPLATE_GENERATION, PolicyAuthority::Cluster),
        FakeNodeManager::default(),
    );
    fixture.service.requires_guarded_cluster_policy_writes = require;
    fixture
}

/// Either form of a slot's GuardedCreate reaches the row insert whether or
/// not guarded writes are required. The test fixture's insert fence refuses
/// the row, so reaching the fence is the admission.
#[rstest::rstest]
#[tokio::test]
async fn a_warm_slot_create_is_admitted_with_guarded_writes_required(
    #[values(true, false)] require: bool,
    #[values(slot_create, own_policy_create)] create: fn(&str) -> CreateRequest,
) {
    if !enter_isolated_test_process() {
        return;
    }
    let build = TemplateBuild::new();
    let fixture = fixture(&build, require);
    let id = SandboxId::new().to_string();

    let error = guarded_create(&fixture, create(&id)).await;

    assert!(
        error.message().contains("create fence refused row: "),
        "{error}"
    );
    assert!(!pplx_space_sbx_mgr_client::is_guarded_policy_write_required(&error));
}

async fn guarded_create(fixture: &Fixture, request: CreateRequest) -> Status {
    tokio::time::timeout(
        super::create_after_lookup_tests::CREATE_WAIT,
        fixture.service.guarded_create(internal_request(request)),
    )
    .await
    .unwrap()
    .unwrap_err()
}

/// A slot whose template policy Template Manager serves only at an earlier
/// generation is refused as not ready yet, which the shim retries, and one
/// whose template default is set on its node is refused for good. Neither
/// reaches the row insert.
#[rstest::rstest]
#[case::an_earlier_generation(PolicyAuthority::Cluster, tonic::Code::Unavailable)]
#[case::set_on_the_node(PolicyAuthority::Local, tonic::Code::FailedPrecondition)]
#[tokio::test]
async fn a_warm_slot_create_is_refused_without_its_template_policy(
    #[case] authority: PolicyAuthority,
    #[case] code: tonic::Code,
) {
    if !enter_isolated_test_process() {
        return;
    }
    let build = TemplateBuild::new();
    let mut fixture = Fixture::new(
        crate::db::test_conn(),
        templates(&build, TEMPLATE_GENERATION - 1, authority),
        FakeNodeManager::default(),
    );
    fixture.service.requires_guarded_cluster_policy_writes = true;
    let id = SandboxId::new().to_string();

    let error = guarded_create(&fixture, slot_create(&id)).await;

    assert_eq!(error.code(), code, "{error}");
    assert!(!error.message().contains("create fence refused row"));
    assert_eq!(
        pplx_space_sbx_mgr_client::is_template_policy_dependency(&error),
        code == tonic::Code::Unavailable
    );
}

/// A sandbox created for a warm slot and then `state`, with its Pod's route
/// recorded while it runs.
fn row_as_created(state: SandboxState, require: bool) -> (String, SandboxManagerService) {
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    insert_created_row(
        &conn,
        &id,
        state,
        BUILD,
        &SandboxOwner::parse(OWNER.to_owned()).unwrap(),
        None,
    );
    if matches!(state, SandboxState::Started | SandboxState::Paused) {
        crate::db::update_space_api_route_identity(
            &conn,
            id.parse().unwrap(),
            &route(&id, 4),
            crate::auto_lifecycle_delete_receipts::RouteIdentityProvenance::ClusterFenced,
        )
        .unwrap();
    }
    let mut service = SandboxManagerService::for_test(conn);
    service.requires_guarded_cluster_policy_writes = require;
    (id, service)
}

/// The GuardedWake the same Pod's shim sends: no policy, its route, and a
/// new activation attempt.
fn wake(id: &str) -> WakeRequest {
    WakeRequest {
        sandbox_id: id.to_owned(),
        blocking: true,
        start_context: Some(crate::proto::WakeStartContext {
            route_identity: super::super::activation_support::space_api_route_identity_to_wire(
                &route(id, 4),
            ),
            operation_activation_attempt_id: Some(
                SandboxActivationAttemptId::new_after(id.parse().unwrap())
                    .unwrap()
                    .to_string(),
            ),
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// A GuardedWake of a warm slot's sandbox answers the same whether or not
/// guarded writes are required: it sends no policy, so there is no write to
/// guard. The fixture runs no net-gateway, so a wake that gets that far
/// stops there; what's compared is that requiring guarded writes changes
/// neither the answer nor where it stops. Paused time lets a wake waiting on
/// the gateway reach its deadline at once.
#[rstest::rstest]
#[case::stopped(SandboxState::Stopped)]
#[case::started(SandboxState::Started)]
#[case::paused(SandboxState::Paused)]
#[tokio::test(start_paused = true)]
async fn a_warm_slot_wake_answers_the_same_with_guarded_writes_required(
    #[case] state: SandboxState,
) {
    let mut outcomes = Vec::new();
    for require in [true, false] {
        let (id, service) = row_as_created(state, require);
        let answer = service.guarded_wake(internal_request(wake(&id))).await;
        outcomes.push(match answer {
            Ok(_) => (tonic::Code::Ok, String::new(), false),
            Err(error) => (
                error.code(),
                error.message().replace(&id, "<id>"),
                pplx_space_sbx_mgr_client::is_guarded_policy_write_required(&error),
            ),
        });
    }

    assert_eq!(outcomes[0], outcomes[1]);
    assert!(!outcomes[0].2, "{:?}", outcomes[0]);
}
