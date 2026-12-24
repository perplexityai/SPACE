//! A warm slot's Pod built with its template's policy as a seed: the shim's
//! first GuardedCreate sends that policy at generation 0 with cluster
//! authority and the template's reference, and a later GuardedWake of the
//! same Pod sends no policy. Both are accepted when Sandbox Manager requires
//! guarded cluster policy writes, as they are when it doesn't.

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
fn seed() -> NetworkPolicyV1 {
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

/// The Create a slot Pod's shim sends: the seed at generation 0 with
/// cluster authority, named by the template's reference at the template's
/// generation.
fn seed_create(id: &str) -> CreateRequest {
    let seed = seed();
    CreateRequest {
        sandbox_id: Some(id.to_owned()),
        owner: OWNER.to_owned(),
        network_policy: Some((&seed).into()),
        network_policy_authority: PolicyAuthority::Cluster.as_proto_i32(),
        network_policy_generation: 0,
        expected_policy_ref: EffectiveNetworkPolicyRef::cluster(
            EffectiveNetworkPolicyRefScope::Template,
            TEMPLATE,
            TEMPLATE_GENERATION,
            network_policy_hash(&seed),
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

/// A template lookup serving the seed at the template's generation.
fn templates(
    build: &TemplateBuild,
) -> std::sync::Arc<crate::template_resolver::fake::FakeTemplateResolver> {
    let mut response = build.response(BUILD);
    response.network_policy = Some((&seed()).into());
    response.network_policy_generation = TEMPLATE_GENERATION;
    response.network_policy_authority = PolicyAuthority::Cluster.as_proto_i32();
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
        templates(build),
        FakeNodeManager::default(),
    );
    fixture.service.requires_guarded_cluster_policy_writes = require;
    fixture
}

/// A seed GuardedCreate reaches the row insert whether or not guarded writes
/// are required: its reference names the policy it carries. The test
/// fixture's insert fence refuses the row, so reaching the fence is the
/// admission.
#[rstest::rstest]
#[case::guarded_writes_required(true)]
#[case::guarded_writes_not_required(false)]
#[tokio::test]
async fn a_warm_slot_seed_create_is_admitted_with_guarded_writes_required(#[case] require: bool) {
    if !enter_isolated_test_process() {
        return;
    }
    let build = TemplateBuild::new();
    let fixture = fixture(&build, require);
    let id = SandboxId::new().to_string();

    let error = tokio::time::timeout(
        super::create_after_lookup_tests::CREATE_WAIT,
        fixture
            .service
            .guarded_create(internal_request(seed_create(&id))),
    )
    .await
    .unwrap()
    .unwrap_err();

    assert!(
        error.message().contains("create fence refused row: "),
        "{error}"
    );
    assert!(!pplx_space_sbx_mgr_client::is_guarded_policy_write_required(&error));
}

/// The same seed sent as a plain Create, without a reference, is refused as
/// a write that has to be guarded.
#[tokio::test]
async fn a_warm_slot_seed_without_a_reference_is_refused_with_guarded_writes_required() {
    if !enter_isolated_test_process() {
        return;
    }
    let build = TemplateBuild::new();
    let fixture = fixture(&build, true);
    let id = SandboxId::new().to_string();
    let mut request = seed_create(&id);
    request.expected_policy_ref.clear();
    request.route_identity = None;

    let error = fixture.create(request).await.unwrap_err();

    assert!(
        pplx_space_sbx_mgr_client::is_guarded_policy_write_required(&error),
        "{error}"
    );
}

/// A sandbox created from a warm slot's seed and then `state`, with its
/// Pod's route recorded while it runs.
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
    crate::db::set_network_policy_fields(&conn, &id, Some(&seed()), 0, PolicyAuthority::Cluster)
        .unwrap();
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
