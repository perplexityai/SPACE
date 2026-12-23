//! GuardedCreate: Create for a caller that always carries
//! `expected_policy_ref`.

use super::create_after_lookup_tests::{
    BUILD, CREATE_WAIT, Fixture, TemplateBuild, create_request, enter_isolated_test_process,
};
use super::*;
use crate::db::PolicyAuthority;
use crate::node_manager_transport::fake::FakeNodeManager;
use crate::service::tests::service_tests::{
    node_api_trusted_lifecycle_request, node_ctl_request, tmplmgr_request,
};
use pplx_space_net_common::{
    EffectiveNetworkPolicyRef, EffectiveNetworkPolicyRefScope, NetworkPolicyV1, network_policy_hash,
};
use pplx_space_uds_peer_auth::PeerIdentity;

fn policy(allowed: &str) -> NetworkPolicyV1 {
    serde_json::from_value(serde_json::json!({
        "version": "v1",
        "egress": {"default_action": "deny", "allow": [{"domain": allowed}]}
    }))
    .unwrap()
}

fn root_request<T>(message: T) -> Request<T> {
    let mut request = Request::new(message);
    request
        .extensions_mut()
        .insert(PeerIdentity::new(0, 0, None));
    request
}

fn fixture() -> (TemplateBuild, Fixture) {
    let build = TemplateBuild::new();
    let fixture = Fixture::new(
        crate::db::test_conn(),
        build.resolver(BUILD),
        FakeNodeManager::default(),
    );
    (build, fixture)
}

async fn guarded_create(fixture: &Fixture, request: Request<CreateRequest>) -> Status {
    tokio::time::timeout(CREATE_WAIT, fixture.service.guarded_create(request))
        .await
        .unwrap_or_else(|_| panic!("GuardedCreate waited longer than {CREATE_WAIT:?}"))
        .expect_err("the insert fence refuses every row")
}

/// An override Create of `id` whose reference names `allowed`'s policy at
/// cluster generation 5.
fn override_request(id: &str, allowed: &str) -> CreateRequest {
    let requested = policy("api.example.test");
    CreateRequest {
        sandbox_id: Some(id.to_owned()),
        network_policy: Some((&requested).into()),
        network_policy_authority: PolicyAuthority::Cluster.as_proto_i32(),
        network_policy_generation: 5,
        expected_policy_ref: EffectiveNetworkPolicyRef::cluster(
            EffectiveNetworkPolicyRefScope::Sandbox,
            id,
            5,
            network_policy_hash(&policy(allowed)),
        )
        .unwrap()
        .to_string(),
        ..create_request()
    }
}

/// With a reference, GuardedCreate answers exactly as Create: a matching
/// reference reaches the row insert, another is refused with the mismatch
/// marker.
#[tokio::test]
async fn guarded_create_with_a_reference_answers_as_create() {
    if !enter_isolated_test_process() {
        return;
    }
    for (case, allowed, matches) in [
        ("matching", "api.example.test", true),
        ("other", "other.example.test", false),
    ] {
        let id = SandboxId::new().to_string();
        let (_build, plain) = fixture();
        let create = plain
            .create(override_request(&id, allowed))
            .await
            .unwrap_err();
        let (_build, guarded) = fixture();
        let error = guarded_create(&guarded, root_request(override_request(&id, allowed))).await;

        // A fenced row's JSON carries its creation time, so only a refusal
        // before the insert is compared word for word.
        assert_eq!(error.code(), create.code(), "{case}: {error}");
        if !matches {
            assert_eq!(error.message(), create.message(), "{case}: {error}");
        }
        assert_eq!(
            pplx_space_sbx_mgr_client::is_policy_ref_mismatch(&error),
            !matches,
            "{case}: {error}"
        );
        for answer in [&error, &create] {
            assert_eq!(
                answer.message().contains("create fence refused row: "),
                matches,
                "{case}: {answer}"
            );
        }
    }
}

/// Without a reference GuardedCreate is refused before the template lookup,
/// any node-manager call or any row.
#[tokio::test]
async fn guarded_create_without_a_reference_is_refused_before_anything_runs() {
    if !enter_isolated_test_process() {
        return;
    }
    let (_build, fixture) = fixture();
    let request = CreateRequest {
        expected_policy_ref: String::new(),
        ..override_request(&SandboxId::new().to_string(), "api.example.test")
    };

    let error = guarded_create(&fixture, root_request(request)).await;

    assert_eq!(error.code(), tonic::Code::InvalidArgument, "{error}");
    assert!(fixture.templates.requests().is_empty());
    assert!(fixture.node_manager.calls().is_empty());
    assert_eq!(fixture.row_count(), 0);
}

/// Only root and the local operator role may send GuardedCreate; the
/// services that send Create are refused before anything runs.
#[tokio::test]
async fn guarded_create_admits_only_root_and_the_operator_role() {
    if !enter_isolated_test_process() {
        return;
    }
    let (_build, fixture) = fixture();
    let request = || override_request(&SandboxId::new().to_string(), "api.example.test");
    for (caller, request) in [
        ("template manager", tmplmgr_request(request())),
        ("node-ctl", node_ctl_request(request())),
        ("node-api", node_api_trusted_lifecycle_request(request())),
    ] {
        let error = guarded_create(&fixture, request).await;
        assert_eq!(error.code(), tonic::Code::PermissionDenied, "{caller}");
    }
    assert!(fixture.templates.requests().is_empty());
    assert!(fixture.node_manager.calls().is_empty());
    assert_eq!(fixture.row_count(), 0);
}
