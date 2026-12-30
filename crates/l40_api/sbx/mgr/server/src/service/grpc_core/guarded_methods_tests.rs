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

/// Without a reference GuardedCreate is refused before the template lookup
/// or any node-manager call.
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
}

/// Only root and the local operator role may send GuardedCreate; the
/// services that send Create are refused before the template lookup or any
/// node-manager call.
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
}

/// An `Unimplemented` from the Create handler (here, a runtime with no
/// lifecycle adapter) reaches a GuardedCreate caller as `FailedPrecondition`
/// with the same message, so `Unimplemented` only ever means the method isn't
/// served.
#[tokio::test]
async fn guarded_create_answers_a_handler_unimplemented_as_failed_precondition() {
    if !enter_isolated_test_process() {
        return;
    }
    let request = || CreateRequest {
        runtime: pplx_space_execution_spec::RuntimeKind::Gvisor
            .alias()
            .to_owned(),
        ..override_request(&SandboxId::new().to_string(), "api.example.test")
    };
    let (_build, plain) = fixture();
    let create = plain
        .service
        .create(root_request(request()))
        .await
        .expect_err("no adapter runs a gVisor sandbox");
    assert_eq!(create.code(), tonic::Code::Unimplemented, "{create}");

    let (_build, guarded) = fixture();
    let error = guarded_create(&guarded, root_request(request())).await;

    assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
    assert_eq!(error.message(), create.message());
}

#[test]
fn guarded_handler_status_turns_only_unimplemented_into_failed_precondition() {
    let mut metadata = tonic::metadata::MetadataMap::new();
    metadata.insert("x-test-marker", "kept".parse().unwrap());
    let handler = Status::with_details_and_metadata(
        tonic::Code::Unimplemented,
        "net-gateway does not implement route identity synchronization",
        bytes::Bytes::from_static(b"details"),
        metadata,
    );

    let answer = guarded_handler_status(handler);

    assert_eq!(answer.code(), tonic::Code::FailedPrecondition);
    assert_eq!(
        answer.message(),
        "net-gateway does not implement route identity synchronization"
    );
    assert_eq!(answer.details(), b"details");
    assert_eq!(answer.metadata().get("x-test-marker").unwrap(), "kept");
    for code in [
        tonic::Code::InvalidArgument,
        tonic::Code::FailedPrecondition,
        tonic::Code::PermissionDenied,
        tonic::Code::Unavailable,
        tonic::Code::Internal,
    ] {
        let answer = guarded_handler_status(Status::new(code, "unchanged"));
        assert_eq!((answer.code(), answer.message()), (code, "unchanged"));
    }
}

/// The local operator role may send both methods: an empty reference from
/// an operator gets the methods' own `InvalidArgument`, while a local account
/// outside the allow list is refused first.
#[tokio::test]
async fn guarded_methods_admit_the_operator_role() {
    const OPERATOR_UID: u32 = 16_101;
    const OBSERVER_UID: u32 = 16_102;
    let mut service = SandboxManagerService::for_test(crate::db::test_conn());
    service.peer_authorizer = pplx_space_uds_peer_auth::UdsPeerAuthorizer::new(
        "guarded-methods-operator-test",
        [
            pplx_space_uds_peer_auth::UdsPeerAccount::role_with_fallback_uid(
                "guarded-methods-operator",
                pplx_space_uds_peer_auth::LocalRole::Operator,
                OPERATOR_UID,
            ),
            pplx_space_uds_peer_auth::UdsPeerAccount::role_with_fallback_uid(
                "guarded-methods-observer",
                pplx_space_uds_peer_auth::LocalRole::Observer,
                OBSERVER_UID,
            ),
        ],
    );
    fn from<T>(message: T, uid: u32) -> Request<T> {
        let mut request = Request::new(message);
        request
            .extensions_mut()
            .insert(PeerIdentity::new(uid, uid, None));
        request
    }
    for (uid, code) in [
        (OPERATOR_UID, tonic::Code::InvalidArgument),
        (OBSERVER_UID, tonic::Code::PermissionDenied),
    ] {
        let create = service
            .guarded_create(from(
                CreateRequest {
                    expected_policy_ref: String::new(),
                    ..create_request()
                },
                uid,
            ))
            .await
            .expect_err("empty reference");
        assert_eq!(create.code(), code, "GuardedCreate as {uid}: {create}");
        let start = service
            .guarded_start(from(
                StartRequest {
                    sandbox_id: SandboxId::new().to_string(),
                    expected_policy_ref: String::new(),
                    ..Default::default()
                },
                uid,
            ))
            .await
            .expect_err("empty reference");
        assert_eq!(start.code(), code, "GuardedStart as {uid}: {start}");
        if code == tonic::Code::InvalidArgument {
            for error in [&create, &start] {
                assert!(
                    error.message().contains("requires expected_policy_ref"),
                    "{error}"
                );
            }
        }
    }
    assert_eq!(service.active_state_transition_count(), 0);
}
