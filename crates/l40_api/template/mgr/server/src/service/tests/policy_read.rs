use super::*;
use crate::proto::GetTemplateNetworkPolicyRequest;

fn policy_request(template: &str) -> Request<GetTemplateNetworkPolicyRequest> {
    internal_request(GetTemplateNetworkPolicyRequest {
        template: template.to_owned(),
    })
}

/// The read answers from the template's settings alone: this template has no
/// build to resolve.
#[tokio::test]
async fn a_template_policy_read_answers_from_settings_without_a_build() {
    let conn = crate::db::test_conn();
    crate::db::try_upsert_template_network_policy(
        &conn,
        "policy-only",
        &NetworkPolicyV1::allow_all(),
        7,
        crate::db::PolicyAuthority::Cluster,
    )
    .unwrap();
    let service = TemplateManagerService::new(conn).unwrap();

    let response = service
        .get_template_network_policy(policy_request("policy-only"))
        .await
        .unwrap()
        .into_inner();

    assert_eq!(
        response.network_policy,
        Some(NetworkPolicyProto::from(&NetworkPolicyV1::allow_all()))
    );
    assert_eq!(response.network_policy_generation, 7);
    assert_eq!(
        response.network_policy_authority,
        crate::db::PolicyAuthority::Cluster.as_proto_i32()
    );
}

/// GetTemplate seeds a template's settings when it pulls the build. A read
/// that finds none says so and leaves them unwritten.
#[tokio::test]
async fn a_template_policy_read_without_settings_is_not_found_and_writes_nothing() {
    let service = TemplateManagerService::new(crate::db::test_conn()).unwrap();

    let error = service
        .get_template_network_policy(policy_request("unpulled"))
        .await
        .expect_err("a template without settings has no policy to read");

    assert_eq!(error.code(), tonic::Code::NotFound);
    assert!(
        crate::db::get_template_settings(&service.db.lock().unwrap(), "unpulled")
            .unwrap()
            .is_none()
    );
    let error = service
        .get_template_network_policy(policy_request(" "))
        .await
        .expect_err("a read needs a template name");
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
}

#[tokio::test]
async fn a_template_policy_read_is_refused_to_a_peer_that_cant_observe_templates() {
    let service = TemplateManagerService::new(crate::db::test_conn()).unwrap();
    let mut request = Request::new(GetTemplateNetworkPolicyRequest {
        template: "base".to_owned(),
    });
    request
        .extensions_mut()
        .insert(PeerIdentity::new(65_534, 65_534, None));

    let error = service
        .get_template_network_policy(request)
        .await
        .expect_err("an unlisted peer must not read template policy");

    assert_eq!(error.code(), tonic::Code::PermissionDenied);
}
