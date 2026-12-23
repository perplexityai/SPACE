//! Pool adoption with an expected policy digest: the policy the adoption
//! takes must match it before a donor is claimed.

use super::*;
use crate::service::activation_support::internal_request;
use pplx_space_net_common::{NetworkPolicyV1, network_policy_hash};

fn policy(allowed: &str) -> NetworkPolicyV1 {
    serde_json::from_value(serde_json::json!({
        "version": "v1",
        "egress": {"default_action": "deny", "allow": [{"domain": allowed}]}
    }))
    .unwrap()
}

/// A paused pool donor of template `seed`, owned by Template Manager.
fn insert_pool_donor(conn: &crate::db::Connection) -> String {
    insert_pool_donor_of(conn, "seed")
}

/// A paused donor in pool `seed` whose own template is `template`.
fn insert_pool_donor_of(conn: &crate::db::Connection, template: &str) -> String {
    let id = SandboxId::new();
    crate::db::insert_sandbox(
        conn,
        crate::db::InsertSandboxParams {
            guest_image: Default::default(),
            id: &id.to_string(),
            uuid8: &SandboxRuntimeLabel::from_sandbox_id(id),
            state: SandboxState::Paused.into(),
            template,
            template_hash: Some("sha256:test"),
            user: &TEMPLATE_MANAGER_SANDBOX_OWNER,
            runtime: RuntimeKind::Firecracker.as_str(),
            snapshots_enabled: false,
            rootfs_size_mb: None,
            disk_io_limits: Default::default(),
            pool_template: Some("seed"),
            volume_encryption: false,
            process_env: &BTreeMap::new(),
            auto_lifecycle: &AutoLifecyclePolicy::disabled(),
            network_policy_override: None,
            network_policy_generation: 0,
            network_policy_authority: crate::db::PolicyAuthority::Cluster,
            auto_lifecycle_authority: crate::db::PolicyAuthority::Cluster,
        },
    )
    .unwrap();
    id.to_string()
}

fn adoption(expected_policy_sha256: String) -> AdoptPoolSandboxRequest {
    AdoptPoolSandboxRequest {
        template: "seed".to_string(),
        owner: "user:00000000-0000-0000-0000-000000000020".to_string(),
        auto_lifecycle: Some((&AutoLifecyclePolicy::disabled()).into()),
        auto_lifecycle_authority: crate::db::PolicyAuthority::Cluster.as_proto_i32(),
        content_hash: Some("sha256:test".to_string()),
        network_policy_authority: crate::db::PolicyAuthority::Cluster.as_proto_i32(),
        template_network_policy_authority: crate::db::PolicyAuthority::Cluster.as_proto_i32(),
        expected_policy_sha256,
        ..Default::default()
    }
}

/// A service whose Template Manager serves `default` for `seed`, or none.
fn service(
    conn: crate::db::Connection,
    default: Option<&NetworkPolicyV1>,
) -> SandboxManagerService {
    let Some(default) = default else {
        return SandboxManagerService::for_test(conn);
    };
    let served = pplx_space_template_mgr_client::proto::GetTemplateResponse {
        network_policy: Some(default.into()),
        network_policy_generation: 3,
        network_policy_authority: crate::db::PolicyAuthority::Cluster.as_proto_i32(),
        ..Default::default()
    };
    SandboxManagerService::new_with_options(
        conn,
        crate::service::SandboxManagerServiceOptions {
            template_resolver: Arc::new(crate::template_resolver::fake::FakeTemplateResolver::new(
                move || Ok(tonic::Response::new(served.clone())),
            )),
            ..crate::service::SandboxManagerServiceOptions::for_test()
        },
    )
}

fn donor_is_in_the_pool(service: &SandboxManagerService, id: &str) -> bool {
    let donor = crate::db::get_sandbox(&service.db_conn().unwrap(), id)
        .unwrap()
        .unwrap();
    donor.pool_template.as_deref() == Some("seed") && donor.user == TEMPLATE_MANAGER_SANDBOX_OWNER
}

/// The digest names the override, else the template hint, else the
/// template's default the adoption resolves. A digest of another policy is
/// refused before the claim, and the donor stays in the pool.
#[tokio::test]
async fn a_guarded_adoption_takes_only_the_policy_its_digest_names() {
    let requested = policy("api.example.test");
    let digest = network_policy_hash(&requested);
    let other = network_policy_hash(&policy("other.example.test"));
    let with_override = |digest: &str| AdoptPoolSandboxRequest {
        network_policy: Some((&requested).into()),
        network_policy_generation: 5,
        ..adoption(digest.to_owned())
    };
    let with_hint = |digest: &str| AdoptPoolSandboxRequest {
        template_network_policy: Some((&requested).into()),
        template_network_policy_generation: 3,
        ..adoption(digest.to_owned())
    };
    // (case, request, Template Manager's default, adopted)
    let cases = [
        ("override", with_override(&digest), None, true),
        ("override digest", with_override(&other), None, false),
        ("hint", with_hint(&digest), Some(&requested), true),
        ("hint digest", with_hint(&other), Some(&requested), false),
        ("default", adoption(digest.clone()), Some(&requested), true),
        (
            "default digest",
            adoption(other.clone()),
            Some(&requested),
            false,
        ),
    ];
    for (case, request, default, adopted) in cases {
        let conn = crate::db::test_conn();
        let id = insert_pool_donor(&conn);
        let service = service(conn, default);

        let result = service.adopt_pool_sandbox(internal_request(request)).await;

        if adopted {
            let response = result.unwrap_or_else(|error| panic!("{case}: {error}"));
            assert_eq!(response.into_inner().sandbox_id, id, "{case}");
        } else {
            let error = result.unwrap_err();
            assert_eq!(
                error.code(),
                tonic::Code::FailedPrecondition,
                "{case}: {error}"
            );
            assert!(
                pplx_space_sbx_mgr_client::is_policy_ref_mismatch(&error),
                "{case}: {error}"
            );
            assert!(donor_is_in_the_pool(&service, &id), "{case}");
        }
    }
}

/// An unguarded adoption whose donor has no running gateway takes the
/// template's default when that gateway starts. A guarded one has to check
/// the default before the claim, so it waits for a retry instead.
#[tokio::test]
async fn a_guarded_inheriting_adoption_without_its_default_is_unavailable_before_the_claim() {
    let conn = crate::db::test_conn();
    let id = insert_pool_donor(&conn);
    let service = service(conn, None);

    let error = service
        .adopt_pool_sandbox(internal_request(adoption(network_policy_hash(&policy(
            "api.example.test",
        )))))
        .await
        .unwrap_err();

    assert_eq!(error.code(), tonic::Code::Unavailable, "{error}");
    assert!(
        pplx_space_sbx_mgr_client::is_template_policy_dependency(&error),
        "{error:?}"
    );
    assert!(donor_is_in_the_pool(&service, &id));
}

#[tokio::test]
async fn a_malformed_expected_policy_digest_is_invalid() {
    let conn = crate::db::test_conn();
    let id = insert_pool_donor(&conn);
    let service = service(conn, None);

    let error = service
        .adopt_pool_sandbox(internal_request(adoption("sha256:abc".to_owned())))
        .await
        .unwrap_err();

    assert_eq!(error.code(), tonic::Code::InvalidArgument, "{error}");
    assert!(
        error.message().contains("expected_policy_sha256"),
        "{error}"
    );
    assert!(donor_is_in_the_pool(&service, &id));
}

/// A guarded adoption answers the reference of the policy the adopted
/// sandbox holds, under the donor's ID when it is the sandbox's own; an
/// unguarded one answers none.
#[tokio::test]
async fn a_guarded_adoption_answers_the_reference_the_sandbox_holds() {
    use pplx_space_net_common::{EffectiveNetworkPolicyRef, EffectiveNetworkPolicyRefScope};
    let requested = policy("api.example.test");
    let digest = network_policy_hash(&requested);
    let with_override = |digest: &str| AdoptPoolSandboxRequest {
        network_policy: Some((&requested).into()),
        network_policy_generation: 5,
        ..adoption(digest.to_owned())
    };
    let template_ref = EffectiveNetworkPolicyRef::cluster(
        EffectiveNetworkPolicyRefScope::Template,
        "seed",
        3,
        &digest,
    )
    .unwrap()
    .to_string();
    // (case, request, Template Manager's default, accepted for donor `id`)
    type Case<'a> = (
        &'a str,
        AdoptPoolSandboxRequest,
        Option<&'a NetworkPolicyV1>,
        &'a dyn Fn(&str) -> String,
    );
    let cases: [Case<'_>; 3] = [
        ("override", with_override(&digest), None, &|id| {
            EffectiveNetworkPolicyRef::cluster(
                EffectiveNetworkPolicyRefScope::Sandbox,
                id,
                5,
                &digest,
            )
            .unwrap()
            .to_string()
        }),
        (
            "default",
            adoption(digest.clone()),
            Some(&requested),
            &|_| template_ref.clone(),
        ),
        ("unguarded", with_override(""), None, &|_| String::new()),
    ];
    for (case, request, default, accepted) in cases {
        let conn = crate::db::test_conn();
        let id = insert_pool_donor(&conn);
        let service = service(conn, default);

        let response = service
            .adopt_pool_sandbox(internal_request(request))
            .await
            .unwrap_or_else(|error| panic!("{case}: {error}"))
            .into_inner();

        assert_eq!(response.sandbox_id, id, "{case}");
        assert_eq!(response.accepted_policy_ref, accepted(&id), "{case}");
    }
}

/// A guarded adoption without a hint checks the template's default before it
/// looks at any donor, so a mismatch is answered ahead of donor admission,
/// even from an empty pool.
#[tokio::test]
async fn a_guarded_inheriting_adoption_checks_the_default_before_any_donor() {
    let served = policy("api.example.test");
    let service = service(crate::db::test_conn(), Some(&served));

    let error = service
        .adopt_pool_sandbox(internal_request(adoption(network_policy_hash(&policy(
            "other.example.test",
        )))))
        .await
        .unwrap_err();

    assert!(
        pplx_space_sbx_mgr_client::is_policy_ref_mismatch(&error),
        "{error}"
    );
}

/// A guarded adoption that inherits takes only a donor of its own template:
/// the reference it answers names the template whose default it checked. A
/// donor of another template in the same pool stays there.
#[tokio::test]
async fn a_guarded_inheriting_adoption_skips_a_donor_of_another_template() {
    let requested = policy("api.example.test");
    let digest = network_policy_hash(&requested);
    let with_hint = AdoptPoolSandboxRequest {
        template_network_policy: Some((&requested).into()),
        template_network_policy_generation: 3,
        ..adoption(digest.clone())
    };
    for (case, request) in [("hint", with_hint), ("default", adoption(digest))] {
        let conn = crate::db::test_conn();
        let id = insert_pool_donor_of(&conn, "other");
        let service = service(conn, Some(&requested));

        let error = service
            .adopt_pool_sandbox(internal_request(request))
            .await
            .unwrap_err();

        assert_eq!(
            error.code(),
            tonic::Code::ResourceExhausted,
            "{case}: {error}"
        );
        let donor = crate::db::get_sandbox(&service.db_conn().unwrap(), &id)
            .unwrap()
            .unwrap();
        assert_eq!(donor.pool_template.as_deref(), Some("seed"), "{case}");
        assert_eq!(donor.user, TEMPLATE_MANAGER_SANDBOX_OWNER, "{case}");
    }
}

/// A template default whose policy doesn't match its own reference is
/// answered as that mismatch, with its markers, as a guarded Create answers
/// it, and the donor stays in the pool.
#[tokio::test]
async fn a_guarded_inheriting_adoption_answers_a_default_mismatch_with_its_markers() {
    use pplx_space_net_common::{EffectiveNetworkPolicyRef, EffectiveNetworkPolicyRefScope};
    let requested = policy("api.example.test");
    let conn = crate::db::test_conn();
    let id = insert_pool_donor(&conn);
    let served = pplx_space_template_mgr_client::proto::GetTemplateResponse {
        network_policy: Some((&requested).into()),
        network_policy_generation: 3,
        network_policy_authority: crate::db::PolicyAuthority::Cluster.as_proto_i32(),
        network_policy_ref: EffectiveNetworkPolicyRef::cluster(
            EffectiveNetworkPolicyRefScope::Template,
            "seed",
            3,
            network_policy_hash(&policy("other.example.test")),
        )
        .unwrap()
        .to_string(),
        ..Default::default()
    };
    let service = SandboxManagerService::new_with_options(
        conn,
        crate::service::SandboxManagerServiceOptions {
            template_resolver: Arc::new(crate::template_resolver::fake::FakeTemplateResolver::new(
                move || Ok(tonic::Response::new(served.clone())),
            )),
            ..crate::service::SandboxManagerServiceOptions::for_test()
        },
    );

    let error = service
        .adopt_pool_sandbox(internal_request(adoption(network_policy_hash(&requested))))
        .await
        .unwrap_err();

    assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error:?}");
    assert!(
        pplx_space_sbx_mgr_client::is_policy_ref_mismatch(&error)
            && pplx_space_sbx_mgr_client::is_template_policy_dependency(&error),
        "{error:?}"
    );
    assert!(donor_is_in_the_pool(&service, &id));
}
