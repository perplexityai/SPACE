use super::*;
use crate::proto::GetTemplateNetworkPolicyRequest;
use pplx_space_net_common::{
    EffectiveNetworkPolicyRef, EffectiveNetworkPolicyRefScope, network_policy_hash,
};

fn template_reference(template: &str, policy: &NetworkPolicyV1, generation: u64) -> String {
    EffectiveNetworkPolicyRef::cluster(
        EffectiveNetworkPolicyRefScope::Template,
        template,
        generation,
        network_policy_hash(policy),
    )
    .unwrap()
    .to_string()
}

async fn read_reference(service: &TemplateManagerService, template: &str) -> String {
    service
        .get_template_network_policy(internal_request(GetTemplateNetworkPolicyRequest {
            template: template.to_owned(),
        }))
        .await
        .unwrap()
        .into_inner()
        .network_policy_ref
}

fn settings_update(
    template: &str,
    policy: &NetworkPolicyV1,
    generation: u64,
    expected_policy_ref: String,
) -> Request<UpdateTemplateSettingsRequest> {
    internal_request(UpdateTemplateSettingsRequest {
        template: template.to_owned(),
        default_auto_lifecycle: None,
        network_policy: Some(NetworkPolicyProto::from(policy)),
        network_policy_generation: generation,
        network_policy_authority: crate::db::PolicyAuthority::Cluster.as_proto_i32(),
        auto_lifecycle_authority: crate::db::PolicyAuthority::Cluster.as_proto_i32(),
        default_guest_config_json: None,
        expected_policy_ref,
    })
}

fn stored_default(service: &TemplateManagerService, template: &str) -> (NetworkPolicyV1, u64) {
    let settings = crate::db::get_template_settings(&service.db.lock().unwrap(), template)
        .unwrap()
        .expect("the template has settings");
    (
        settings.default_network_policy,
        settings.default_network_policy_generation,
    )
}

fn queued_notifications(service: &TemplateManagerService) -> usize {
    crate::db::list_template_network_policy_notifications(&service.db.lock().unwrap(), 100)
        .unwrap()
        .len()
}

/// A template default's read names it the way Sandbox Manager and the
/// internal API do: the template, its generation under cluster authority, and
/// the digest of the stored policy. A cluster default at generation 0 has
/// none to name.
#[tokio::test]
async fn a_template_policy_read_names_the_defaults_reference() {
    let conn = crate::db::test_conn();
    let policy = NetworkPolicyV1::allow_all();
    for (template, generation, authority) in [
        ("cluster", 3, crate::db::PolicyAuthority::Cluster),
        ("local", 0, crate::db::PolicyAuthority::Local),
        ("seeded", 0, crate::db::PolicyAuthority::Cluster),
    ] {
        crate::db::try_upsert_template_network_policy(
            &conn, template, &policy, generation, authority,
        )
        .unwrap();
    }
    let service = TemplateManagerService::new(conn).unwrap();

    assert_eq!(
        read_reference(&service, "cluster").await,
        template_reference("cluster", &policy, 3)
    );
    assert_eq!(
        read_reference(&service, "local").await,
        EffectiveNetworkPolicyRef::local(
            EffectiveNetworkPolicyRefScope::Template,
            "local",
            network_policy_hash(&policy),
        )
        .unwrap()
        .to_string()
    );
    assert_eq!(read_reference(&service, "seeded").await, "");
}

/// A guarded update is checked against its expected reference before it
/// writes: one naming another digest, template, generation, scope or
/// authority is refused with the reference-mismatch marker and leaves the
/// stored defaults, including an auto-lifecycle change sent with it, and the
/// notification outbox as they were. One that matches is written, and the
/// answer names the stored default's reference.
#[tokio::test]
async fn a_guarded_template_update_must_match_its_expected_reference() {
    let conn = crate::db::test_conn();
    crate::db::try_upsert_template_network_policy(
        &conn,
        "seed",
        &NetworkPolicyV1::deny_all(),
        1,
        crate::db::PolicyAuthority::Cluster,
    )
    .unwrap();
    let service = TemplateManagerService::new(conn).unwrap();
    let policy = NetworkPolicyV1::allow_all();
    let lifecycle = AutoLifecyclePolicy {
        wake: pplx_space_auto_lifecycle::AutoLifecycleWakePolicy {
            on: vec![pplx_space_auto_lifecycle::AutoLifecycleWakeSource::Access],
        },
        ..AutoLifecyclePolicy::disabled()
    };
    let stored_lifecycle = || {
        crate::db::get_template_settings(&service.db.lock().unwrap(), "seed")
            .unwrap()
            .expect("the template has settings")
            .default_auto_lifecycle
    };
    let lifecycle_before = stored_lifecycle();
    assert_ne!(lifecycle_before, lifecycle);
    let queued = queued_notifications(&service);
    let guarded = |expected_policy_ref: String| {
        let mut request = settings_update("seed", &policy, 2, expected_policy_ref);
        request.get_mut().default_auto_lifecycle = Some(common_policy_to_proto(&lifecycle));
        request
    };
    let digest = network_policy_hash(&policy);

    for (case, expected) in [
        (
            "digest",
            template_reference("seed", &NetworkPolicyV1::deny_all(), 2),
        ),
        ("template", template_reference("other", &policy, 2)),
        ("generation", template_reference("seed", &policy, 3)),
        (
            "scope",
            EffectiveNetworkPolicyRef::cluster(
                EffectiveNetworkPolicyRefScope::Sandbox,
                "seed",
                2,
                digest.clone(),
            )
            .unwrap()
            .to_string(),
        ),
        (
            "authority",
            EffectiveNetworkPolicyRef::local(
                EffectiveNetworkPolicyRefScope::Template,
                "seed",
                digest,
            )
            .unwrap()
            .to_string(),
        ),
    ] {
        let error = service
            .update_template_settings(guarded(expected))
            .await
            .expect_err(case);
        assert_eq!(
            error.code(),
            tonic::Code::FailedPrecondition,
            "{case}: {error}"
        );
        assert!(
            pplx_space_sbx_mgr_client::is_policy_ref_mismatch(&error),
            "{case}: {error}"
        );
        assert_eq!(
            stored_default(&service, "seed"),
            (NetworkPolicyV1::deny_all(), 1),
            "{case}"
        );
        assert_eq!(stored_lifecycle(), lifecycle_before, "{case}");
        assert_eq!(queued_notifications(&service), queued, "{case}");
    }

    let expected = template_reference("seed", &policy, 2);
    let response = service
        .update_template_settings(guarded(expected.clone()))
        .await
        .expect("the policy produces the expected reference")
        .into_inner();
    assert_eq!(
        response.network_policy_apply_decision,
        NetworkPolicyApplyDecision::Apply as i32
    );
    assert_eq!(response.network_policy_ref, expected);
    assert_eq!(stored_default(&service, "seed"), (policy.clone(), 2));
    assert_eq!(stored_lifecycle(), lifecycle);
}

/// An expected reference that doesn't parse, or one sent without a network
/// policy to check it against, is refused as an invalid argument.
#[tokio::test]
async fn a_template_update_with_an_unusable_expected_reference_is_invalid() {
    let service = TemplateManagerService::new(crate::db::test_conn()).unwrap();
    let mut malformed = settings_update(
        "seed",
        &NetworkPolicyV1::allow_all(),
        1,
        "not-a-reference".to_owned(),
    );
    let mut without_policy = settings_update(
        "seed",
        &NetworkPolicyV1::allow_all(),
        1,
        template_reference("seed", &NetworkPolicyV1::allow_all(), 1),
    );
    without_policy.get_mut().network_policy = None;
    without_policy.get_mut().default_auto_lifecycle =
        Some(common_policy_to_proto(&AutoLifecyclePolicy::disabled()));

    for request in [&mut malformed, &mut without_policy] {
        let request = std::mem::replace(
            request,
            settings_update("seed", &NetworkPolicyV1::allow_all(), 1, String::new()),
        );
        let error = service
            .update_template_settings(request)
            .await
            .expect_err("the expected reference can't be checked");
        assert_eq!(error.code(), tonic::Code::InvalidArgument, "{error}");
    }
    assert!(
        crate::db::get_template_settings(&service.db.lock().unwrap(), "seed")
            .unwrap()
            .is_none()
    );
}

/// Template Manager stores a generation no larger than `i64::MAX`, so a
/// guarded update above it is refused as invalid rather than checked
/// against one reference and acknowledged with another, and nothing is
/// written.
#[tokio::test]
async fn a_guarded_template_update_above_the_stored_generation_range_is_invalid() {
    let service = TemplateManagerService::new(crate::db::test_conn()).unwrap();
    let policy = NetworkPolicyV1::allow_all();
    let generation = u64::MAX;

    let error = service
        .update_template_settings(settings_update(
            "seed",
            &policy,
            generation,
            template_reference("seed", &policy, generation),
        ))
        .await
        .expect_err("the generation can't be stored as checked");

    assert_eq!(error.code(), tonic::Code::InvalidArgument, "{error}");
    assert!(
        crate::db::get_template_settings(&service.db.lock().unwrap(), "seed")
            .unwrap()
            .is_none()
    );
    assert_eq!(queued_notifications(&service), 0);
}

/// The answer names the default stored after the call, whatever the
/// decision: an update older than the stored default is skipped and answers
/// the stored default's reference, not the request's.
#[tokio::test]
async fn a_template_update_answers_the_stored_defaults_reference() {
    let conn = crate::db::test_conn();
    crate::db::try_upsert_template_network_policy(
        &conn,
        "seed",
        &NetworkPolicyV1::deny_all(),
        5,
        crate::db::PolicyAuthority::Cluster,
    )
    .unwrap();
    let service = TemplateManagerService::new(conn).unwrap();

    let response = service
        .update_template_settings(settings_update(
            "seed",
            &NetworkPolicyV1::allow_all(),
            4,
            String::new(),
        ))
        .await
        .unwrap()
        .into_inner();

    assert_eq!(
        response.network_policy_apply_decision,
        NetworkPolicyApplyDecision::Skip as i32
    );
    assert_eq!(
        response.network_policy_ref,
        template_reference("seed", &NetworkPolicyV1::deny_all(), 5)
    );
}

/// The notification Template Manager sends Sandbox Manager for a stored
/// default names that default's reference.
#[tokio::test]
async fn the_template_policy_notification_names_the_defaults_reference() {
    let service = TemplateManagerService::new(crate::db::test_conn()).unwrap();
    let policy = NetworkPolicyV1::allow_all();
    service
        .update_template_settings(settings_update("seed", &policy, 4, String::new()))
        .await
        .unwrap();
    let rows =
        crate::db::list_template_network_policy_notifications(&service.db.lock().unwrap(), 100)
            .unwrap();
    let [row] = rows.as_slice() else {
        panic!("one notification is queued: {}", rows.len());
    };

    let request = template_network_policy_notification(row);

    assert_eq!(request.template, "seed");
    assert_eq!(request.generation, 4);
    assert_eq!(request.policy_ref, template_reference("seed", &policy, 4));
}

/// A guarded settings update acknowledges the reference it stored even when
/// another settings column of the template doesn't read: the
/// acknowledgement reads only the policy columns.
#[tokio::test]
async fn a_guarded_settings_update_acknowledges_past_an_unreadable_lifecycle_default() {
    let conn = crate::db::test_conn();
    crate::db::try_upsert_template_network_policy(
        &conn,
        "seed",
        &NetworkPolicyV1::deny_all(),
        1,
        crate::db::PolicyAuthority::Cluster,
    )
    .unwrap();
    let svc = TemplateManagerService::new(conn).unwrap();
    svc.db
        .lock()
        .unwrap()
        .raw()
        .execute(
            "UPDATE template_settings SET default_auto_lifecycle_json = 'true' WHERE template = 'seed'",
            [],
        )
        .unwrap();
    assert!(crate::db::get_template_settings(&svc.db.lock().unwrap(), "seed").is_err());
    let policy = NetworkPolicyV1::allow_all();
    let reference = template_reference("seed", &policy, 2);

    let response = svc
        .update_template_settings(settings_update("seed", &policy, 2, reference.clone()))
        .await
        .unwrap()
        .into_inner();

    assert_eq!(
        response.network_policy_apply_decision,
        NetworkPolicyApplyDecision::Apply as i32
    );
    assert_eq!(response.network_policy_ref, reference);
}
