//! Template default writes under cluster authority without an expected
//! policy reference while guarded cluster policy writes are required.

use super::*;
use pplx_space_net_common::{
    EffectiveNetworkPolicyRef, EffectiveNetworkPolicyRefScope, network_policy_hash,
};

fn requiring() -> TemplateManagerService {
    let mut service = TemplateManagerService::new(crate::db::test_conn()).unwrap();
    service.requires_guarded_cluster_policy_writes = true;
    service
}

fn is_required(error: &Status) -> bool {
    pplx_space_sbx_mgr_client::is_guarded_policy_write_required(error)
}

fn update(
    network_policy: Option<&NetworkPolicyV1>,
    authority: crate::db::PolicyAuthority,
    expected_policy_ref: String,
) -> UpdateTemplateSettingsRequest {
    UpdateTemplateSettingsRequest {
        template: "seed".to_owned(),
        default_auto_lifecycle: network_policy
            .is_none()
            .then(|| sbx_proto::AutoLifecyclePolicy {
                wake: None,
                condition_sets: Vec::new(),
                stages: Vec::new(),
            }),
        network_policy: network_policy.map(NetworkPolicyProto::from),
        network_policy_generation: 1,
        network_policy_authority: authority.as_proto_i32(),
        auto_lifecycle_authority: crate::db::PolicyAuthority::Cluster.as_proto_i32(),
        default_guest_config_json: None,
        expected_policy_ref,
    }
}

/// A cluster default without a reference is refused and nothing is stored.
/// The same update with a reference, a local default, and an update of the
/// auto-lifecycle default alone are stored; with the setting off the
/// unguarded cluster default is stored too.
#[tokio::test]
async fn an_unguarded_cluster_template_default_is_refused() {
    use crate::db::PolicyAuthority::{Cluster, Local};
    let policy = NetworkPolicyV1::allow_all();
    let service = requiring();

    let error = service
        .update_template_settings(internal_request(update(
            Some(&policy),
            Cluster,
            String::new(),
        )))
        .await
        .expect_err("an unguarded cluster default");
    assert!(is_required(&error), "{error:?}");
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert!(
        crate::db::get_template_settings(&service.db.lock().unwrap(), "seed")
            .unwrap()
            .is_none()
    );

    let reference = EffectiveNetworkPolicyRef::cluster(
        EffectiveNetworkPolicyRefScope::Template,
        "seed",
        1,
        network_policy_hash(&policy),
    )
    .unwrap()
    .to_string();
    for (case, request) in [
        ("guarded", update(Some(&policy), Cluster, reference)),
        ("local", update(Some(&policy), Local, String::new())),
        ("auto-lifecycle only", update(None, Cluster, String::new())),
    ] {
        let service = requiring();
        service
            .update_template_settings(internal_request(request))
            .await
            .unwrap_or_else(|error| panic!("{case}: {error:?}"));
    }

    TemplateManagerService::new(crate::db::test_conn())
        .unwrap()
        .update_template_settings(internal_request(update(
            Some(&policy),
            Cluster,
            String::new(),
        )))
        .await
        .expect("the setting is off");
}

/// RegisterTemplate seeds a requested policy as the template's cluster
/// default and carries no reference, so a request with a policy is refused
/// before anything is read; one without a policy isn't.
#[tokio::test]
async fn a_register_template_with_a_policy_is_refused() {
    let register = |network_policy: Option<NetworkPolicyProto>| {
        internal_request(crate::proto::RegisterTemplateRequest {
            template: Some(crate::proto::TemplateRef {
                name: "seed".into(),
                ..Default::default()
            }),
            staging_dir: Some("build.importing.missing".into()),
            network_policy,
        })
    };
    let policy = Some(NetworkPolicyProto::from(&NetworkPolicyV1::deny_all()));

    let error = requiring()
        .register_template(register(policy.clone()))
        .await
        .expect_err("a policy without a reference");
    assert!(is_required(&error), "{error:?}");

    // Past the check a registration reads its staging directory, so these
    // run against their own template roots, kept until the calls finish.
    let root = tempfile::tempdir().unwrap();
    let mut service =
        TemplateManagerService::new_with_template_root(crate::db::test_conn(), root.path())
            .unwrap();
    service.requires_guarded_cluster_policy_writes = true;
    let error = service
        .register_template(register(None))
        .await
        .expect_err("the staging directory is missing");
    assert_staging_missing("no policy", &error);
    let off_root = tempfile::tempdir().unwrap();
    let error =
        TemplateManagerService::new_with_template_root(crate::db::test_conn(), off_root.path())
            .unwrap()
            .register_template(register(policy))
            .await
            .expect_err("the staging directory is missing");
    assert_staging_missing("setting off", &error);
}

/// The next step past the check: the staging directory isn't there.
fn assert_staging_missing(case: &str, error: &tonic::Status) {
    assert!(!is_required(error), "{case}: {error:?}");
    assert_eq!(error.code(), tonic::Code::NotFound, "{case}: {error:?}");
    assert_eq!(
        error.message(),
        "build staging dir for template 'seed' not found on disk",
        "{case}"
    );
}
