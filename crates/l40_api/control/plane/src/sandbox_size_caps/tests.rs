use pplx_space_accounts::OrgId;
use pplx_space_public_api::SandboxResources;
use uuid::Uuid;

use super::{CreateSizePolicy, CreateSizeRefusal, SandboxSizeCaps, SandboxSizeCapsConfigError};
use crate::sandbox_sizes::{SandboxSizeCatalog, SandboxSizeError};

const CAPPED_ORG: Uuid = Uuid::from_u128(1);
const OTHER_ORG: Uuid = Uuid::from_u128(2);

fn catalog() -> SandboxSizeCatalog {
    SandboxSizeCatalog::from_value(&serde_json::json!({
        "tier-a": { "vcpu": 1, "memory_mib": 1024, "aliases": ["a"] },
        "tier-b": { "vcpu": 2, "memory_mib": 2048, "aliases": ["b"] },
        "tier-c": { "vcpu": 4, "memory_mib": 4096, "aliases": ["c"] },
    }))
}

fn policy(caps: &str, org: Uuid) -> CreateSizePolicy {
    let caps = SandboxSizeCaps::parse(Some(caps)).expect("caps parse");
    CreateSizePolicy {
        catalog: catalog(),
        tenant_cap: caps.rule_for(OrgId::from_uuid(org)).cloned(),
    }
}

fn resources(vcpu: Option<u32>, memory_mib: Option<u32>) -> SandboxResources {
    SandboxResources {
        vcpu,
        memory_mib,
        disk_mib: None,
    }
}

fn is_cap_refusal(
    result: Result<Option<&crate::sandbox_sizes::SandboxSize>, CreateSizeRefusal>,
) -> bool {
    matches!(result, Err(CreateSizeRefusal::Cap(_)))
}

#[test]
fn unset_or_empty_caps_leave_every_tenant_unrestricted() {
    for raw in [None, Some(""), Some("  "), Some("{}")] {
        let caps = SandboxSizeCaps::parse(raw).expect("parses");
        assert!(
            caps.rule_for(OrgId::from_uuid(CAPPED_ORG)).is_none(),
            "{raw:?}"
        );
    }
    let unrestricted = CreateSizePolicy {
        catalog: catalog(),
        tenant_cap: None,
    };
    assert_eq!(
        unrestricted
            .admit(Some("c"), None)
            .expect("admitted")
            .map(|size| size.name.as_str()),
        Some("tier-c")
    );
    unrestricted
        .admit(None, Some(&resources(Some(64), Some(262_144))))
        .expect("admitted");
}

#[test]
fn max_size_admits_sizes_within_it_and_refuses_larger_named_and_raw_shapes() {
    let policy = policy(r#"{"default": {"max_size": "B"}}"#, CAPPED_ORG);

    for within in ["a", "tier-b", "b"] {
        policy
            .admit(Some(within), None)
            .unwrap_or_else(|refusal| panic!("{within}: {refusal}"));
    }
    policy
        .admit(None, Some(&resources(Some(2), Some(2048))))
        .expect("admitted");
    // A dimension left to the template is not compared.
    policy
        .admit(None, Some(&resources(Some(2), None)))
        .expect("admitted");

    let refused = policy
        .admit(Some("C"), None)
        .expect_err("above the maximum");
    assert_eq!(
        refused.to_string(),
        "size tier-c is above this tenant's maximum size tier-b"
    );
    // Either dimension over the bound refuses, so raw resources can't step
    // around the cap a named size is held to.
    assert!(is_cap_refusal(
        policy.admit(None, Some(&resources(Some(4), Some(1024))))
    ));
    assert!(is_cap_refusal(
        policy.admit(None, Some(&resources(Some(1), Some(4096))))
    ));
}

#[test]
fn allowed_sizes_admit_listed_sizes_and_only_their_exact_raw_shapes() {
    let policy = policy(
        r#"{"default": {"allowed_sizes": ["a", "tier-c"]}}"#,
        CAPPED_ORG,
    );

    policy.admit(Some("tier-a"), None).expect("admitted");
    policy.admit(Some("C"), None).expect("admitted");
    policy
        .admit(None, Some(&resources(Some(4), Some(4096))))
        .expect("admitted");

    let refused = policy.admit(Some("b"), None).expect_err("not listed");
    assert_eq!(
        refused.to_string(),
        "size tier-b is not in this tenant's allowed sizes: a, tier-c"
    );
    assert!(is_cap_refusal(
        policy.admit(None, Some(&resources(Some(2), Some(2048))))
    ));
    assert!(is_cap_refusal(
        policy.admit(None, Some(&resources(Some(2), None)))
    ));
}

#[test]
fn a_create_left_to_its_template_is_not_checked() {
    let policy = policy(r#"{"default": {"allowed_sizes": ["a"]}}"#, CAPPED_ORG);
    policy.admit(None, None).expect("admitted");
    policy
        .admit(None, Some(&resources(None, None)))
        .expect("admitted");
}

#[test]
fn a_maximum_the_catalog_does_not_offer_refuses_rather_than_admits() {
    let policy = policy(r#"{"default": {"max_size": "tier-d"}}"#, CAPPED_ORG);
    assert!(is_cap_refusal(policy.admit(Some("a"), None)));
    assert!(is_cap_refusal(
        policy.admit(None, Some(&resources(Some(1), Some(1024))))
    ));
}

#[test]
fn an_unknown_size_is_a_size_error_not_a_cap_refusal() {
    let policy = policy(r#"{"default": {"max_size": "b"}}"#, CAPPED_ORG);
    assert_eq!(
        policy.admit(Some("d"), None).expect_err("not offered"),
        CreateSizeRefusal::Size(SandboxSizeError::NotOffered("d".to_owned()))
    );
}

#[test]
fn an_org_rule_replaces_the_default_and_an_empty_one_opts_out() {
    let raw = format!(
        r#"{{"default": {{"max_size": "a"}},
            "orgs": {{"{CAPPED_ORG}": {{"max_size": "c"}}, "{OTHER_ORG}": {{}}}}}}"#
    );
    policy(&raw, CAPPED_ORG)
        .admit(Some("c"), None)
        .expect("admitted");
    policy(&raw, OTHER_ORG)
        .admit(Some("c"), None)
        .expect("admitted");
    assert!(is_cap_refusal(
        policy(&raw, Uuid::from_u128(3)).admit(Some("b"), None)
    ));
}

#[test]
fn malformed_caps_fail_to_parse() {
    let duplicate = format!(
        r#"{{"orgs": {{"{CAPPED_ORG}": {{"max_size": "a"}}, "{CAPPED_ORG}": {{"max_size": "c"}}}}}}"#
    );
    for raw in [
        "not json",
        r#"{"default": {"max": "b"}}"#,
        r#"{"orgs": {"not-a-uuid": {"max_size": "b"}}}"#,
        &duplicate,
    ] {
        assert!(
            matches!(
                SandboxSizeCaps::parse(Some(raw)),
                Err(SandboxSizeCapsConfigError::Invalid(_))
            ),
            "{raw}"
        );
    }
    assert!(matches!(
        SandboxSizeCaps::parse(Some(r#"{"default": {"allowed_sizes": []}}"#)),
        Err(SandboxSizeCapsConfigError::EmptyAllowedSizes(_))
    ));
}
