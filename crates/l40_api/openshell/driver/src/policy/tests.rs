use pplx_space_openshell_protocol::openshell::sandbox::v1::{
    CedarPolicy, FilesystemPolicy, L7Rule, NetworkBinary,
};

use super::*;

fn endpoint(host: &str, port: u32) -> NetworkEndpoint {
    NetworkEndpoint {
        host: host.to_owned(),
        port,
        protocol: "tcp".to_owned(),
        ..Default::default()
    }
}

fn with_rule(key: &str, endpoints: Vec<NetworkEndpoint>) -> SandboxPolicy {
    let mut policy = SandboxPolicy {
        version: 1,
        ..Default::default()
    };
    policy.network_policies.insert(
        key.to_owned(),
        NetworkPolicyRule {
            name: key.to_owned(),
            endpoints,
            binaries: Vec::new(),
        },
    );
    policy
}

fn json(translation: &Translation) -> serde_json::Value {
    serde_json::to_value(&translation.policy).unwrap()
}

#[test]
fn no_policy_and_an_empty_policy_deny_all_egress() {
    let empty = SandboxPolicy {
        version: 1,
        ..Default::default()
    };
    for policy in [None, Some(&empty)] {
        let translation = translate(policy).unwrap();
        assert_eq!(translation.policy, NetworkPolicyV1::deny_all());
        assert!(translation.notes.is_empty(), "{:?}", translation.notes);
    }
}

#[test]
fn a_domain_allow_also_allows_the_guest_resolvers() {
    let translation = translate(Some(&with_rule(
        "github",
        vec![endpoint("api.github.com", 443)],
    )))
    .unwrap();

    assert_eq!(
        json(&translation)["egress"],
        serde_json::json!({
            "default_action": "deny",
            "allow": [{"ip": "8.8.8.8"}, {"ip": "1.1.1.1"}, {"domain": "api.github.com"}],
            "deny": [],
        })
    );
    assert!(
        translation
            .notes
            .iter()
            .any(|note| note.contains("all ports"))
    );
    assert!(translation.notes.iter().any(|note| note.contains("DNS")));
}

#[test]
fn ips_and_wildcards_translate_to_their_own_destinations() {
    let translation = translate(Some(&with_rule(
        "mixed",
        vec![endpoint("10.0.0.7", 22), endpoint("*.example.com", 443)],
    )))
    .unwrap();

    let allow = &json(&translation)["egress"]["allow"];
    assert_eq!(
        allow,
        &serde_json::json!([
            {"ip": "8.8.8.8"},
            {"ip": "1.1.1.1"},
            {"ip": "10.0.0.7"},
            {"wildcard_domain": "*.example.com"},
        ])
    );
}

#[test]
fn an_ip_only_policy_needs_no_resolvers() {
    let translation = translate(Some(&with_rule("ip", vec![endpoint("10.0.0.7", 22)]))).unwrap();

    assert_eq!(
        json(&translation)["egress"]["allow"],
        serde_json::json!([{"ip": "10.0.0.7"}])
    );
}

#[test]
fn binaries_are_ignored_with_a_note() {
    let mut policy = with_rule("github", vec![endpoint("api.github.com", 443)]);
    policy.network_policies.get_mut("github").unwrap().binaries = vec![NetworkBinary {
        path: "/usr/bin/curl".to_owned(),
    }];

    let translation = translate(Some(&policy)).unwrap();

    assert!(
        translation
            .notes
            .iter()
            .any(|note| note.contains("binaries ignored"))
    );
}

#[test]
fn filesystem_settings_are_noted_not_applied() {
    let mut policy = with_rule("github", vec![endpoint("api.github.com", 443)]);
    policy.filesystem = Some(FilesystemPolicy::default());

    let translation = translate(Some(&policy)).unwrap();

    assert!(
        translation
            .notes
            .iter()
            .any(|note| note.starts_with("filesystem"))
    );
}

#[test]
fn l7_and_unsupported_sections_are_refused_not_widened() {
    let mut rest = endpoint("api.github.com", 443);
    rest.protocol = "rest".to_owned();
    let mut rules = endpoint("api.github.com", 443);
    rules.rules = vec![L7Rule::default()];
    let mut audit = endpoint("api.github.com", 443);
    audit.set_enforcement(NetworkEnforcementMode::Audit);
    let cedar = SandboxPolicy {
        cedar_policy: Some(CedarPolicy {
            source: "permit(principal, action, resource);".to_owned(),
        }),
        ..Default::default()
    };

    for policy in [
        with_rule("rest", vec![rest]),
        with_rule("rules", vec![rules]),
        with_rule("audit", vec![audit]),
        with_rule("bad-host", vec![endpoint("not a host", 443)]),
        cedar,
    ] {
        let error = translate(Some(&policy)).unwrap_err();
        assert!(!error.0.is_empty());
    }
}

#[test]
fn rules_translate_in_key_order_without_duplicates() {
    let mut policy = with_rule("b", vec![endpoint("api.github.com", 443)]);
    policy.network_policies.insert(
        "a".to_owned(),
        NetworkPolicyRule {
            name: "a".to_owned(),
            endpoints: vec![endpoint("example.org", 443), endpoint("api.github.com", 80)],
            binaries: Vec::new(),
        },
    );

    let first = translate(Some(&policy)).unwrap();

    assert_eq!(
        json(&first)["egress"]["allow"],
        serde_json::json!([
            {"ip": "8.8.8.8"},
            {"ip": "1.1.1.1"},
            {"domain": "example.org"},
            {"domain": "api.github.com"},
        ])
    );
    assert_eq!(first, translate(Some(&policy)).unwrap());
}
