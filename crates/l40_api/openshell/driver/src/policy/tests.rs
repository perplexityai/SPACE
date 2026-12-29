use pplx_space_openshell_protocol::openshell::sandbox::v1::{
    CedarPolicy, FilesystemPolicy, L7DenyRule, L7QueryMatcher, L7Rule, NetworkAccessPreset,
    NetworkBinary,
};

use super::*;

/// Translation without an operator baseline, as most deployments run.
fn translate(policy: Option<&SandboxPolicy>) -> Result<Translation, Untranslatable> {
    super::translate(policy, &[])
}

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
            "allow": [{"ip": "8.8.8.8", "ports":"53"}, {"ip": "1.1.1.1", "ports":"53"}, {"domain": "api.github.com","ports":"443"}],
            "deny": [],
        })
    );
    assert!(translation.notes.iter().any(|note| note.contains("DNS")));
}

#[test]
fn wildcard_rules_cannot_be_widened_to_deeper_subdomains() {
    for host in ["*.example.com", "**.example.com"] {
        let mixed = with_rule("mixed", vec![endpoint("10.0.0.7", 22), endpoint(host, 443)]);
        assert!(translate(Some(&mixed)).unwrap_err().0.contains("wildcard"));
    }
}

#[test]
fn an_ip_only_policy_needs_no_resolvers() {
    let translation = translate(Some(&with_rule("ip", vec![endpoint("10.0.0.7", 22)]))).unwrap();

    assert_eq!(
        json(&translation)["egress"]["allow"],
        serde_json::json!([{"ip": "10.0.0.7","ports":"22"}])
    );
}

#[test]
fn binary_selectors_are_not_widened_to_the_whole_sandbox() {
    let mut policy = with_rule("github", vec![endpoint("api.github.com", 443)]);
    policy.network_policies.get_mut("github").unwrap().binaries = vec![NetworkBinary {
        path: "/usr/bin/curl".to_owned(),
    }];
    let error = translate(Some(&policy)).unwrap_err();
    assert!(error.0.contains("network_policies.github"));
    assert!(error.0.contains("binaries"));
}

#[test]
fn unsupported_sections_reject_even_otherwise_valid_grants() {
    let base = with_rule("github", vec![endpoint("api.github.com", 443)]);
    for (section, policy) in [
        (
            "filesystem",
            SandboxPolicy {
                filesystem: Some(FilesystemPolicy::default()),
                ..base.clone()
            },
        ),
        (
            "landlock",
            SandboxPolicy {
                landlock: Some(Default::default()),
                ..base.clone()
            },
        ),
        (
            "process",
            SandboxPolicy {
                process: Some(Default::default()),
                ..base.clone()
            },
        ),
        (
            "cedar_policy",
            SandboxPolicy {
                cedar_policy: Some(Default::default()),
                ..base
            },
        ),
    ] {
        assert!(translate(Some(&policy)).unwrap_err().0.contains(section));
    }
}

#[test]
fn l4_ports_never_default_to_an_unrestricted_grant() {
    let mut target = endpoint("api.github.com", 80);
    target.ports = vec![65535, 1, 443, 443];
    let policy = with_rule(
        "github",
        vec![target.clone(), endpoint("api.github.com", 444)],
    );
    let result = translate(Some(&policy)).unwrap();
    assert_eq!(
        json(&result)["egress"]["allow"][2],
        serde_json::json!({"domain":"api.github.com","ports":"1,443-444,65535"})
    );
    for invalid in [0, 65536] {
        for ports in [vec![], vec![443, invalid]] {
            target.port = invalid;
            target.ports = ports;
            let policy = with_rule("github", vec![target.clone()]);
            assert!(translate(Some(&policy)).unwrap_err().0.contains("port"));
        }
    }
}

#[test]
fn l7_and_unsupported_sections_are_refused_not_widened() {
    let mut rest = endpoint("api.github.com", 443);
    rest.protocol = "graphql".to_owned();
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
            {"ip": "8.8.8.8", "ports":"53"},
            {"ip": "1.1.1.1", "ports":"53"},
            {"domain": "example.org","ports":"443"},
            {"domain": "api.github.com","ports":"80,443"},
        ])
    );
    assert_eq!(first, translate(Some(&policy)).unwrap());
}

fn rest(host: &str, rules: &[(&str, &str)]) -> NetworkEndpoint {
    let mut endpoint = NetworkEndpoint {
        host: host.to_owned(),
        port: 443,
        protocol: "rest".to_owned(),
        rules: rules
            .iter()
            .map(|(method, path)| L7Rule {
                allow: Some(L7Allow {
                    method: (*method).to_owned(),
                    path: (*path).to_owned(),
                    ..Default::default()
                }),
            })
            .collect(),
        ..Default::default()
    };
    endpoint.set_enforcement(NetworkEnforcementMode::Enforce);
    endpoint
}

/// A caller can append an approval as a separate rule.
fn approval(policy: &mut SandboxPolicy, key: &str, endpoint: NetworkEndpoint) {
    policy.network_policies.insert(
        key.to_owned(),
        NetworkPolicyRule {
            name: key.to_owned(),
            endpoints: vec![endpoint],
            binaries: vec![NetworkBinary {
                path: "/**".to_owned(),
            }],
        },
    );
}

#[test]
fn golden_allow_get_zen_only() {
    let translation = translate(Some(&with_rule(
        "zen",
        vec![rest("api.github.com", &[("GET", "/zen")])],
    )))
    .unwrap();

    assert_eq!(
        json(&translation),
        serde_json::json!({
            "version": "v1",
            "tls_interception": "on",
            "egress": {
                "default_action": "deny",
                "allow": [],
                "deny": [],
                "exact_endpoints": [
                    {"host": "api.github.com", "port": 443, "method": "GET", "path": "/zen"},
                ],
            },
        })
    );
}

#[test]
fn golden_a_second_appended_approval_adds_one_endpoint() {
    let mut policy = SandboxPolicy {
        version: 1,
        ..Default::default()
    };
    approval(
        &mut policy,
        "approval-a",
        rest("api.github.com", &[("GET", "/zen")]),
    );
    approval(
        &mut policy,
        "approval-b",
        rest("api.github.com", &[("GET", "/octocat")]),
    );

    let translation = translate(Some(&policy)).unwrap();

    assert_eq!(
        json(&translation)["egress"]["exact_endpoints"],
        serde_json::json!([
            {"host": "api.github.com", "port": 443, "method": "GET", "path": "/zen"},
            {"host": "api.github.com", "port": 443, "method": "GET", "path": "/octocat"},
        ])
    );
    assert_eq!(json(&translation)["egress"]["allow"], serde_json::json!([]));
}

#[test]
fn several_rules_on_one_endpoint_become_one_endpoint_each_without_duplicates() {
    let translation = translate(Some(&with_rule(
        "gh",
        vec![
            rest("api.github.com", &[("GET", "/zen"), ("POST", "/markdown")]),
            rest("api.github.com", &[("GET", "/zen")]),
        ],
    )))
    .unwrap();

    let endpoints = &json(&translation)["egress"]["exact_endpoints"];
    assert_eq!(endpoints.as_array().unwrap().len(), 2);
    assert_eq!(endpoints[1]["method"], "POST");
}

#[test]
fn an_l4_allow_for_a_host_with_http_rules_is_dropped_so_the_rules_win() {
    let mut policy = with_rule("zen", vec![rest("api.github.com", &[("GET", "/zen")])]);
    approval(&mut policy, "wide", endpoint("api.github.com", 443));

    let translation = translate(Some(&policy)).unwrap();

    let egress = &json(&translation)["egress"];
    assert_eq!(egress["allow"], serde_json::json!([]));
    assert_eq!(egress["exact_endpoints"].as_array().unwrap().len(), 1);
    assert!(
        translation
            .notes
            .iter()
            .any(|note| note.contains("host allow dropped"))
    );
}

#[test]
fn an_l4_allow_for_another_host_beside_http_rules_is_refused() {
    let mut policy = with_rule("zen", vec![rest("api.github.com", &[("GET", "/zen")])]);
    approval(&mut policy, "other", endpoint("example.com", 443));

    let error = translate(Some(&policy)).unwrap_err();

    assert!(error.0.contains("cannot combine"), "{error}");
}

#[test]
fn more_than_the_space_limit_of_http_rules_is_refused() {
    let paths: Vec<String> = (0..=MAX_EXACT_ENDPOINTS)
        .map(|n| format!("/p{n}"))
        .collect();
    let rules: Vec<(&str, &str)> = paths.iter().map(|path| ("GET", path.as_str())).collect();

    let error = translate(Some(&with_rule(
        "many",
        vec![rest("api.github.com", &rules)],
    )))
    .unwrap_err();

    assert!(error.0.contains("limit of 64"), "{error}");
}

#[test]
fn http_rules_outside_what_space_enforces_are_refused() {
    let zen = || rest("api.github.com", &[("GET", "/zen")]);
    let mut skip = zen();
    skip.set_tls(NetworkTlsMode::Skip);
    let mut audit = zen();
    audit.set_enforcement(NetworkEnforcementMode::Audit);
    let mut unset = zen();
    unset.set_enforcement(NetworkEnforcementMode::Unspecified);
    let mut port = zen();
    port.port = 8443;
    let mut deny = zen();
    deny.deny_rules = vec![L7DenyRule::default()];
    let mut preset = zen();
    preset.set_access(NetworkAccessPreset::ReadOnly);
    let mut query = zen();
    query.rules[0]
        .allow
        .as_mut()
        .unwrap()
        .query
        .insert("q".to_owned(), L7QueryMatcher::default());
    let mut no_rules = zen();
    no_rules.rules.clear();

    for (label, endpoint) in [
        ("tls skip", skip),
        ("audit", audit),
        ("unset enforcement", unset),
        ("port", port),
        ("deny rules", deny),
        ("access preset", preset),
        ("query matcher", query),
        ("no rules", no_rules),
        ("put", rest("api.github.com", &[("PUT", "/zen")])),
        ("lowercase", rest("api.github.com", &[("get", "/zen")])),
        ("glob", rest("api.github.com", &[("GET", "/repos/**")])),
        ("wildcard method", rest("api.github.com", &[("*", "/zen")])),
        (
            "query in path",
            rest("api.github.com", &[("GET", "/zen?x=1")]),
        ),
        (
            "dot segment",
            rest("api.github.com", &[("GET", "/a/../zen")]),
        ),
        ("relative", rest("api.github.com", &[("GET", "zen")])),
        ("ip host", rest("192.0.2.17", &[("GET", "/zen")])),
        ("wildcard host", rest("*.github.com", &[("GET", "/zen")])),
    ] {
        assert!(
            translate(Some(&with_rule("r", vec![endpoint]))).is_err(),
            "{label} must be refused"
        );
    }
}

#[test]
fn l4_only_policies_are_unchanged_by_http_support() {
    let translation = translate(Some(&with_rule(
        "github",
        vec![endpoint("api.github.com", 443)],
    )))
    .unwrap();

    let policy = json(&translation);
    assert!(policy.get("tls_interception").is_none() || policy["tls_interception"] != "on");
    assert!(policy["egress"].get("exact_endpoints").is_none());
}

#[test]
fn translated_http_policies_pass_space_validation() {
    let mut policy = with_rule("zen", vec![rest("api.github.com", &[("GET", "/zen")])]);
    approval(
        &mut policy,
        "approval-b",
        rest("api.github.com", &[("POST", "/markdown")]),
    );
    for translation in [
        translate(Some(&policy)).unwrap(),
        translate(None).unwrap(),
        translate(Some(&with_rule(
            "github",
            vec![endpoint("api.github.com", 443)],
        )))
        .unwrap(),
    ] {
        let decoded: NetworkPolicyV1 = serde_json::from_value(json(&translation)).unwrap();
        assert_eq!(decoded, translation.policy);
    }
}

fn baseline() -> Vec<BaselineAllow> {
    vec!["tools.example.com".parse().unwrap()]
}

#[test]
fn a_baseline_entry_names_its_port_and_may_be_a_wildcard() {
    let baseline: Vec<BaselineAllow> = [
        "tools.example.com",
        "tools.example.com:50051",
        "*.gpu.example.com",
    ]
    .iter()
    .map(|entry| entry.parse().unwrap())
    .collect();

    let translation = super::translate(None, &baseline).unwrap();

    assert_eq!(
        json(&translation)["egress"]["allow"],
        serde_json::json!([
            {"ip": "8.8.8.8", "ports":"53"},
            {"ip": "1.1.1.1", "ports":"53"},
            {"domain": "tools.example.com","ports":"443,50051"},
            {"wildcard_domain": "*.gpu.example.com","ports":"443"},
        ])
    );
    for invalid in [
        "tools.example.com:0",
        "tools.example.com:https",
        "*.com:443x",
        "*",
    ] {
        assert!(invalid.parse::<BaselineAllow>().is_err(), "{invalid}");
    }
}

#[test]
fn the_baseline_and_resolvers_are_allowed_even_by_an_empty_policy() {
    let translation = super::translate(None, &baseline()).unwrap();

    assert_eq!(
        json(&translation)["egress"]["allow"],
        serde_json::json!([
            {"ip": "8.8.8.8", "ports":"53"},
            {"ip": "1.1.1.1", "ports":"53"},
            {"domain": "tools.example.com","ports":"443"},
        ])
    );
}

#[test]
fn an_approval_adds_only_its_port_to_a_baseline_host() {
    let policy = with_rule("tools", vec![endpoint("tools.example.com", 8443)]);
    let translation = super::translate(Some(&policy), &baseline()).unwrap();
    let allow = &json(&translation)["egress"]["allow"];
    assert_eq!(allow.as_array().unwrap().len(), 3);
    assert_eq!(
        allow[2],
        serde_json::json!({"domain": "tools.example.com", "ports": "443,8443"})
    );
}

#[test]
fn the_baseline_is_left_out_of_http_rule_policies_with_a_note() {
    let policy = with_rule("github", vec![rest("api.github.com", &[("GET", "/zen")])]);

    let translation = super::translate(Some(&policy), &baseline()).unwrap();

    assert!(translation.policy.egress.allow.is_empty());
    assert!(
        translation
            .notes
            .iter()
            .any(|note| note.contains("tools.example.com"))
    );
}
