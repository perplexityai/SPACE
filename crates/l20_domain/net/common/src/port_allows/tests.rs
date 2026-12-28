#![cfg(feature = "serde")]

use super::*;
use crate::{EgressDestinationV1, NetworkPolicyV1};

fn domain(name: &str) -> DomainName {
    name.parse().unwrap()
}

fn policy(json: &str) -> Result<NetworkPolicyV1, serde_json::Error> {
    serde_json::from_str(json)
}

#[test]
fn readers_sort_ports_and_entries_so_equal_grants_hash_equal() {
    let first = policy(
        r#"{"version":"v1","egress":{"default_action":"deny","allow_ports":[
            {"domain":"z.example.test","ports":[8443,443,443]},
            {"domain":"a.example.test","ports":[22]}]}}"#,
    )
    .unwrap();
    let second = policy(
        r#"{"version":"v1","egress":{"default_action":"deny","allow_ports":[
            {"domain":"a.example.test","ports":[22]},
            {"domain":"z.example.test","ports":[443,8443]}]}}"#,
    )
    .unwrap();

    assert_eq!(first, second);
    assert_eq!(
        crate::network_policy_hash(&first),
        crate::network_policy_hash(&second)
    );
    assert_eq!(first.egress.allow_ports[1].ports, vec![443, 8443]);
    assert_eq!(
        serde_json::to_string(&first.egress).unwrap(),
        r#"{"default_action":"deny","allow":[],"deny":[],"allow_ports":[{"domain":"a.example.test","ports":[22]},{"domain":"z.example.test","ports":[443,8443]}]}"#
    );
}

#[test]
fn a_policy_without_port_allows_keeps_its_bytes() {
    let json = r#"{"version":"v1","egress":{"default_action":"deny","allow":[{"domain":"a.example.test"}],"deny":[]}}"#;
    let parsed = policy(json).unwrap();

    assert!(parsed.egress.allow_ports.is_empty());
    assert_eq!(serde_json::to_string(&parsed).unwrap(), json);
}

#[rstest::rstest]
#[case::no_ports(r#"[{"domain":"a.example.test","ports":[]}]"#, "must list 1 to")]
#[case::port_zero(r#"[{"domain":"a.example.test","ports":[0,443]}]"#, "must list 1 to")]
#[case::port_too_large(r#"[{"domain":"a.example.test","ports":[65536]}]"#, "65536")]
#[case::wildcard(r#"[{"domain":"*.example.test","ports":[443]}]"#, "valid DNS name")]
#[case::duplicate(
    r#"[{"domain":"a.example.test","ports":[443]},{"domain":"a.example.test","ports":[80]}]"#,
    "more than once"
)]
#[case::unknown_field(
    r#"[{"domain":"a.example.test","ports":[443],"protocol":"udp"}]"#,
    "unknown field"
)]
fn invalid_port_allows_are_refused(#[case] allow_ports: &str, #[case] message: &str) {
    let error = policy(&format!(
        r#"{{"version":"v1","egress":{{"default_action":"deny","allow_ports":{allow_ports}}}}}"#
    ))
    .unwrap_err();

    assert!(error.to_string().contains(message), "{error}");
}

#[test]
fn port_allows_need_default_deny() {
    let error = policy(
        r#"{"version":"v1","egress":{"default_action":"allow","allow_ports":[{"domain":"a.example.test","ports":[443]}]}}"#,
    )
    .unwrap_err();

    assert!(error.to_string().contains("default_action deny"), "{error}");
}

#[test]
fn a_port_allow_admits_only_its_ports() {
    let mut policy = NetworkPolicyV1::deny_all();
    policy.egress.allow_ports =
        vec![EgressPortAllowV1::new(domain("api.example.test"), vec![443]).unwrap()];
    let api = domain("api.example.test");

    assert!(policy.explicitly_allows_domain_port(&api, 443));
    assert!(!policy.explicitly_allows_domain_port(&api, 22));
    assert!(!policy.explicitly_allows_domain_port(&domain("other.example.test"), 443));
    // DNS answers for the domain so its addresses can be attributed.
    assert!(policy.matches_domain_allow_rule(&api));
    assert!(policy.explicitly_allows_domain_name(&api));
}

#[test]
fn a_domain_allow_still_admits_every_port() {
    let mut policy = NetworkPolicyV1::deny_all();
    policy.egress.allow = vec![EgressDestinationV1::Domain(domain("api.example.test"))];
    policy.egress.allow_ports =
        vec![EgressPortAllowV1::new(domain("api.example.test"), vec![443]).unwrap()];

    assert!(policy.explicitly_allows_domain_port(&domain("api.example.test"), 22));
}

#[test]
fn a_domain_deny_overrides_a_port_allow() {
    let mut policy = NetworkPolicyV1::deny_all();
    policy.egress.allow_ports =
        vec![EgressPortAllowV1::new(domain("api.example.test"), vec![443]).unwrap()];
    policy.egress.deny = vec![EgressDestinationV1::Domain(domain("api.example.test"))];

    assert!(!policy.explicitly_allows_domain_port(&domain("api.example.test"), 443));
    assert!(!policy.explicitly_allows_domain_name(&domain("api.example.test")));
}

#[test]
fn proto_round_trips_and_validates_port_allows() {
    let mut policy = NetworkPolicyV1::deny_all();
    policy.egress.allow_ports =
        vec![EgressPortAllowV1::new(domain("api.example.test"), vec![443, 80]).unwrap()];
    let wire = proto::NetworkPolicyV1::from(&policy);

    assert_eq!(wire.allow_ports[0].ports, vec![80, 443]);
    assert_eq!(NetworkPolicyV1::try_from(&wire).unwrap(), policy);

    let mut oversized = wire.clone();
    oversized.allow_ports[0].ports.push(70_000);
    let error = NetworkPolicyV1::try_from(&oversized).unwrap_err();
    assert!(error.to_string().contains("allow_ports[0]"), "{error}");

    let mut open = wire;
    open.egress_default_action = proto::EgressDefaultAction::Allow.into();
    let error = NetworkPolicyV1::try_from(&open).unwrap_err();
    assert!(error.to_string().contains("default_action deny"), "{error}");
}
