#![cfg(feature = "serde")]

use super::*;
use crate::{DomainName, NetworkPolicyV1};

fn domain(name: &str) -> DomainName {
    name.parse().unwrap()
}

fn scoped(name: &str, ports: &str) -> EgressAllowV1 {
    EgressAllowV1::with_port_list(EgressDestinationV1::Domain(domain(name)), ports).unwrap()
}

fn policy(json: &str) -> Result<NetworkPolicyV1, serde_json::Error> {
    serde_json::from_str(json)
}

fn deny_all_allowing(allow: Vec<EgressAllowV1>) -> NetworkPolicyV1 {
    let mut policy = NetworkPolicyV1::deny_all();
    policy.egress.allow = allow;
    policy
}

#[test]
fn readers_merge_ports_so_equal_allows_hash_equal() {
    let first = policy(
        r#"{"version":"v1","egress":{"default_action":"deny","allow":[{"domain":"a.example.test","ports":"60001-65535,8443,443,443,60000"}]}}"#,
    )
    .unwrap();
    let second = policy(
        r#"{"version":"v1","egress":{"default_action":"deny","allow":[{"ports":"443, 8443, 60000-65535","domain":"a.example.test"}]}}"#,
    )
    .unwrap();

    assert_eq!(first, second);
    assert_eq!(
        crate::network_policy_hash(&first),
        crate::network_policy_hash(&second)
    );
    assert_eq!(
        serde_json::to_string(&first.egress).unwrap(),
        r#"{"default_action":"deny","allow":[{"domain":"a.example.test","ports":"443,8443,60000-65535"}],"deny":[]}"#
    );
}

#[test]
fn an_allow_without_ports_keeps_its_bytes() {
    let json = r#"{"version":"v1","egress":{"default_action":"deny","allow":[{"domain":"a.example.test"},{"cidr":"10.0.0.0/8"}],"deny":[]}}"#;
    let parsed = policy(json).unwrap();

    assert!(
        parsed
            .egress
            .allow
            .iter()
            .all(|entry| entry.ports().is_empty())
    );
    assert_eq!(serde_json::to_string(&parsed).unwrap(), json);
}

#[rstest::rstest]
#[case::empty(r#"{"domain":"a.example.test","ports":""}"#, "ports must be")]
#[case::null(r#"{"domain":"a.example.test","ports":null}"#, "invalid type: null")]
#[case::array(
    r#"{"domain":"a.example.test","ports":[443]}"#,
    "invalid type: sequence"
)]
#[case::port_zero(r#"{"domain":"a.example.test","ports":"0,443"}"#, "ports must be")]
#[case::port_too_large(r#"{"domain":"a.example.test","ports":"65536"}"#, "ports must be")]
#[case::reversed(r#"{"domain":"a.example.test","ports":"443-80"}"#, "ports must be")]
#[case::trailing_comma(r#"{"domain":"a.example.test","ports":"443,"}"#, "ports must be")]
#[case::open_range(r#"{"domain":"a.example.test","ports":"443-"}"#, "ports must be")]
#[case::two_destinations(
    r#"{"domain":"a.example.test","ip":"192.0.2.1","ports":"443"}"#,
    "exactly one of"
)]
#[case::no_destination(r#"{"ports":"443"}"#, "exactly one of")]
#[case::unknown_field(
    r#"{"domain":"a.example.test","ports":"443","protocol":"udp"}"#,
    "unknown field"
)]
fn invalid_allow_entries_are_refused(#[case] entry: &str, #[case] message: &str) {
    let error = policy(&format!(
        r#"{{"version":"v1","egress":{{"default_action":"deny","allow":[{entry}]}}}}"#
    ))
    .unwrap_err();

    assert!(error.to_string().contains(message), "{error}");
}

#[rstest::rstest]
#[case::deny(r#"{"default_action":"deny","deny":[{"domain":"a.example.test","ports":"443"}]}"#)]
#[case::exemption(
    r#"{"default_action":"deny"},"tls_interception_exemptions":[{"domain":"a.example.test","ports":"443"}]"#
)]
fn ports_are_refused_outside_allow(#[case] egress: &str) {
    let error = policy(&format!(r#"{{"version":"v1","egress":{egress}}}"#)).unwrap_err();
    assert!(error.to_string().contains("expected value"), "{error}");
}

#[test]
fn ports_need_default_deny() {
    let error = policy(
        r#"{"version":"v1","egress":{"default_action":"allow","allow":[{"domain":"a.example.test","ports":"443"}]}}"#,
    )
    .unwrap_err();

    assert!(error.to_string().contains("default_action deny"), "{error}");
}

#[test]
fn a_domain_allow_with_ports_admits_only_its_ports() {
    let policy = deny_all_allowing(vec![scoped("api.example.test", "443,60000-65535")]);
    let api = domain("api.example.test");

    assert!(policy.explicitly_allows_domain_port(&api, 443));
    assert!(policy.explicitly_allows_domain_port(&api, 61_000));
    assert!(!policy.explicitly_allows_domain_port(&api, 22));
    assert!(!policy.explicitly_allows_domain_port(&api, 59_999));
    assert!(!policy.explicitly_allows_domain_port(&domain("other.example.test"), 443));
    // DNS still answers for the domain so its addresses can be attributed.
    assert!(policy.explicitly_allows_domain_name(&api));
}

#[test]
fn a_wildcard_allow_with_ports_admits_subdomains_on_its_ports() {
    let wildcard = EgressDestinationV1::WildcardDomain("*.example.test".parse().unwrap());
    let policy = deny_all_allowing(vec![
        EgressAllowV1::with_port_list(wildcard, "443").unwrap(),
    ]);

    assert!(policy.explicitly_allows_domain_port(&domain("api.example.test"), 443));
    assert!(!policy.explicitly_allows_domain_port(&domain("api.example.test"), 22));
}

#[test]
fn an_allow_without_ports_admits_every_port_beside_a_scoped_one() {
    let api = EgressDestinationV1::Domain(domain("api.example.test"));
    let policy = deny_all_allowing(vec![scoped("api.example.test", "443"), api.into()]);

    assert!(policy.explicitly_allows_domain_port(&domain("api.example.test"), 22));
}

#[test]
fn a_domain_deny_overrides_an_allow_with_ports() {
    let mut policy = deny_all_allowing(vec![scoped("api.example.test", "443")]);
    policy.egress.deny = vec![EgressDestinationV1::Domain(domain("api.example.test"))];

    assert!(!policy.explicitly_allows_domain_port(&domain("api.example.test"), 443));
}

#[test]
fn an_address_allow_with_ports_admits_only_its_ports() {
    let resolver = EgressDestinationV1::Ip("192.0.2.53".parse().unwrap());
    let policy = deny_all_allowing(vec![EgressAllowV1::with_port_list(resolver, "53").unwrap()]);

    assert!(
        policy
            .egress_decision_for_socket("192.0.2.53:53".parse().unwrap(), false)
            .is_allowed()
    );
    assert!(
        !policy
            .egress_decision_for_socket("192.0.2.53:443".parse().unwrap(), false)
            .is_allowed()
    );
    // Port-agnostic callers see an allow on some port.
    assert_eq!(
        policy.egress_match_for_ip("192.0.2.53".parse().unwrap()),
        crate::EgressAddressMatch::ExplicitAllow
    );
}

#[test]
fn proto_round_trips_and_validates_ports() {
    let policy = deny_all_allowing(vec![scoped("api.example.test", "443,80")]);
    let wire = proto::NetworkPolicyV1::from(&policy);

    let single = |port| proto::Port {
        value: Some(proto::port::Value::Port(port)),
    };
    assert_eq!(wire.allow[0].ports, vec![single(80), single(443)]);
    assert_eq!(NetworkPolicyV1::try_from(&wire).unwrap(), policy);

    let mut ranged = wire.clone();
    let range = |lower, upper| proto::Port {
        value: Some(proto::port::Value::Range(proto::PortRange { lower, upper })),
    };
    ranged.allow[0].ports = vec![range(81, 442), single(80), single(443)];
    let merged = NetworkPolicyV1::try_from(&ranged).unwrap();
    assert_eq!(
        proto::NetworkPolicyV1::from(&merged).allow[0].ports,
        vec![range(80, 443)]
    );

    for invalid in [single(70_000), range(443, 80), proto::Port { value: None }] {
        let mut wire = wire.clone();
        wire.allow[0].ports = vec![invalid];
        let error = NetworkPolicyV1::try_from(&wire).unwrap_err();
        assert!(error.to_string().contains("ports must be"), "{error}");
    }

    let mut on_deny = wire.clone();
    on_deny.deny = on_deny.allow.clone();
    let error = NetworkPolicyV1::try_from(&on_deny).unwrap_err();
    assert!(
        error.to_string().contains("only supported on allow"),
        "{error}"
    );

    let mut open = wire;
    open.egress_default_action = proto::EgressDefaultAction::Allow.into();
    let error = NetworkPolicyV1::try_from(&open).unwrap_err();
    assert!(error.to_string().contains("default_action deny"), "{error}");
}
