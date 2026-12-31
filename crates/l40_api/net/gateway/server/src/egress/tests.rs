use super::*;

fn v1_allow_all() -> NetworkPolicyV1 {
    NetworkPolicyV1::allow_all()
}

fn v1_deny_all() -> NetworkPolicyV1 {
    NetworkPolicyV1::deny_all()
}

fn dst() -> SocketAddr {
    "203.0.113.10:443".parse().unwrap()
}

fn admit() -> EgressContext {
    EgressContext::Admission(EgressProtocol::Tcp)
}

fn evaluate_v1(
    destination: SocketAddr,
    dns_allowed: bool,
    policy: &NetworkPolicyV1,
) -> EgressDecision {
    evaluate_egress(admit(), destination, dns_allowed, policy)
}

// --- evaluate_egress: V1 dispatch -------------------------------------

#[test]
fn evaluate_allows_under_v1_allow_all() {
    let decision = evaluate_v1(dst(), false, &v1_allow_all());
    assert_eq!(decision, EgressDecision::Allow);
}

#[test]
fn evaluate_denies_under_v1_deny_all() {
    let decision = evaluate_v1(dst(), false, &v1_deny_all());
    assert_eq!(
        decision,
        EgressDecision::Deny {
            reason: pplx_space_net_common::DenyReason::Default
        }
    );
}

#[test]
fn dns_allowed_overrides_v1_default_deny() {
    // An IP learned from a policy-allowed domain is permitted even when the
    // default action is deny — the DNS-allow input makes domain-based allow
    // rules enforceable on raw IP egress.
    assert_eq!(
        evaluate_v1(dst(), false, &v1_deny_all()),
        EgressDecision::Deny {
            reason: pplx_space_net_common::DenyReason::Default
        }
    );
    assert_eq!(
        evaluate_v1(dst(), true, &v1_deny_all()),
        EgressDecision::Allow
    );
}

#[test]
fn platform_guardrail_denies_even_under_v1_allow_all() {
    // EC2 IMDS is a platform hard-deny guardrail: it must take precedence
    // over any tenant policy, including allow-all.
    let imds: SocketAddr = "169.254.169.254:80".parse().unwrap();
    assert_eq!(
        evaluate_v1(imds, false, &v1_allow_all()),
        EgressDecision::platform_guardrail("ec2-imds"),
    );
}

#[test]
fn v1_explicit_deny_precedes_an_overlapping_allow() {
    let destination = dst();
    let policy = NetworkPolicyV1 {
        version: Default::default(),
        tls_interception: Default::default(),
        tls_interception_exemptions: Vec::new(),
        network_credential_rules: vec![],
        egress: pplx_space_net_common::EgressPolicyV1::new(
            pplx_space_net_common::EgressDefaultAction::Deny,
            vec![pplx_space_net_common::EgressDestinationV1::Ip(
                destination.ip(),
            )],
            vec![pplx_space_net_common::EgressDestinationV1::Cidr(
                "203.0.113.0/24".parse().unwrap(),
            )],
        )
        .unwrap(),
    };

    assert_eq!(
        evaluate_v1(destination, false, &policy),
        EgressDecision::Deny {
            reason: pplx_space_net_common::DenyReason::Rule,
        }
    );
}

// --- allows_dns_query: the reserved-DNS domain rule -------------------

#[test]
fn allows_dns_query_applies_domain_deny_then_domain_allow_then_default() {
    use pplx_space_net_common::{EgressDefaultAction, EgressDestinationV1, EgressPolicyV1};

    fn policy(
        default_action: EgressDefaultAction,
        allow: Vec<EgressDestinationV1>,
        deny: Vec<EgressDestinationV1>,
    ) -> NetworkPolicyV1 {
        NetworkPolicyV1 {
            version: Default::default(),
            tls_interception: Default::default(),
            tls_interception_exemptions: Vec::new(),
            network_credential_rules: vec![],
            egress: EgressPolicyV1::new(default_action, allow, deny).unwrap(),
        }
    }
    fn domain(name: &str) -> EgressDestinationV1 {
        EgressDestinationV1::Domain(name.parse().unwrap())
    }
    let allowed_and_resolver = policy(
        EgressDefaultAction::Deny,
        vec![
            EgressDestinationV1::Ip("1.1.1.1".parse().unwrap()),
            domain("allowed.example"),
        ],
        vec![],
    );
    let address_deny_only = policy(
        EgressDefaultAction::Allow,
        vec![],
        vec![EgressDestinationV1::Cidr("192.0.2.0/24".parse().unwrap())],
    );
    let domain_deny = policy(
        EgressDefaultAction::Allow,
        vec![],
        vec![domain("denied.example")],
    );
    let overlapping = policy(
        EgressDefaultAction::Deny,
        vec![domain("denied.example")],
        vec![domain("denied.example")],
    );

    for (case, policy, name, expected) in [
        ("default allow", &v1_allow_all(), "allowed.example", true),
        ("default deny", &v1_deny_all(), "allowed.example", false),
        (
            "domain allow",
            &allowed_and_resolver,
            "allowed.example",
            true,
        ),
        (
            "no matching allow",
            &allowed_and_resolver,
            "denied.example",
            false,
        ),
        (
            "address deny only",
            &address_deny_only,
            "allowed.example",
            true,
        ),
        (
            "domain deny over default allow",
            &domain_deny,
            "denied.example",
            false,
        ),
        (
            "domain deny over domain allow",
            &overlapping,
            "denied.example",
            false,
        ),
    ] {
        let name = name.parse::<DomainName>().unwrap();
        assert_eq!(allows_dns_query(policy, &name), expected, "{case}");
    }
}

#[test]
fn authorize_host_applies_allow_ports_to_the_destination_port() {
    use crate::dns::test_fixtures::a_response;
    use pplx_space_net_common::{EgressAllowV1, EgressDestinationV1};

    let host: DomainName = "api.example.test".parse().unwrap();
    let mut policy = v1_deny_all();
    let destination = EgressDestinationV1::Domain(host.clone());
    policy.egress.allow = vec![EgressAllowV1::with_port_list(destination, "443").unwrap()];
    let cache = DnsAllowCache::default();
    assert!(cache.observe_response(&a_response(host.as_str(), [203, 0, 113, 10], 60), &policy));

    authorize_host(&policy, dst(), &host, &cache).unwrap();
    let other_port = "203.0.113.10:8443".parse().unwrap();
    assert!(matches!(
        authorize_host(&policy, other_port, &host, &cache),
        Err(HostBindingError::HostNotAllowed)
    ));
}

#[test]
fn two_label_wildcard_allow_admits_only_names_two_labels_below_its_suffix() {
    use crate::dns::test_fixtures::a_response;
    use pplx_space_net_common::EgressDestinationV1;

    let mut policy = v1_deny_all();
    policy.egress.allow =
        vec![EgressDestinationV1::WildcardDomain("*.*.svc.example.test".parse().unwrap()).into()];
    let cache = DnsAllowCache::default();
    for (name, allowed) in [
        ("s-1.svc.example.test", false),
        ("192-0-2-1.t-1.svc.example.test", true),
    ] {
        let host: DomainName = name.parse().unwrap();
        assert_eq!(allows_dns_query(&policy, &host), allowed, "{name}");
        assert_eq!(
            cache.observe_response(&a_response(name, [203, 0, 113, 10], 60), &policy),
            allowed,
            "{name}"
        );
        let admitted = authorize_host(&policy, dst(), &host, &cache);
        if allowed {
            admitted.unwrap();
        } else {
            assert!(
                matches!(admitted, Err(HostBindingError::HostNotAllowed)),
                "{name}: {admitted:?}"
            );
        }
    }
}
