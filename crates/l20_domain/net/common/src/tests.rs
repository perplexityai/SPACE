use super::*;

#[test]
fn effective_network_policy_ref_round_trips_cluster() {
    let hash = "a".repeat(64);
    let policy_ref = EffectiveNetworkPolicyRef::cluster(
        EffectiveNetworkPolicyRefScope::Sandbox,
        "sbx-1",
        7,
        &hash,
    )
    .unwrap();
    let serialized = policy_ref.to_string();

    assert_eq!(
        serialized,
        format!("cluster:sandbox:sbx-1:generation:7:sha256:{hash}")
    );
    let upper = hash.to_ascii_uppercase();
    assert_eq!(
        EffectiveNetworkPolicyRef::cluster(
            EffectiveNetworkPolicyRefScope::Sandbox,
            "sbx-1",
            7,
            &upper,
        )
        .unwrap(),
        policy_ref
    );
    for wire in [
        serialized.clone(),
        format!("cluster:sandbox:sbx-1:generation:0007:sha256:{hash}"),
        format!("cluster:sandbox:sbx-1:generation:7:sha256:{upper}"),
    ] {
        let parsed = wire.parse::<EffectiveNetworkPolicyRef>().unwrap();
        assert_eq!(parsed, policy_ref);
        assert_eq!(parsed.to_string(), serialized);
        assert!(effective_network_policy_refs_match(&wire, &serialized));
        assert!(effective_network_policy_refs_match(&serialized, &wire));
    }
    assert_eq!(
        effective_network_policy_ref_authority_label(&serialized),
        "cluster"
    );
}

#[test]
fn effective_network_policy_ref_round_trips_local_and_no_identity() {
    let hash = "b".repeat(64);
    let local = EffectiveNetworkPolicyRef::local(
        EffectiveNetworkPolicyRefScope::Template,
        "app-runtime",
        &hash,
    )
    .unwrap();
    let serialized = local.to_string();

    assert_eq!(
        serialized,
        format!("local:template:app-runtime:sha256:{hash}")
    );
    assert_eq!(
        serialized.parse::<EffectiveNetworkPolicyRef>().unwrap(),
        local
    );
    let upper = format!(
        "local:template:app-runtime:sha256:{}",
        hash.to_ascii_uppercase()
    );
    let parsed = upper.parse::<EffectiveNetworkPolicyRef>().unwrap();
    assert_eq!(parsed, local);
    assert_eq!(parsed.to_string(), serialized);
    assert_eq!(
        "no-identity".parse::<EffectiveNetworkPolicyRef>().unwrap(),
        EffectiveNetworkPolicyRef::no_identity()
    );
    assert_eq!(
        effective_network_policy_ref_authority_label("no-identity"),
        "no_identity"
    );
}

#[test]
fn effective_network_policy_ref_rejects_malformed_values() {
    let hash = "a".repeat(64);
    for (owner, expected) in [
        ("", EffectiveNetworkPolicyRefParseError::EmptyOwner),
        ("sbx:1", EffectiveNetworkPolicyRefParseError::InvalidFormat),
    ] {
        for policy_ref in [
            EffectiveNetworkPolicyRef::cluster(
                EffectiveNetworkPolicyRefScope::Sandbox,
                owner,
                7,
                &hash,
            ),
            EffectiveNetworkPolicyRef::local(EffectiveNetworkPolicyRefScope::Sandbox, owner, &hash),
        ] {
            assert_eq!(policy_ref, Err(expected), "owner: {owner:?}");
        }
    }
    "".parse::<EffectiveNetworkPolicyRef>().unwrap_err();
    "cluster:sandbox:sbx-1:generation:nope:sha256:aaaa"
        .parse::<EffectiveNetworkPolicyRef>()
        .unwrap_err();
    "cluster:sandbox:sbx-1:generation:1:sha256:aaaa"
        .parse::<EffectiveNetworkPolicyRef>()
        .unwrap_err();
    assert!(!effective_network_policy_refs_match(
        "cluster:sandbox:sbx-1:generation:1:sha256:aaaa",
        "cluster:sandbox:sbx-1:generation:1:sha256:aaaa"
    ));
    assert_eq!(effective_network_policy_ref_authority_label(""), "unknown");
}

#[test]
fn egress_destination_counts_classify_by_rule_class() {
    let allow = vec![
        EgressDestinationV1::Ip("192.0.2.10".parse().unwrap()),
        EgressDestinationV1::Cidr("198.51.100.0/24".parse().unwrap()),
        EgressDestinationV1::Domain("example.com".parse().unwrap()),
        EgressDestinationV1::Domain("api.example.com".parse().unwrap()),
        EgressDestinationV1::WildcardDomain("*.example.org".parse().unwrap()),
    ];
    let deny = vec![
        EgressDestinationV1::Ip("203.0.113.1".parse().unwrap()),
        EgressDestinationV1::Cidr("203.0.113.0/24".parse().unwrap()),
        EgressDestinationV1::Domain("blocked.example.com".parse().unwrap()),
        EgressDestinationV1::WildcardDomain("*.blocked.example.org".parse().unwrap()),
    ];
    let policy = EgressPolicyV1::new(EgressDefaultAction::Deny, allow, deny).unwrap();

    assert_eq!(
        policy.allow_counts(),
        EgressDestinationCounts {
            total: 5,
            ips: 1,
            cidrs: 1,
            domains: 2,
            wildcard_domains: 1,
        }
    );
    assert_eq!(
        policy.deny_counts(),
        EgressDestinationCounts {
            total: 4,
            ips: 1,
            cidrs: 1,
            domains: 1,
            wildcard_domains: 1,
        }
    );
    assert_eq!(
        EgressDestinationCounts::of(&[]),
        EgressDestinationCounts::default()
    );
}

#[test]
fn deny_policy_denies_egress() {
    assert_eq!(
        NetworkPolicyV1::deny_all().default_action(),
        EgressDefaultAction::Deny
    );
}

#[test]
fn platform_egress_hard_deny_reserved_ranges_before_open_policy() {
    let policy = NetworkPolicyV1::allow_all();
    for (ip, guardrail_id) in [
        ("169.254.169.254", "ec2-imds"),
        ("::ffff:169.254.169.254", "ec2-imds"),
        ("169.254.1.10", "link-local"),
        ("169.254.0.20", "link-local"),
        ("169.254.0.22", "link-local"),
        ("::ffff:169.254.0.22", "link-local"),
        ("169.254.0.23", "link-local"),
        ("10.11.3.4", "space-slots-a"),
        ("10.12.3.4", "space-slots-b"),
        ("127.0.0.1", "loopback"),
    ] {
        assert_eq!(
            policy.egress_decision_for_ip(ip.parse().unwrap()),
            EgressDecision::platform_guardrail(guardrail_id)
        );
    }
    for ip in [
        "100.63.255.255",
        "100.64.0.1",
        "100.127.255.254",
        "100.128.0.0",
        "169.254.0.21",
    ] {
        assert_eq!(
            policy.egress_decision_for_ip(ip.parse().unwrap()),
            EgressDecision::Allow,
            "address outside platform guardrails should remain allowed: {ip}"
        );
    }
}

#[test]
fn parsed_platform_egress_hard_deny_cover_public_metadata() {
    let parsed = parsed_platform_egress_hard_deny_cidrs();

    assert_eq!(parsed.len(), PLATFORM_EGRESS_HARD_DENY_CIDRS.len());
    for ((guardrail, cidr), metadata) in parsed.iter().zip(PLATFORM_EGRESS_HARD_DENY_CIDRS) {
        assert_eq!(guardrail.id, metadata.id);
        assert_eq!(cidr.to_string(), metadata.cidr);
    }
}

#[test]
fn egress_decision_for_ip_preserves_precedence_and_dns_evidence() {
    let policy = |default_action, allow, deny| NetworkPolicyV1 {
        version: NetworkPolicyVersion::V1,
        tls_interception: TlsInterception::Off,
        tls_interception_exemptions: Vec::new(),
        network_credential_rules: vec![],
        egress: EgressPolicyV1::new(default_action, allow, deny).unwrap(),
    };
    let ip_rule =
        |value: &str| EgressDestinationV1::Ip(value.parse::<IpAddr>().expect("test IP must parse"));
    let cidr_rule = |value: &str| {
        EgressDestinationV1::Cidr(value.parse::<IpCidr>().expect("test CIDR must parse"))
    };

    let cases = [
        (
            "platform guardrail precedes an explicit tenant metadata allow",
            policy(
                EgressDefaultAction::Deny,
                vec![ip_rule("169.254.169.254")],
                vec![],
            ),
            "169.254.169.254",
            true,
            EgressDecision::platform_guardrail("ec2-imds"),
        ),
        (
            "platform guardrail precedes every policy input",
            NetworkPolicyV1::allow_all(),
            "169.254.169.254",
            true,
            EgressDecision::platform_guardrail("ec2-imds"),
        ),
        (
            "explicit deny precedes an open default",
            policy(EgressDefaultAction::Allow, vec![], vec![ip_rule("1.1.1.1")]),
            "1.1.1.1",
            false,
            EgressDecision::Deny {
                reason: DenyReason::Rule,
            },
        ),
        (
            "explicit deny precedes DNS-derived allow evidence",
            policy(
                EgressDefaultAction::Deny,
                vec![],
                vec![cidr_rule("93.184.216.0/24")],
            ),
            "93.184.216.34",
            true,
            EgressDecision::Deny {
                reason: DenyReason::Rule,
            },
        ),
        (
            "explicit deny precedes an overlapping explicit allow",
            policy(
                EgressDefaultAction::Deny,
                vec![ip_rule("192.0.2.10")],
                vec![cidr_rule("192.0.2.0/24")],
            ),
            "192.0.2.10",
            true,
            EgressDecision::Deny {
                reason: DenyReason::Rule,
            },
        ),
        (
            "explicit allow precedes the closed default",
            policy(
                EgressDefaultAction::Deny,
                vec![ip_rule("192.0.2.10")],
                vec![],
            ),
            "192.0.2.10",
            false,
            EgressDecision::Allow,
        ),
        (
            "DNS-derived allow evidence precedes the closed default",
            NetworkPolicyV1::deny_all(),
            "203.0.113.10",
            true,
            EgressDecision::Allow,
        ),
        (
            "closed default denies an unmatched address",
            NetworkPolicyV1::deny_all(),
            "1.1.1.1",
            false,
            EgressDecision::Deny {
                reason: DenyReason::Default,
            },
        ),
        (
            "open default allows an unmatched address",
            NetworkPolicyV1::allow_all(),
            "1.1.1.1",
            false,
            EgressDecision::Allow,
        ),
    ];

    for (name, policy, address, dns_allowed_ip, expected) in cases {
        assert_eq!(
            policy.egress_decision_for_ip_with_dns_allow(address.parse().unwrap(), dns_allowed_ip),
            expected,
            "{name}"
        );
    }
}

#[test]
fn explicit_address_match_is_distinct_from_the_default_action() {
    let policy = NetworkPolicyV1 {
        version: NetworkPolicyVersion::V1,
        tls_interception: TlsInterception::Off,
        tls_interception_exemptions: Vec::new(),
        network_credential_rules: vec![],
        egress: EgressPolicyV1::new(
            EgressDefaultAction::Allow,
            vec!["192.0.2.10".parse::<IpAddr>().unwrap().into()],
            vec!["198.51.100.0/24".parse::<IpCidr>().unwrap().into()],
        )
        .unwrap(),
    };

    for (ip, expected) in [
        (
            "169.254.169.254",
            EgressAddressMatch::PlatformGuardrail {
                guardrail_id: "ec2-imds",
            },
        ),
        ("198.51.100.10", EgressAddressMatch::ExplicitDeny),
        ("192.0.2.10", EgressAddressMatch::ExplicitAllow),
        ("203.0.113.10", EgressAddressMatch::NoMatch),
    ] {
        assert_eq!(
            policy.egress_match_for_ip(ip.parse().unwrap()),
            expected,
            "unexpected explicit match for {ip}"
        );
    }
}

#[test]
fn ipv4_rules_match_ipv4_mapped_ipv6_inputs() {
    let policy = NetworkPolicyV1 {
        version: NetworkPolicyVersion::V1,
        tls_interception: TlsInterception::Off,
        tls_interception_exemptions: Vec::new(),
        network_credential_rules: vec![],
        egress: EgressPolicyV1::new(
            EgressDefaultAction::Deny,
            vec![
                "1.2.3.4".parse::<IpAddr>().unwrap().into(),
                "5.6.7.0/24".parse::<IpCidr>().unwrap().into(),
            ],
            vec![],
        )
        .unwrap(),
    };

    assert_eq!(
        policy.egress_decision_for_ip("::ffff:1.2.3.4".parse().unwrap()),
        EgressDecision::Allow
    );
    assert_eq!(
        policy.egress_decision_for_ip("::ffff:5.6.7.8".parse().unwrap()),
        EgressDecision::Allow
    );
}

#[test]
fn ip_cidr_without_remainder_survives_a_policy_protobuf_round_trip() {
    for (network, excluded) in [
        ("192.0.2.0/24", "192.0.2.64/26"),
        ("192.0.2.0/24", "192.0.2.77/32"),
        ("192.0.2.0/24", "192.0.2.0/24"),
        ("192.0.2.64/26", "192.0.2.0/24"),
        ("192.0.2.0/25", "192.0.2.128/25"),
        ("192.0.2.0/24", "2001:db8::/32"),
        ("2001:db8::/32", "2001:db8:0:1::/64"),
        ("::/0", "::fffe:0:0/96"),
    ] {
        let network = network.parse::<IpCidr>().unwrap();
        let excluded = excluded.parse::<IpCidr>().unwrap();
        let remaining = network.without(excluded);
        // The remainder ships in a policy protobuf, which carries CIDRs as text.
        let mut policy = NetworkPolicyV1::allow_all();
        policy.egress.deny = remaining
            .into_iter()
            .map(EgressDestinationV1::Cidr)
            .collect();
        assert_eq!(
            NetworkPolicyV1::try_from(&proto::NetworkPolicyV1::from(&policy)).unwrap(),
            policy,
            "{network} without {excluded} after a protobuf round trip"
        );
    }
}

#[test]
fn value_type_parse_errors_convert_to_identical_policy_validation_errors() {
    fn check(error: impl std::error::Error + Into<NetworkPolicyValidationError>) {
        let text = error.to_string();
        let converted: NetworkPolicyValidationError = error.into();
        assert_eq!(converted.to_string(), text);
        assert!(std::error::Error::source(&converted).is_none(), "{text}");
    }
    for input in ["10.0.0.0", "10.0.0.0/33", "::ffff:1.2.3.4/95"] {
        check(input.parse::<IpCidr>().unwrap_err());
    }
    check("localhost".parse::<DomainName>().unwrap_err());
    for input in ["example.com", "*.bad*.com"] {
        check(input.parse::<WildcardDomainName>().unwrap_err());
    }
}

#[test]
fn domain_allow_can_be_checked_by_dns_response_name() {
    let policy = NetworkPolicyV1 {
        version: NetworkPolicyVersion::V1,
        tls_interception: TlsInterception::Off,
        tls_interception_exemptions: Vec::new(),
        network_credential_rules: vec![],
        egress: EgressPolicyV1::new(
            EgressDefaultAction::Deny,
            vec![
                EgressDestinationV1::Domain("example.com".parse().unwrap()),
                EgressDestinationV1::WildcardDomain("*.github.com".parse().unwrap()),
            ],
            vec![],
        )
        .unwrap(),
    };
    assert!(policy.allows_domain("example.com"));
    assert!(policy.allows_domain("api.github.com"));
    assert!(!policy.allows_domain("github.com"));
    assert!(
        policy.egress.allow[0]
            .destination()
            .matches_domain("Example.COM.")
    );
    assert!(
        policy.egress.allow[1]
            .destination()
            .matches_domain("API.GITHUB.COM.")
    );
}

#[test]
fn typed_domain_predicates_preserve_rule_matches_and_deny_precedence() {
    let policy = NetworkPolicyV1 {
        version: NetworkPolicyVersion::V1,
        tls_interception: TlsInterception::Off,
        tls_interception_exemptions: Vec::new(),
        network_credential_rules: vec![],
        egress: EgressPolicyV1::new(
            EgressDefaultAction::Allow,
            vec![
                EgressDestinationV1::Domain("allowed.example.com".parse().unwrap()),
                EgressDestinationV1::WildcardDomain("*.shared.example.com".parse().unwrap()),
            ],
            vec![
                EgressDestinationV1::Domain("blocked.example.com".parse().unwrap()),
                EgressDestinationV1::WildcardDomain("*.blocked.example.org".parse().unwrap()),
                EgressDestinationV1::Domain("api.shared.example.com".parse().unwrap()),
            ],
        )
        .unwrap(),
    };

    for (domain, expected_allow, expected_deny, expected_explicit_allow) in [
        ("BLOCKED.EXAMPLE.COM.", false, true, false),
        ("api.blocked.example.org", false, true, false),
        ("api.shared.example.com", true, true, false),
        ("allowed.example.com", true, false, true),
        ("cdn.shared.example.com", true, false, true),
        ("unmatched.example.net", false, false, false),
    ] {
        let domain = domain.parse::<DomainName>().unwrap();
        assert_eq!(
            policy.matches_domain_allow_rule(&domain),
            expected_allow,
            "unexpected allow match for {domain}"
        );
        assert_eq!(
            policy.denies_domain(&domain),
            expected_deny,
            "unexpected deny match for {domain}"
        );
        assert_eq!(
            policy.explicitly_allows_domain_name(&domain),
            expected_explicit_allow,
            "unexpected explicit permission for {domain}"
        );
    }
}

#[test]
fn proto_round_trips_detailed_policy() {
    let policy = NetworkPolicyV1 {
        version: NetworkPolicyVersion::V1,
        tls_interception: TlsInterception::On,
        tls_interception_exemptions: Vec::new(),
        network_credential_rules: vec![],
        egress: EgressPolicyV1::new(
            EgressDefaultAction::Deny,
            vec![EgressDestinationV1::WildcardDomain(
                "*.example.com".parse().unwrap(),
            )],
            vec![
                EgressDestinationV1::Cidr("10.0.0.0/8".parse().unwrap()),
                EgressDestinationV1::Domain("blocked.example.com".parse().unwrap()),
                EgressDestinationV1::WildcardDomain("*.blocked.example.org".parse().unwrap()),
            ],
        )
        .unwrap(),
    };
    let proto = proto::NetworkPolicyV1::from(&policy);
    assert_eq!(proto.version, proto::NetworkPolicyVersion::V1 as i32);
    assert_eq!(NetworkPolicyV1::try_from(&proto).unwrap(), policy);
}

#[cfg(feature = "serde")]
#[test]
fn serde_round_trips_domain_denies() {
    let policy = NetworkPolicyV1 {
        version: NetworkPolicyVersion::V1,
        tls_interception: TlsInterception::On,
        tls_interception_exemptions: Vec::new(),
        network_credential_rules: vec![],
        egress: EgressPolicyV1::new(
            EgressDefaultAction::Deny,
            vec![],
            vec![
                EgressDestinationV1::Domain("blocked.example.com".parse().unwrap()),
                EgressDestinationV1::WildcardDomain("*.blocked.example.org".parse().unwrap()),
            ],
        )
        .unwrap(),
    };
    let encoded = serde_json::to_value(&policy).unwrap();

    assert_eq!(
        serde_json::from_value::<NetworkPolicyV1>(encoded).unwrap(),
        policy
    );
}

#[test]
fn proto_rejects_unspecified_version() {
    let proto = proto::NetworkPolicyV1 {
        egress_default_action: proto::EgressDefaultAction::Deny.into(),
        ..Default::default()
    };
    let err = NetworkPolicyV1::try_from(&proto).unwrap_err();
    assert!(matches!(err, NetworkPolicyProtoError::UnspecifiedVersion));
}

#[cfg(feature = "serde")]
#[test]
fn tls_interception_preserves_legacy_json_and_defaults_off() {
    let legacy = r#"{"version":"v1","egress":{"default_action":"deny","allow":[],"deny":[]}}"#;
    let policy: NetworkPolicyV1 = serde_json::from_str(legacy).unwrap();

    assert_eq!(policy.tls_interception, TlsInterception::Off);
    assert_eq!(serde_json::to_string(&policy).unwrap(), legacy);
    assert_eq!(
        NetworkPolicyV1::allow_all().tls_interception,
        TlsInterception::Off
    );
    assert_eq!(
        NetworkPolicyV1::deny_all().tls_interception,
        TlsInterception::Off
    );
}

#[cfg(feature = "serde")]
#[test]
fn tls_interception_json_round_trips_on() {
    let on = r#"{"version":"v1","egress":{"default_action":"deny","allow":[],"deny":[]},"tls_interception":"on"}"#;
    let policy: NetworkPolicyV1 = serde_json::from_str(on).unwrap();

    assert_eq!(policy.tls_interception, TlsInterception::On);
    assert_eq!(serde_json::to_string(&policy).unwrap(), on);
}

#[cfg(feature = "serde")]
#[test]
fn network_policy_json_ignores_unknown_top_level_fields() {
    let policy: NetworkPolicyV1 = serde_json::from_str(
        r#"{"version":"v1","egress":{"default_action":"deny"},"future_field":true}"#,
    )
    .unwrap();

    assert_eq!(policy, NetworkPolicyV1::deny_all());
    serde_json::from_str::<NetworkPolicyV1>(
        r#"{"version":"v1","egress":{"default_action":"deny","future_field":true}}"#,
    )
    .unwrap_err();
}

/// The policy rendered into `shim/testdata/network-policy-v1.json`.
#[cfg(feature = "serde")]
fn shim_fixture_policy() -> NetworkPolicyV1 {
    let destinations = |prefix: &str| {
        vec![
            EgressDestinationV1::Ip(format!("192.0.2.{prefix}").parse().unwrap()),
            EgressDestinationV1::Ip(format!("2001:db8::{prefix}").parse().unwrap()),
            EgressDestinationV1::Cidr(format!("198.51.100.{prefix}/32").parse().unwrap()),
            EgressDestinationV1::Cidr(format!("2001:db8:{prefix}::/48").parse().unwrap()),
            EgressDestinationV1::Domain(format!("host-{prefix}.example.test").parse().unwrap()),
            EgressDestinationV1::WildcardDomain(
                format!("*.zone-{prefix}.example.test").parse().unwrap(),
            ),
        ]
    };
    let binding = |header_name: &str, reference: &str| CredentialHeaderBindingV1 {
        header_name: header_name.to_string(),
        credential_reference_id: reference.parse().unwrap(),
    };
    NetworkPolicyV1 {
        version: NetworkPolicyVersion::V1,
        egress: EgressPolicyV1::new(
            EgressDefaultAction::Deny,
            destinations("10"),
            destinations("20"),
        )
        .unwrap(),
        tls_interception: TlsInterception::On,
        network_credential_rules: vec![
            NetworkCredentialRuleV1 {
                rule_id: "custom-port".to_string(),
                destination: NetworkCredentialDestinationV1::new(
                    "api.example.test".parse().unwrap(),
                    Some(8443),
                    Some("/v1".to_string()),
                )
                .unwrap(),
                credential_header_bindings: vec![
                    binding("authorization", "00000000-0000-4000-8000-000000000001"),
                    binding("x-api-key", "00000000-0000-4000-8000-000000000002"),
                ],
                supported_http_methods: vec![
                    NetworkCredentialHttpMethodV1::Get,
                    NetworkCredentialHttpMethodV1::Post,
                    NetworkCredentialHttpMethodV1::Head,
                ],
            },
            NetworkCredentialRuleV1 {
                rule_id: "default-port".to_string(),
                destination: NetworkCredentialDestinationV1::new(
                    "files.example.test".parse().unwrap(),
                    None,
                    None,
                )
                .unwrap(),
                credential_header_bindings: vec![binding(
                    "authorization",
                    "00000000-0000-4000-8000-000000000003",
                )],
                supported_http_methods: vec![NetworkCredentialHttpMethodV1::Get],
            },
        ],
        tls_interception_exemptions: destinations("30"),
    }
}

/// The containerd shim decodes the policy annotation strictly; its Go test
/// decodes this same fixture.
#[cfg(feature = "serde")]
#[test]
fn network_policy_json_matches_shim_fixture() {
    let policy = shim_fixture_policy();
    let fixture = include_str!("../../../../../shim/testdata/network-policy-v1.json");
    let rendered = serde_json::to_string_pretty(&policy).unwrap() + "\n";

    assert_eq!(
        rendered, fixture,
        "regenerate shim/testdata/network-policy-v1.json from this policy and make the shim accept any new field"
    );
    assert_eq!(
        serde_json::from_str::<NetworkPolicyV1>(fixture).unwrap(),
        policy
    );
}

/// The policy rendered into `shim/testdata/network-policy-v1-forward-rules.json`
/// and, as protobuf, `network-policy-v1-forward-rules.binpb`: one rule with
/// every field set and one with every default left out.
#[cfg(feature = "serde")]
fn shim_forward_rules_fixture_policy() -> NetworkPolicyV1 {
    let binding = |header_name: &str, reference: &str| CredentialHeaderBindingV1 {
        header_name: header_name.to_string(),
        credential_reference_id: reference.parse().unwrap(),
    };
    let mut policy = NetworkPolicyV1::deny_all();
    policy.tls_interception = TlsInterception::On;
    policy.egress.allow = vec![
        EgressDestinationV1::Domain("api.example.test".parse().unwrap()).into(),
        EgressDestinationV1::Domain("files.example.test".parse().unwrap()).into(),
    ];
    policy.egress.forward_rules = vec![
        EgressForwardRuleV1 {
            rule_id: "custom".to_string(),
            destination: NetworkCredentialDestinationV1::new(
                "api.example.test".parse().unwrap(),
                Some(8443),
                None,
            )
            .unwrap(),
            target: EgressForwardTargetV1::new(
                "proxy.example.net".parse().unwrap(),
                Some(9443),
                Some("/in".to_string()),
            )
            .unwrap(),
            credential_header_bindings: vec![
                binding("authorization", "00000000-0000-4000-8000-000000000001"),
                binding("x-api-key", "00000000-0000-4000-8000-000000000002"),
            ],
        },
        EgressForwardRuleV1 {
            rule_id: "defaults".to_string(),
            destination: NetworkCredentialDestinationV1::new(
                "files.example.test".parse().unwrap(),
                None,
                None,
            )
            .unwrap(),
            target: EgressForwardTargetV1::new("relay.example.net".parse().unwrap(), None, None)
                .unwrap(),
            credential_header_bindings: Vec::new(),
        },
    ];
    policy
}

/// The containerd shim decodes this JSON and must produce exactly this
/// protobuf; its Go test reads both files.
#[cfg(feature = "serde")]
#[test]
fn network_policy_json_matches_shim_forward_rules_fixture() {
    let policy = shim_forward_rules_fixture_policy();
    let json = include_str!("../../../../../shim/testdata/network-policy-v1-forward-rules.json");
    let wire = include_bytes!("../../../../../shim/testdata/network-policy-v1-forward-rules.binpb");

    assert_eq!(
        serde_json::to_string_pretty(&policy).unwrap() + "\n",
        json,
        "regenerate shim/testdata/network-policy-v1-forward-rules.json from this policy"
    );
    assert_eq!(
        serde_json::from_str::<NetworkPolicyV1>(json).unwrap(),
        policy
    );
    assert_eq!(
        prost::Message::encode_to_vec(&proto::NetworkPolicyV1::from(&policy)),
        wire.as_slice(),
        "regenerate shim/testdata/network-policy-v1-forward-rules.binpb from this policy"
    );
}

#[test]
fn tls_interception_proto_unspecified_defaults_off_and_on_round_trips() {
    use prost::Message;

    let unspecified = proto::NetworkPolicyV1 {
        version: proto::NetworkPolicyVersion::V1.into(),
        egress_default_action: proto::EgressDefaultAction::Deny.into(),
        ..Default::default()
    };
    assert_eq!(
        NetworkPolicyV1::try_from(&unspecified)
            .unwrap()
            .tls_interception,
        TlsInterception::Off
    );
    assert_eq!(
        proto::NetworkPolicyV1::from(&NetworkPolicyV1::deny_all()).encode_to_vec(),
        [8, 1, 16, 2]
    );

    let mut on = NetworkPolicyV1::deny_all();
    on.tls_interception = TlsInterception::On;
    assert_eq!(
        NetworkPolicyV1::try_from(&proto::NetworkPolicyV1::from(&on)).unwrap(),
        on
    );
}

#[cfg(feature = "serde")]
#[test]
fn network_credential_policy_normalizes_optional_port_and_matches_safe_paths() {
    let omitted = r#"{
        "version":"v1",
        "egress":{"default_action":"allow"},
        "tls_interception":"on",
        "network_credential_rules":[{
            "rule_id":"api",
            "destination":{"exact_host":"API.Example.COM.","path_prefix":"/v1"},
            "credential_header_bindings":[{
                "header_name":"X-Api-Key",
                "credential_reference_id":"018f1e9d-7b7a-7d3a-8000-000000000002"
            },{
                "header_name":"Authorization",
                "credential_reference_id":"018f1e9d-7b7a-7d3a-8000-000000000001"
            }],
            "supported_http_methods":["POST","GET"]
        }]
    }"#;
    let explicit = omitted.replace(
        r#""exact_host":"API.Example.COM.","path_prefix""#,
        r#""exact_host":"API.Example.COM.","port":443,"path_prefix""#,
    );
    let omitted: NetworkPolicyV1 = serde_json::from_str(omitted).unwrap();
    let explicit: NetworkPolicyV1 = serde_json::from_str(&explicit).unwrap();

    assert_eq!(omitted, explicit);
    assert_eq!(
        serde_json::to_value(&omitted).unwrap()["network_credential_rules"][0]["destination"],
        serde_json::json!({"exact_host":"api.example.com","path_prefix":"/v1"})
    );
    let rule = &omitted.network_credential_rules[0];
    let destination = &rule.destination;
    assert!(destination.matches_path("/v1"));
    assert!(destination.matches_path("/v1/users"));
    assert!(!destination.matches_path("/v10"));
    assert!(!destination.matches_path("/v1/%2fadmin"));
    assert!(!destination.matches_path("/v1/../admin"));
    assert_eq!(
        rule.credential_header_bindings,
        [
            CredentialHeaderBindingV1 {
                header_name: "authorization".into(),
                credential_reference_id: "018f1e9d-7b7a-7d3a-8000-000000000001".parse().unwrap(),
            },
            CredentialHeaderBindingV1 {
                header_name: "x-api-key".into(),
                credential_reference_id: "018f1e9d-7b7a-7d3a-8000-000000000002".parse().unwrap(),
            },
        ]
    );
    assert_eq!(
        rule.supported_http_methods,
        [
            NetworkCredentialHttpMethodV1::Get,
            NetworkCredentialHttpMethodV1::Post,
        ]
    );
    assert_eq!(
        omitted
            .matching_network_credential_bindings(
                &"api.example.com".parse().unwrap(),
                443,
                "/v1/users",
                NetworkCredentialHttpMethodV1::Get,
            )
            .into_iter()
            .map(|binding| binding.credential_reference_id)
            .collect::<Vec<_>>(),
        [
            "018f1e9d-7b7a-7d3a-8000-000000000001"
                .parse::<uuid::Uuid>()
                .unwrap(),
            "018f1e9d-7b7a-7d3a-8000-000000000002"
                .parse::<uuid::Uuid>()
                .unwrap(),
        ]
    );
    assert_eq!(
        omitted
            .matching_network_credential_bindings(
                &"api.example.com".parse().unwrap(),
                443,
                "/v1/users",
                NetworkCredentialHttpMethodV1::Post,
            )
            .len(),
        2
    );
    assert!(
        omitted
            .matching_network_credential_bindings(
                &"api.example.com".parse().unwrap(),
                443,
                "/v10",
                NetworkCredentialHttpMethodV1::Get,
            )
            .is_empty()
    );
}

#[cfg(feature = "serde")]
#[test]
fn network_credential_policy_uses_rule_order_and_rejects_unsafe_headers_and_tls_off() {
    let base = serde_json::json!({
        "version":"v1",
        "egress":{"default_action":"allow"},
        "tls_interception":"on",
        "network_credential_rules":[{
            "rule_id":"one",
            "destination":{"exact_host":"api.example.com","path_prefix":"/v1"},
            "credential_header_bindings":[{
                "header_name":"authorization",
                "credential_reference_id":"018f1e9d-7b7a-7d3a-8000-000000000001"
            }],
            "supported_http_methods":["GET"]
        }]
    });
    let mut overlap = base.clone();
    let mut second = overlap["network_credential_rules"][0].clone();
    second["rule_id"] = "two".into();
    second["destination"]["path_prefix"] = "/v1/admin".into();
    second["credential_header_bindings"][0]["credential_reference_id"] =
        "018f1e9d-7b7a-7d3a-8000-000000000002".into();
    second["credential_header_bindings"]
        .as_array_mut()
        .unwrap()
        .push(serde_json::json!({
            "header_name":"x-api-key",
            "credential_reference_id":"018f1e9d-7b7a-7d3a-8000-000000000002"
        }));
    overlap["network_credential_rules"]
        .as_array_mut()
        .unwrap()
        .push(second);
    let overlap = serde_json::from_value::<NetworkPolicyV1>(overlap).unwrap();
    assert_eq!(
        overlap
            .matching_network_credential_bindings(
                &"api.example.com".parse().unwrap(),
                443,
                "/v1/admin",
                NetworkCredentialHttpMethodV1::Get,
            )
            .into_iter()
            .map(|binding| {
                (
                    binding.header_name.as_str(),
                    binding.credential_reference_id,
                )
            })
            .collect::<Vec<_>>(),
        [
            (
                "authorization",
                "018f1e9d-7b7a-7d3a-8000-000000000001".parse().unwrap(),
            ),
            (
                "x-api-key",
                "018f1e9d-7b7a-7d3a-8000-000000000002".parse().unwrap(),
            ),
        ]
    );

    let mut reserved = base.clone();
    reserved["network_credential_rules"][0]["credential_header_bindings"] = serde_json::json!([{
        "header_name":"host",
        "credential_reference_id":"018f1e9d-7b7a-7d3a-8000-000000000001"
    }]);
    serde_json::from_value::<NetworkPolicyV1>(reserved).unwrap_err();

    let mut duplicate = base.clone();
    duplicate["network_credential_rules"][0]["credential_header_bindings"] = serde_json::json!([{
        "header_name":"Authorization",
        "credential_reference_id":"018f1e9d-7b7a-7d3a-8000-000000000001"
    },{
        "header_name":"authorization",
        "credential_reference_id":"018f1e9d-7b7a-7d3a-8000-000000000002"
    }]);
    serde_json::from_value::<NetworkPolicyV1>(duplicate).unwrap_err();

    let mut off = base;
    off.as_object_mut().unwrap().remove("tls_interception");
    serde_json::from_value::<NetworkPolicyV1>(off).unwrap_err();
}

#[cfg(feature = "serde")]
#[test]
fn network_credential_policy_allows_disjoint_paths_and_normalizes_method_sets() {
    let mut policy = serde_json::json!({
        "version":"v1",
        "egress":{"default_action":"allow"},
        "tls_interception":"on",
        "network_credential_rules":[{
            "rule_id":"one",
            "destination":{"exact_host":"api.example.com","path_prefix":"/v1"},
            "credential_header_bindings":[{
                "header_name":"authorization",
                "credential_reference_id":"018f1e9d-7b7a-7d3a-8000-000000000001"
            }],
            "supported_http_methods":["GET"]
        },{
            "rule_id":"two",
            "destination":{"exact_host":"api.example.com","path_prefix":"/v2"},
            "credential_header_bindings":[{
                "header_name":"authorization",
                "credential_reference_id":"018f1e9d-7b7a-7d3a-8000-000000000002"
            }],
            "supported_http_methods":["GET"]
        }]
    });
    serde_json::from_value::<NetworkPolicyV1>(policy.clone()).unwrap();

    policy["network_credential_rules"][1]["supported_http_methods"] =
        serde_json::json!(["GET", "GET"]);
    let normalized = serde_json::from_value::<NetworkPolicyV1>(policy.clone()).unwrap();
    assert_eq!(
        normalized.network_credential_rules[1].supported_http_methods,
        [NetworkCredentialHttpMethodV1::Get]
    );

    for method in ["GET", "POST", "HEAD"] {
        policy["network_credential_rules"][1]["supported_http_methods"] =
            serde_json::json!([method]);
        let admitted = serde_json::from_value::<NetworkPolicyV1>(policy.clone()).unwrap();
        for requested in [http::Method::GET, http::Method::POST, http::Method::HEAD] {
            let expected_bindings = usize::from(requested.as_str() == method);
            let requested = NetworkCredentialHttpMethodV1::from_http(&requested).unwrap();
            let bindings = admitted.matching_network_credential_bindings(
                &"api.example.com".parse().unwrap(),
                443,
                "/v2/items",
                requested,
            );
            assert_eq!(bindings.len(), expected_bindings);
        }
    }

    policy["network_credential_rules"][1]["supported_http_methods"] = serde_json::json!(["TRACE"]);
    serde_json::from_value::<NetworkPolicyV1>(policy).unwrap_err();
}

#[test]
fn network_credential_policy_proto_round_trips_without_changing_legacy_bytes() {
    use prost::Message;

    let legacy = proto::NetworkPolicyV1::from(&NetworkPolicyV1::deny_all()).encode_to_vec();
    assert_eq!(legacy, [8, 1, 16, 2]);

    let mut policy = NetworkPolicyV1::allow_all();
    policy.tls_interception = TlsInterception::On;
    policy.network_credential_rules = vec![NetworkCredentialRuleV1 {
        rule_id: "api".into(),
        destination: NetworkCredentialDestinationV1::new(
            "api.example.com".parse().unwrap(),
            None,
            Some("/v1".into()),
        )
        .unwrap(),
        credential_header_bindings: vec![CredentialHeaderBindingV1 {
            header_name: "authorization".into(),
            credential_reference_id: "018f1e9d-7b7a-7d3a-8000-000000000001".parse().unwrap(),
        }],
        supported_http_methods: vec![
            NetworkCredentialHttpMethodV1::Get,
            NetworkCredentialHttpMethodV1::Post,
            NetworkCredentialHttpMethodV1::Head,
        ],
    }];
    let proto = proto::NetworkPolicyV1::from(&policy);
    assert_eq!(
        proto.network_credential_rules[0]
            .destination
            .as_ref()
            .unwrap()
            .port,
        None
    );
    assert_eq!(
        proto.network_credential_rules[0].supported_http_methods,
        [1, 2, 3]
    );
    assert_eq!(NetworkPolicyV1::try_from(&proto).unwrap(), policy);
    let mut unknown = proto.clone();
    unknown.network_credential_rules[0]
        .supported_http_methods
        .push(99);
    NetworkPolicyV1::try_from(&unknown).unwrap_err();

    #[derive(Clone, PartialEq, prost::Message)]
    struct LegacyNetworkPolicyV1 {
        #[prost(enumeration = "proto::NetworkPolicyVersion", tag = "1")]
        version: i32,
        #[prost(enumeration = "proto::EgressDefaultAction", tag = "2")]
        egress_default_action: i32,
        #[prost(message, repeated, tag = "3")]
        allow: Vec<proto::EgressDestinationV1>,
        #[prost(message, repeated, tag = "4")]
        deny: Vec<proto::EgressDestinationV1>,
        #[prost(enumeration = "proto::TlsInterception", tag = "5")]
        tls_interception: i32,
    }

    let encoded = proto.encode_to_vec();
    let decoded_by_legacy_reader = LegacyNetworkPolicyV1::decode(encoded.as_slice()).unwrap();
    assert_eq!(
        decoded_by_legacy_reader.version,
        proto::NetworkPolicyVersion::V1 as i32
    );
    assert_eq!(
        decoded_by_legacy_reader.egress_default_action,
        proto::EgressDefaultAction::Allow as i32
    );
    assert_eq!(
        decoded_by_legacy_reader.tls_interception,
        proto::TlsInterception::On as i32
    );
}

impl From<IpAddr> for EgressDestinationV1 {
    fn from(value: IpAddr) -> Self {
        Self::Ip(value)
    }
}

impl From<IpCidr> for EgressDestinationV1 {
    fn from(value: IpCidr) -> Self {
        Self::Cidr(value)
    }
}

#[cfg(feature = "serde")]
#[test]
fn interception_exemptions_round_trip_without_granting_egress() {
    let mut policy = NetworkPolicyV1::deny_all();
    policy.tls_interception = TlsInterception::On;
    policy.tls_interception_exemptions = vec![
        EgressDestinationV1::Ip("192.0.2.10".parse().unwrap()),
        EgressDestinationV1::Domain("sensor.example.test".parse().unwrap()),
    ];
    let json = serde_json::to_string(&policy).unwrap();
    assert_eq!(
        serde_json::from_str::<NetworkPolicyV1>(&json).unwrap(),
        policy
    );
    let wire = proto::NetworkPolicyV1::from(&policy);
    assert_eq!(NetworkPolicyV1::try_from(&wire).unwrap(), policy);
    assert!(
        !policy
            .egress_decision_for_ip("192.0.2.10".parse().unwrap())
            .is_allowed()
    );
    assert!(!policy.allows_domain("sensor.example.test"));
    assert_ne!(
        network_policy_hash(&policy),
        network_policy_hash(&NetworkPolicyV1 {
            tls_interception_exemptions: vec![],
            ..policy
        })
    );
}

#[test]
fn tls_exemptions_select_transport_by_destination() {
    let mut policy = NetworkPolicyV1::allow_all();
    policy.tls_interception = TlsInterception::On;
    policy.tls_interception_exemptions = vec![
        EgressDestinationV1::Domain("sensor.example.test".parse().unwrap()),
        EgressDestinationV1::Ip("192.0.2.10".parse().unwrap()),
        EgressDestinationV1::Cidr("198.51.100.0/24".parse().unwrap()),
        EgressDestinationV1::WildcardDomain("*.pinned.example.test".parse().unwrap()),
    ];
    for (ip, host, expected) in [
        (
            "203.0.113.10",
            Some("sensor.example.test"),
            TlsInterception::Off,
        ),
        ("192.0.2.10", None, TlsInterception::Off),
        (
            "192.0.2.10",
            Some("other.example.test"),
            TlsInterception::Off,
        ),
        ("198.51.100.10", None, TlsInterception::Off),
        (
            "203.0.113.10",
            Some("api.pinned.example.test"),
            TlsInterception::Off,
        ),
        (
            "203.0.113.10",
            Some("other.example.test"),
            TlsInterception::On,
        ),
        (
            "203.0.113.10",
            Some("sensor.example.test.attacker.test"),
            TlsInterception::On,
        ),
        ("203.0.113.10", None, TlsInterception::On),
    ] {
        let host = host.map(|host| host.parse().unwrap());
        assert_eq!(
            policy.tls_interception_for(ip.parse().unwrap(), host.as_ref()),
            expected
        );
    }
}

/// The API returns this JSON in a sandbox's network-policy status, and
/// sandbox-teardown's observed-state read decodes the same shape.
#[cfg(feature = "serde")]
#[test]
fn network_policy_condition_json_names_its_type_and_keeps_absent_fields() {
    let json = r#"{"type":"Applied","status":"True","reason":null,"message":null,"last_transition_at":"2026-01-02T03:04:05Z"}"#;
    let condition = NetworkPolicyCondition {
        condition_type: "Applied".to_owned(),
        status: "True".to_owned(),
        last_transition_at: Some("2026-01-02T03:04:05Z".to_owned()),
        ..NetworkPolicyCondition::default()
    };

    assert_eq!(serde_json::to_string(&condition).unwrap(), json);
    assert_eq!(
        serde_json::from_str::<NetworkPolicyCondition>(json).unwrap(),
        condition
    );
}

/// Stored policy shapes whose bytes must not change when the schema grows.
#[cfg(feature = "serde")]
fn compatibility_policies() -> Vec<(&'static str, NetworkPolicyV1)> {
    let mut exemptions_and_credentials = NetworkPolicyV1::allow_all();
    exemptions_and_credentials.tls_interception = TlsInterception::On;
    exemptions_and_credentials.tls_interception_exemptions = vec![
        EgressDestinationV1::Cidr("198.51.100.0/24".parse().unwrap()),
        EgressDestinationV1::Domain("cdn.example.test".parse().unwrap()),
    ];
    exemptions_and_credentials.network_credential_rules = vec![NetworkCredentialRuleV1 {
        rule_id: "api".into(),
        destination: NetworkCredentialDestinationV1::new(
            "api.example.com".parse().unwrap(),
            None,
            None,
        )
        .unwrap(),
        credential_header_bindings: vec![CredentialHeaderBindingV1 {
            header_name: "authorization".into(),
            credential_reference_id: "018f1e9d-7b7a-7d3a-8000-000000000001".parse().unwrap(),
        }],
        supported_http_methods: vec![NetworkCredentialHttpMethodV1::Get],
    }];
    vec![
        ("deny_all", NetworkPolicyV1::deny_all()),
        ("allow_all", NetworkPolicyV1::allow_all()),
        ("shim_fixture", shim_fixture_policy()),
        ("exemptions_and_credentials", exemptions_and_credentials),
    ]
}

/// Each entry is the policy hash and the SHA-256 of its protobuf encoding,
/// recorded before `egress.forward_rules` existed.
#[cfg(feature = "serde")]
#[test]
fn existing_policy_shapes_keep_their_bytes() {
    use prost::Message;
    use sha2::Digest;

    let actual = compatibility_policies()
        .into_iter()
        .map(|(name, policy)| {
            let proto = proto::NetworkPolicyV1::from(&policy).encode_to_vec();
            (
                name,
                network_policy_hash(&policy),
                hex::encode(sha2::Sha256::digest(proto)),
            )
        })
        .collect::<Vec<_>>();
    let expected = [
        (
            "deny_all",
            "dd5502196868b187f6af7595127426118377be9933dc8a666d2d2cc4debe5843",
            "f92048cfb1a10368bd183d3af4f21515a5c26aa8f3b6c46eab178dc28d47d152",
        ),
        (
            "allow_all",
            "7e9bf786ae525d1c2143aa2b372fb0a79ac0157000aae2722e29c8c934342d1b",
            "8fe546efcd4214f28b1f61e7af7c4556c71fb30268334100adffe877796bf150",
        ),
        (
            "shim_fixture",
            "04a5df15a25a832b46fbe18e5d831d9e372d2ee1096883b2f9cc083559226092",
            "abc0d59276695ec3dbbee4b059a355ba9d30c5fa777dce9f3340d61cda899b6c",
        ),
        (
            "exemptions_and_credentials",
            "099fa61e5c799e74402e7356ddcc48c23f8aad5d4998a263d84734bacc23d44e",
            "d0b445a5123f558f72d54e7741a4a09188c7b96cd1d255f55a71808f29d3c58c",
        ),
    ];
    assert_eq!(actual.len(), expected.len());
    for ((name, hash, proto), (expected_name, expected_hash, expected_proto)) in
        actual.iter().zip(expected)
    {
        assert_eq!(*name, expected_name);
        assert_eq!(hash, expected_hash, "{name}: network_policy_hash changed");
        assert_eq!(proto, expected_proto, "{name}: protobuf bytes changed");
    }
}

#[test]
fn effective_ref_names_its_digest() {
    let digest = "ab".repeat(32);
    let cluster = EffectiveNetworkPolicyRef::cluster(
        EffectiveNetworkPolicyRefScope::Template,
        "template-1",
        3,
        &digest,
    )
    .unwrap();
    let local =
        EffectiveNetworkPolicyRef::local(EffectiveNetworkPolicyRefScope::Sandbox, "sbx-1", &digest)
            .unwrap();
    assert_eq!(cluster.sha256(), Some(digest.as_str()));
    assert_eq!(local.sha256(), Some(digest.as_str()));
    assert_eq!(EffectiveNetworkPolicyRef::no_identity().sha256(), None);

    let upper = digest.to_ascii_uppercase();
    let parsed = format!("local:sandbox:sbx-1:sha256:{upper}")
        .parse::<EffectiveNetworkPolicyRef>()
        .unwrap();
    assert_eq!(parsed.sha256(), Some(digest.as_str()));
}

/// Sandbox Manager hashes the policy it holds; the gateway hashes the policy
/// it decodes from the protobuf Sandbox Manager sends. The two must agree.
#[cfg(feature = "serde")]
#[test]
fn policy_hash_survives_the_host_control_round_trip() {
    let mut policies = compatibility_policies();
    policies.push(("forward_rules", shim_forward_rules_fixture_policy()));
    for (name, policy) in policies {
        let decoded = NetworkPolicyV1::try_from(&proto::NetworkPolicyV1::from(&policy)).unwrap();
        assert_eq!(
            network_policy_hash(&decoded),
            network_policy_hash(&policy),
            "{name}: the hash changed across the protobuf round trip"
        );
    }
}

/// One valid forward rule: interception on, the destination allowed by a
/// domain rule, and a target that is neither a destination nor exempt.
fn forward_rule_policy() -> NetworkPolicyV1 {
    let mut policy = NetworkPolicyV1::deny_all();
    policy.tls_interception = TlsInterception::On;
    policy.egress.allow =
        vec![EgressDestinationV1::Domain("api.example.test".parse().unwrap()).into()];
    policy.egress.forward_rules = vec![EgressForwardRuleV1 {
        rule_id: "r1".into(),
        destination: NetworkCredentialDestinationV1::new(
            "api.example.test".parse().unwrap(),
            None,
            None,
        )
        .unwrap(),
        target: EgressForwardTargetV1::new(
            "proxy.example.net".parse().unwrap(),
            Some(8443),
            Some("/in".into()),
        )
        .unwrap(),
        credential_header_bindings: vec![CredentialHeaderBindingV1 {
            header_name: "authorization".into(),
            credential_reference_id: "00000000-0000-4000-8000-000000000001".parse().unwrap(),
        }],
    }];
    policy
}

#[cfg(feature = "serde")]
#[test]
fn explicit_empty_forward_rules_are_omitted() {
    let decoded: NetworkPolicyV1 = serde_json::from_str(
        r#"{"version":"v1","egress":{"default_action":"deny","forward_rules":[]}}"#,
    )
    .unwrap();
    assert_eq!(decoded, NetworkPolicyV1::deny_all());
    let rendered = serde_json::to_string(&decoded).unwrap();
    assert!(!rendered.contains("forward_rules"), "{rendered}");
    assert_eq!(
        rendered,
        serde_json::to_string(&NetworkPolicyV1::deny_all()).unwrap()
    );
}

#[cfg(feature = "serde")]
#[test]
fn forward_rules_round_trip_json() {
    let policy = forward_rule_policy();
    let json = serde_json::to_string(&policy).unwrap();
    assert!(json.contains(r#""egress":{"#), "{json}");
    assert!(json.contains(r#""forward_rules":[{"#), "{json}");
    assert!(json.contains(r#""port":8443"#), "{json}");
    assert_eq!(
        serde_json::from_str::<NetworkPolicyV1>(&json).unwrap(),
        policy
    );
}

#[test]
fn forward_rules_round_trip_proto() {
    let policy = forward_rule_policy();
    let proto = proto::NetworkPolicyV1::from(&policy);
    assert_eq!(proto.egress_forward_rules.len(), 1);
    assert_eq!(NetworkPolicyV1::try_from(&proto).unwrap(), policy);
    assert!(policy.has_egress_forward_rules());
    assert!(!NetworkPolicyV1::deny_all().has_egress_forward_rules());
}

/// The default target port is left out on the wire, as it is in JSON, so the
/// shim's decoding of the JSON matches this encoding exactly.
#[test]
fn forward_rule_default_target_port_encodes_as_zero() {
    let mut policy = forward_rule_policy();
    policy.egress.forward_rules[0].target =
        EgressForwardTargetV1::new("proxy.example.net".parse().unwrap(), None, None).unwrap();
    let proto = proto::NetworkPolicyV1::from(&policy);
    assert_eq!(
        proto.egress_forward_rules[0].target.as_ref().unwrap().port,
        0
    );
    assert_eq!(NetworkPolicyV1::try_from(&proto).unwrap(), policy);
}

#[cfg(feature = "serde")]
#[test]
fn forward_rule_rejects_unknown_fields() {
    let value = serde_json::to_value(forward_rule_policy()).unwrap();
    for mutate in [
        (|v: &mut serde_json::Value| v["egress"]["forward_rules"][0]["extra"] = 1.into())
            as fn(&mut serde_json::Value),
        |v| v["egress"]["forward_rules"][0]["target"]["extra"] = 1.into(),
        |v| v["egress"]["forward_rulez"] = serde_json::json!([]),
    ] {
        let mut candidate = value.clone();
        mutate(&mut candidate);
        assert!(
            serde_json::from_value::<NetworkPolicyV1>(candidate.clone()).is_err(),
            "accepted {candidate}"
        );
    }
}

/// Both decoders must reject the policy with the same validation error.
#[cfg(feature = "serde")]
fn assert_rejected(policy: &NetworkPolicyV1, expected: NetworkPolicyValidationError) {
    let expected = expected.to_string();
    let json = serde_json::to_string(policy).unwrap();
    let json_error = serde_json::from_str::<NetworkPolicyV1>(&json)
        .unwrap_err()
        .to_string();
    assert!(json_error.contains(&expected), "JSON error: {json_error}");
    let proto_error = NetworkPolicyV1::try_from(&proto::NetworkPolicyV1::from(policy))
        .unwrap_err()
        .to_string();
    assert!(
        proto_error.contains(&expected),
        "protobuf error: {proto_error}"
    );
}

#[cfg(feature = "serde")]
fn decodes(policy: &NetworkPolicyV1) -> NetworkPolicyV1 {
    let json = serde_json::to_string(policy).unwrap();
    let decoded = serde_json::from_str::<NetworkPolicyV1>(&json).unwrap();
    assert_eq!(
        NetworkPolicyV1::try_from(&proto::NetworkPolicyV1::from(policy)).unwrap(),
        decoded
    );
    decoded
}

fn forward_rule(rule_id: &str, host: &str, port: Option<u32>, target: &str) -> EgressForwardRuleV1 {
    EgressForwardRuleV1 {
        rule_id: rule_id.into(),
        destination: NetworkCredentialDestinationV1::new(host.parse().unwrap(), port, None)
            .unwrap(),
        target: EgressForwardTargetV1::new(target.parse().unwrap(), None, None).unwrap(),
        credential_header_bindings: Vec::new(),
    }
}

#[cfg(feature = "serde")]
#[test]
fn forward_rules_require_tls_interception() {
    let mut policy = forward_rule_policy();
    policy.tls_interception = TlsInterception::Off;
    assert_rejected(
        &policy,
        NetworkPolicyValidationError::ForwardRulesRequireTlsInterception,
    );
}

#[cfg(feature = "serde")]
#[test]
fn forward_rule_destination_path_prefix_unsupported() {
    let mut policy = forward_rule_policy();
    policy.egress.forward_rules[0].destination.path_prefix = Some("/v1".into());
    assert_rejected(
        &policy,
        NetworkPolicyValidationError::ForwardRuleDestinationPathPrefixUnsupported,
    );
}

#[cfg(feature = "serde")]
#[test]
fn forward_rule_destination_must_be_resolvable() {
    let mut policy = forward_rule_policy();
    policy.egress.allow.clear();
    assert_rejected(
        &policy,
        NetworkPolicyValidationError::ForwardRuleDestinationNotAllowed("api.example.test".into()),
    );

    policy.egress.default_action = EgressDefaultAction::Allow;
    decodes(&policy);
    policy.egress.deny = vec![EgressDestinationV1::Domain(
        "api.example.test".parse().unwrap(),
    )];
    assert_rejected(
        &policy,
        NetworkPolicyValidationError::ForwardRuleDestinationNotAllowed("api.example.test".into()),
    );
}

#[cfg(feature = "serde")]
#[test]
fn forward_rule_ids_are_nonempty_and_unique() {
    let mut policy = forward_rule_policy();
    policy.egress.forward_rules[0].rule_id.clear();
    assert_rejected(&policy, NetworkPolicyValidationError::InvalidForwardRuleId);

    let mut policy = forward_rule_policy();
    policy
        .egress
        .allow
        .push(EgressDestinationV1::Domain("files.example.test".parse().unwrap()).into());
    policy.egress.forward_rules.push(forward_rule(
        "r1",
        "files.example.test",
        None,
        "proxy.example.net",
    ));
    assert_rejected(
        &policy,
        NetworkPolicyValidationError::DuplicateForwardRuleId("r1".into()),
    );
}

#[cfg(feature = "serde")]
#[test]
fn forward_rule_destinations_are_unique() {
    let mut policy = forward_rule_policy();
    policy.egress.forward_rules.push(forward_rule(
        "r2",
        "api.example.test",
        Some(8443),
        "proxy.example.net",
    ));
    decodes(&policy);
    policy.egress.forward_rules.push(forward_rule(
        "r3",
        "api.example.test",
        None,
        "proxy.example.net",
    ));
    assert_rejected(
        &policy,
        NetworkPolicyValidationError::DuplicateForwardRuleDestination(
            "api.example.test:443".into(),
        ),
    );
}

#[cfg(feature = "serde")]
#[test]
fn forward_rule_target_is_not_a_destination() {
    let mut policy = forward_rule_policy();
    policy
        .egress
        .allow
        .push(EgressDestinationV1::Domain("proxy.example.net".parse().unwrap()).into());
    policy.egress.forward_rules.push(forward_rule(
        "r2",
        "proxy.example.net",
        None,
        "other.example.net",
    ));
    assert_rejected(
        &policy,
        NetworkPolicyValidationError::ForwardRuleTargetIsDestination("proxy.example.net".into()),
    );
}

#[cfg(feature = "serde")]
#[test]
fn forward_rule_destination_has_no_credential_rule() {
    let mut policy = forward_rule_policy();
    policy.network_credential_rules = vec![NetworkCredentialRuleV1 {
        rule_id: "credential".into(),
        destination: NetworkCredentialDestinationV1::new(
            "api.example.test".parse().unwrap(),
            Some(8443),
            None,
        )
        .unwrap(),
        credential_header_bindings: vec![CredentialHeaderBindingV1 {
            header_name: "authorization".into(),
            credential_reference_id: "00000000-0000-4000-8000-000000000002".parse().unwrap(),
        }],
        supported_http_methods: vec![NetworkCredentialHttpMethodV1::Get],
    }];
    assert_rejected(
        &policy,
        NetworkPolicyValidationError::ForwardRuleDestinationHasCredentialRule(
            "api.example.test".into(),
        ),
    );
}

#[cfg(feature = "serde")]
#[test]
fn forward_rule_destination_is_not_exempt() {
    for exemption in [
        EgressDestinationV1::Domain("api.example.test".parse().unwrap()),
        EgressDestinationV1::WildcardDomain("*.example.test".parse().unwrap()),
    ] {
        let mut policy = forward_rule_policy();
        policy.tls_interception_exemptions = vec![exemption];
        assert_rejected(
            &policy,
            NetworkPolicyValidationError::ForwardRuleDestinationExempt("api.example.test".into()),
        );
    }
    let mut policy = forward_rule_policy();
    policy.tls_interception_exemptions = vec![EgressDestinationV1::Domain(
        "cdn.example.org".parse().unwrap(),
    )];
    decodes(&policy);
}

#[cfg(feature = "serde")]
#[test]
fn two_label_wildcards_decode_as_egress_rules_but_not_as_tls_exemptions() {
    let wildcard = || EgressDestinationV1::WildcardDomain("*.*.svc.example.test".parse().unwrap());
    let mut policy = NetworkPolicyV1::deny_all();
    policy.egress.allow = vec![wildcard().into()];
    policy.egress.deny = vec![wildcard()];
    assert_eq!(decodes(&policy), policy);

    policy.tls_interception = TlsInterception::On;
    policy.tls_interception_exemptions = vec![wildcard()];
    assert_rejected(
        &policy,
        NetworkPolicyValidationError::TwoLabelWildcardExemption("*.*.svc.example.test".into()),
    );
}

#[cfg(feature = "serde")]
#[test]
fn forward_rules_reject_address_exemptions() {
    for exemption in [
        EgressDestinationV1::Ip("198.51.100.7".parse().unwrap()),
        EgressDestinationV1::Cidr("198.51.100.0/24".parse().unwrap()),
    ] {
        let mut policy = forward_rule_policy();
        policy.tls_interception_exemptions = vec![exemption];
        assert_rejected(
            &policy,
            NetworkPolicyValidationError::ForwardRulesWithAddressExemption,
        );
    }
}

#[cfg(feature = "serde")]
#[test]
fn forward_rule_bindings_are_normalized() {
    let mut policy = forward_rule_policy();
    policy.egress.forward_rules[0].credential_header_bindings[0].header_name =
        "Authorization".into();
    let decoded = decodes(&policy);
    assert_eq!(
        decoded.egress.forward_rules[0].credential_header_bindings[0].header_name,
        "authorization"
    );

    policy.egress.forward_rules[0].credential_header_bindings[0].header_name =
        "x-space-sandbox-id".into();
    assert_rejected(
        &policy,
        NetworkPolicyValidationError::ReservedNetworkCredentialHeaderName(
            "x-space-sandbox-id".into(),
        ),
    );

    policy.egress.forward_rules[0]
        .credential_header_bindings
        .clear();
    decodes(&policy);
}

#[cfg(feature = "serde")]
#[test]
fn forward_target_host_rejects_address_literals() {
    for host in [
        "192.0.2.7",
        "127.1",
        "10.0.0.1.",
        "127.0x1",
        "0x7f.0x1",
        "a.0XFF",
    ] {
        assert!(
            matches!(
                EgressForwardTargetV1::new(host.parse().unwrap(), None, None),
                Err(NetworkPolicyValidationError::InvalidForwardTargetHost(_))
            ),
            "accepted {host}"
        );
    }
    let mut policy = forward_rule_policy();
    let mut value = serde_json::to_value(&policy).unwrap();
    value["egress"]["forward_rules"][0]["target"]["host"] = "API.Example.COM.".into();
    policy = serde_json::from_value(value).unwrap();
    assert_eq!(
        policy.egress.forward_rules[0].target.host.as_str(),
        "api.example.com"
    );
}

#[test]
fn forward_target_path_prefix_rejects_unsafe_forms() {
    let target = |path: &str| {
        EgressForwardTargetV1::new(
            "proxy.example.net".parse().unwrap(),
            None,
            Some(path.into()),
        )
    };
    let too_long = format!("/{}", "a".repeat(MAX_NETWORK_CREDENTIAL_PATH_PREFIX_BYTES));
    for path in [
        "in",
        "/in?x",
        "/in#x",
        "/in\r\nx-forwarded-host: other",
        "/a b",
        "/a\0b",
        "/a/../b",
        "/./a",
        "//a",
        "/a\\b",
        "/%2e%2e",
        "/caf\u{e9}",
        too_long.as_str(),
    ] {
        assert!(
            matches!(
                target(path),
                Err(NetworkPolicyValidationError::InvalidForwardTargetPathPrefix)
            ),
            "accepted {path:?}"
        );
    }
    for path in ["/", "/in", "/in/", "/v1/a-b_c.d~e"] {
        assert!(target(path).is_ok(), "rejected {path:?}");
    }
}

#[cfg(feature = "serde")]
#[test]
fn forward_rules_are_capped() {
    let mut policy = forward_rule_policy();
    policy.egress.default_action = EgressDefaultAction::Allow;
    policy.egress.forward_rules = (0..MAX_EGRESS_FORWARD_RULES)
        .map(|index| {
            forward_rule(
                &format!("r{index}"),
                &format!("h{index}.example.test"),
                None,
                "proxy.example.net",
            )
        })
        .collect();
    decodes(&policy);
    policy.egress.forward_rules.push(forward_rule(
        "over",
        "over.example.test",
        None,
        "proxy.example.net",
    ));
    assert_rejected(&policy, NetworkPolicyValidationError::TooManyForwardRules);
}

#[test]
fn proto_forward_rules_are_validated() {
    let mut policy = forward_rule_policy();
    policy.tls_interception = TlsInterception::Off;
    let error = NetworkPolicyV1::try_from(&proto::NetworkPolicyV1::from(&policy)).unwrap_err();
    assert!(
        matches!(
            error,
            NetworkPolicyProtoError::InvalidEgressForwardRules { .. }
        ),
        "{error}"
    );
}

/// A rule's own failure names that rule; a failure of the whole list names
/// no rule.
#[test]
fn proto_forward_rule_errors_name_the_rule() {
    let mut policy = forward_rule_policy();
    policy.egress.forward_rules.push(forward_rule(
        "r2",
        "api.example.test",
        None,
        "other.example.net",
    ));
    let error = NetworkPolicyV1::try_from(&proto::NetworkPolicyV1::from(&policy)).unwrap_err();
    assert!(
        matches!(
            error,
            NetworkPolicyProtoError::InvalidEgressForwardRule { index: 1, .. }
        ),
        "{error}"
    );
    policy.egress.forward_rules[1].destination.port = 8443;
    policy.egress.forward_rules[1].target = policy.egress.forward_rules[0].target.clone();
    policy.egress.forward_rules[1].credential_header_bindings = vec![CredentialHeaderBindingV1 {
        header_name: "x-space-forbidden".into(),
        credential_reference_id: "00000000-0000-4000-8000-000000000002".parse().unwrap(),
    }];
    let error = NetworkPolicyV1::try_from(&proto::NetworkPolicyV1::from(&policy)).unwrap_err();
    assert!(
        matches!(
            error,
            NetworkPolicyProtoError::InvalidEgressForwardRule { index: 1, .. }
        ),
        "{error}"
    );
}

#[cfg(feature = "serde")]
#[test]
fn forward_rule_id_is_visible_ascii_within_the_limit() {
    let too_long = "a".repeat(MAX_FORWARD_RULE_ID_BYTES + 1);
    for rule_id in ["a b", "a\0b", "caf\u{e9}", too_long.as_str()] {
        let mut policy = forward_rule_policy();
        policy.egress.forward_rules[0].rule_id = rule_id.into();
        assert_rejected(&policy, NetworkPolicyValidationError::InvalidForwardRuleId);
    }
    let mut policy = forward_rule_policy();
    policy.egress.forward_rules[0].rule_id = "a".repeat(MAX_FORWARD_RULE_ID_BYTES);
    decodes(&policy);
}

#[test]
fn detects_two_label_wildcard_domains_in_allow_and_deny() {
    assert!(!NetworkPolicyV1::deny_all().has_two_label_wildcard_domains());
    let single_label = NetworkPolicyV1 {
        egress: EgressPolicyV1::new(
            EgressDefaultAction::Deny,
            vec![EgressDestinationV1::WildcardDomain(
                "*.example.com".parse().unwrap(),
            )],
            vec![EgressDestinationV1::Domain(
                "a.example.com".parse().unwrap(),
            )],
        )
        .unwrap(),
        ..NetworkPolicyV1::deny_all()
    };
    assert!(!single_label.has_two_label_wildcard_domains());

    let allow_two_label = NetworkPolicyV1 {
        egress: EgressPolicyV1::new(
            EgressDefaultAction::Deny,
            vec![EgressDestinationV1::WildcardDomain(
                "*.*.example.com".parse().unwrap(),
            )],
            vec![],
        )
        .unwrap(),
        ..NetworkPolicyV1::deny_all()
    };
    assert!(allow_two_label.has_two_label_wildcard_domains());

    let deny_two_label = NetworkPolicyV1 {
        egress: EgressPolicyV1::new(
            EgressDefaultAction::Allow,
            vec![],
            vec![EgressDestinationV1::WildcardDomain(
                "*.*.example.com".parse().unwrap(),
            )],
        )
        .unwrap(),
        ..NetworkPolicyV1::allow_all()
    };
    assert!(deny_two_label.has_two_label_wildcard_domains());
}
