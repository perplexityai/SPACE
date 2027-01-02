use super::*;

#[test]
fn numeric_peer_requires_both_policies_and_platform_admission() {
    use TcpAdmissionError::{Denied, Unsupported};
    let allow = NetworkPolicyV1::allow_all();
    let deny = NetworkPolicyV1::deny_all();
    let profiles =
        EgressProfiles::from_config(r#"{"service":{"allow":[{"ip":"192.0.2.1","ports":"443"}]}}"#)
            .unwrap();
    let peer = "192.0.2.1:443".parse().unwrap();
    let selected = profiles
        .selected(&profiles.select(Some("+service"), true).unwrap())
        .unwrap();
    let project = |org, replacement: Option<NetworkPolicyV1>| {
        selected.bounded(org, replacement.as_ref().unwrap_or(&deny))
    };
    let scoped = project(&allow, None);
    assert_eq!(scoped.authorize_tcp(peer), Ok(()));
    assert_eq!(
        scoped.authorize_tcp("192.0.2.1:80".parse().unwrap()),
        Err(Denied)
    );
    for replacement in [None, Some(allow.clone())] {
        assert_eq!(project(&deny, replacement).authorize_tcp(peer), Err(Denied));
    }
    let wide = project(&allow, Some(allow.clone()));
    for addr in [
        "127.0.0.1:443",
        "192.0.2.1:0",
        "224.0.0.1:80",
        "169.254.0.21:443",
    ] {
        assert_eq!(wide.authorize_tcp(addr.parse().unwrap()), Err(Denied));
    }
    let mut tls = allow.clone();
    tls.tls_interception = pplx_space_net_common::TlsInterception::On;
    assert_eq!(project(&tls, None).authorize_tcp(peer), Err(Unsupported));
    assert_eq!(
        project(&allow, Some(tls.clone())).authorize_tcp(peer),
        Err(Unsupported)
    );
}

#[test]
fn service_projection_is_not_direct_admission() {
    let profiles =
        EgressProfiles::from_config(r#"{"service":{"allow":[{"ip":"192.0.2.1","ports":"443"}]}}"#)
            .unwrap();
    let org = NetworkPolicyV1::allow_all();
    let base = NetworkPolicyV1::deny_all();
    let peer = "192.0.2.53:8443".parse().unwrap();
    let add_dns = |mut rules: Vec<EgressAllowV1>| {
        rules.push(EgressDestinationV1::Cidr("192.0.2.53/32".parse().unwrap()).into());
        rules
    };
    assert!(
        profiles
            .compose(&base, add_dns)
            .egress_decision_for_socket(peer, false)
            .is_allowed()
    );
    let direct = profiles
        .selected(&profiles.select(Some("+service"), true).unwrap())
        .unwrap()
        .bounded(&org, &base);
    assert_eq!(
        direct.authorize_tcp("192.0.2.53:8443".parse().unwrap()),
        Err(TcpAdmissionError::Denied)
    );
}

#[test]
fn projection_preserves_inheritance_replacement_and_exemption_order() {
    use pplx_space_net_common::TlsInterception;
    let empty = EgressProfiles::default();
    let profiles = EgressProfiles::from_config(
        r#"{"audit":{"allow":[{"domain":"audit.example.test"}],"tls_interception_exemptions":[{"domain":"audit.example.test"}]}}"#,
    ).unwrap();
    let exemptions =
        TlsInterceptionExemptions::from_config(r#"[{"domain":"relay.example.test"}]"#).unwrap();
    let mut template = NetworkPolicyV1::deny_all();
    template.tls_interception = TlsInterception::On;
    let project = |selected: &EgressProfiles, tenant, configured: bool| {
        selected
            .project_override(
                tenant,
                Some(&template),
                configured.then_some(&exemptions),
                dns_resolver_allows,
            )
            .unwrap()
    };
    assert_eq!(project(&empty, None, false), None);
    let replacement = NetworkPolicyV1::allow_all();
    assert_eq!(
        project(&empty, Some(replacement.clone()), true),
        Some(replacement)
    );
    let projected = project(&profiles, None, true).unwrap();
    assert_eq!(
        serde_json::to_value(&projected.tls_interception_exemptions).unwrap(),
        serde_json::json!([{"domain":"audit.example.test"},{"domain":"relay.example.test"}])
    );
    assert!(projected.allows_domain("audit.example.test"));
    assert!(!projected.allows_domain("relay.example.test"));
    assert_eq!(
        project(&profiles, Some(projected.clone()), true),
        Some(projected)
    );
    profiles
        .project_override(None, None, Some(&exemptions), dns_resolver_allows)
        .unwrap_err();
}

/// Stands in for the caller's resolver step: the ECW resolvers, as
/// `/32` CIDRs, when no destination already covers them. api's
/// `composition_with_the_ecw_resolvers_is_idempotent` repeats the resolver and
/// idempotence checks below with the real step.
fn dns_resolver_allows(mut allow: Vec<EgressAllowV1>) -> Vec<EgressAllowV1> {
    for resolver in ["8.8.8.8", "1.1.1.1"] {
        if !allow
            .iter()
            .any(|allow| allow.destination().matches_ip(resolver.parse().unwrap()))
        {
            allow.push(EgressDestinationV1::Cidr(format!("{resolver}/32").parse().unwrap()).into());
        }
    }
    allow
}

#[rstest::rstest]
#[case(false)]
#[case(true)]
fn composition_preserves_policy_and_deny_precedence(#[case] exemptions_enabled: bool) {
    let destinations = serde_json::json!([
        {"ip":"192.0.2.10"}, {"ip":"192.0.2.11"},
        {"cidr":"203.0.113.0/25"}, {"cidr":"2001:db8:1234::/56"},
        {"ip":"169.254.169.254"}, {"domain":"denied.example.test"},
        {"domain":"sensor.example.test"}
    ]);
    let egress = EgressProfiles::from_config(
        &serde_json::json!({
            "sensor": {"allow": destinations, "tls_interception_exemptions":
                if exemptions_enabled { destinations.clone() } else { serde_json::json!([]) }}
        })
        .to_string(),
    )
    .unwrap();
    egress
        .compose_override(None, None, dns_resolver_allows)
        .unwrap_err();
    for default_action in [EgressDefaultAction::Deny, EgressDefaultAction::Allow] {
        let base = NetworkPolicyV1 {
            version: Default::default(),
            tls_interception: pplx_space_net_common::TlsInterception::On,
            tls_interception_exemptions: Vec::new(),
            network_credential_rules: Vec::new(),
            egress: pplx_space_net_common::EgressPolicyV1::new(
                default_action,
                vec![EgressDestinationV1::Domain("user.example".parse().unwrap())],
                vec![
                    EgressDestinationV1::Ip("192.0.2.10".parse().unwrap()),
                    EgressDestinationV1::Ip("203.0.113.10".parse().unwrap()),
                    EgressDestinationV1::Ip("2001:db8:1234::10".parse().unwrap()),
                    EgressDestinationV1::Domain("denied.example.test".parse().unwrap()),
                ],
            )
            .unwrap(),
        };

        let composed = egress.compose(&base, dns_resolver_allows);
        assert_eq!(
            serde_json::to_value(&composed)
                .unwrap()
                .get("tls_interception_exemptions")
                .is_some(),
            exemptions_enabled,
            "disabled composition must preserve the legacy serialized policy shape"
        );
        let expected_interception = if exemptions_enabled {
            pplx_space_net_common::TlsInterception::Off
        } else {
            pplx_space_net_common::TlsInterception::On
        };

        for (allowed, denied, outside) in [
            ("203.0.113.11", "203.0.113.10", "203.0.113.128"),
            (
                "2001:db8:1234::11",
                "2001:db8:1234::10",
                "2001:db8:1234:100::1",
            ),
        ] {
            let allowed = allowed.parse().unwrap();
            assert!(composed.egress_decision_for_ip(allowed).is_allowed());
            assert!(
                !composed
                    .egress_decision_for_ip(denied.parse().unwrap())
                    .is_allowed()
            );
            assert_eq!(
                composed.tls_interception_for(allowed, None),
                expected_interception
            );
            let outside = outside.parse().unwrap();
            assert_eq!(
                composed.egress_decision_for_ip(outside).is_allowed(),
                default_action == EgressDefaultAction::Allow
            );
            assert_eq!(
                composed.tls_interception_for(outside, None),
                pplx_space_net_common::TlsInterception::On
            );
        }
        assert!(composed.allows_domain("user.example"));
        assert!(composed.allows_domain("sensor.example.test"));
        assert!(
            composed
                .egress_decision_for_ip("192.0.2.11".parse().unwrap())
                .is_allowed()
        );
        assert!(
            !composed
                .egress_decision_for_ip("192.0.2.10".parse().unwrap())
                .is_allowed()
        );
        assert!(
            !composed
                .egress_decision_for_ip("169.254.169.254".parse().unwrap())
                .is_allowed()
        );
        assert!(!composed.allows_domain("denied.example.test"));
        assert_eq!(composed.tls_interception, base.tls_interception);
        assert_eq!(
            composed.tls_interception_for("192.0.2.11".parse().unwrap(), None),
            expected_interception
        );
        assert_eq!(
            composed.tls_interception_for(
                "198.51.100.10".parse().unwrap(),
                Some(&"sensor.example.test".parse().unwrap())
            ),
            expected_interception
        );
        assert_eq!(
            composed.tls_interception_for(
                "198.51.100.10".parse().unwrap(),
                Some(&"user.example".parse().unwrap())
            ),
            pplx_space_net_common::TlsInterception::On
        );
        assert_eq!(
            composed.tls_interception_for("8.8.8.8".parse().unwrap(), None),
            pplx_space_net_common::TlsInterception::On
        );
        assert_eq!(composed.default_action(), default_action);
        assert_eq!(
            composed
                .egress_decision_for_ip("198.51.100.10".parse().unwrap())
                .is_allowed(),
            default_action == EgressDefaultAction::Allow
        );
        assert!(["8.8.8.8", "1.1.1.1"].iter().all(|resolver| {
            composed
                .egress_decision_for_ip(resolver.parse().unwrap())
                .is_allowed()
        }));
        assert_eq!(egress.compose(&composed, dns_resolver_allows), composed);
        let disabled = EgressProfiles::from_config(
            r#"{"sensor":{"allow":[{"domain":"sensor.example.test"}]}}"#,
        )
        .unwrap();
        assert_eq!(disabled.compose(&composed, dns_resolver_allows), composed);
    }
}

#[rstest::rstest]
#[case("")]
#[case("[]")]
#[case("null")]
#[case(r#"{"sensor":{"allow":[],"tls_interception_exemptions":[{"ip":"192.0.2.1"}]}}"#)]
#[case(r#"{"Sensor":{"allow":[{"ip":"192.0.2.1"}]}}"#)]
#[case(r#"{"":{"allow":[{"ip":"192.0.2.1"}]}}"#)]
#[case(r#"{"sensor":{"allow":[{"ip":"not-an-ip"}]}}"#)]
#[case(r#"{"sensor":{"allow":[{"domain":"not a domain"}]}}"#)]
#[case(r#"{"sensor":{"allow":[{"unknown":"example.test"}]}}"#)]
#[case(r#"{"sensor":{"allow":[{"wildcard_domain":"*.example.test"}]}}"#)]
#[case(
    r#"{"sensor":{"allow":[{"wildcard_domain":"*.example.test","ports":"443","protocol":"udp"}]}}"#
)]
#[case(r#"{"sensor":{"allow":[{"cidr":"192.0.2.0/33"}]}}"#)]
#[case(r#"{"sensor":{"allow":[{"cidr":"2001:db8::/129"}]}}"#)]
#[case(r#"{"sensor":{"allow":[{"ip":"192.0.2.1"}]},"sensor":{"allow":[{"ip":"192.0.2.2"}]}}"#)]
fn rejects_invalid_or_unsupported_configuration(#[case] raw: &str) {
    EgressProfiles::from_config(raw).unwrap_err();
}

#[test]
fn relay_profile_preserves_ports_and_explicit_denies() {
    let profile = EgressProfiles::from_config(
        r#"{"relay":{"allow":[{"wildcard_domain":"*.relay.example.test","ports":"443"}]}}"#,
    )
    .unwrap();
    let mut base = NetworkPolicyV1::default();
    base.egress.deny.push(EgressDestinationV1::Domain(
        "blocked.relay.example.test".parse().unwrap(),
    ));
    let policy = profile.compose(&base, dns_resolver_allows);
    let names = profile.select(Some("+relay"), true).unwrap();
    let withdrawn = EgressProfiles::from_config(r#"{"relay":{"allow":[]}}"#)
        .unwrap()
        .resolve(&names)
        .unwrap();
    assert_eq!(withdrawn.compose(&base, dns_resolver_allows), base);
    assert_eq!(
        withdrawn
            .compose_override(None, Some(&base), dns_resolver_allows)
            .unwrap(),
        None
    );
    EgressProfiles::default().resolve(&names).unwrap_err();
    for (host, allowed) in [
        ("one.relay.example.test", true),
        ("two.one.relay.example.test", true),
        ("blocked.relay.example.test", false),
        ("relay.example.test", false),
        ("unrelated.example.test", false),
        ("notrelay.example.test", false),
    ] {
        let name = host.parse().unwrap();
        assert_eq!(
            policy.explicitly_allows_domain_port(&name, 443),
            allowed,
            "{host}"
        );
        assert!(!policy.explicitly_allows_domain_port(&name, 8443));
    }
}

#[test]
fn selection_preserves_defaults_and_rejects_invalid_requests() {
    let configured = EgressProfiles::from_config(
        r#"{
        "baseline":{"default":true,"allow":[{"ip":"192.0.2.1"}]},
        "sensor":{"allow":[{"domain":"sensor.example.test"}]}
    }"#,
    )
    .unwrap();
    let names = |profiles: EgressProfileSelection| {
        profiles.names.into_iter().map(|n| n.0).collect::<Vec<_>>()
    };
    assert_eq!(names(configured.select(None, true).unwrap()), ["baseline"]);
    assert_eq!(
        names(configured.select(Some("+sensor -baseline"), true).unwrap()),
        ["sensor"]
    );
    assert_eq!(
        names(configured.select(Some("+sensor"), true).unwrap()),
        ["baseline", "sensor"]
    );
    assert!(names(configured.select(Some("+sensor"), false).unwrap()).is_empty());
    assert!(names(configured.select(None, false).unwrap()).is_empty());
    assert!(names(EgressProfiles::default().select(None, true).unwrap()).is_empty());
    for header in [
        "",
        "sensor",
        "+",
        "+Sensor",
        "+sensor +sensor",
        "+sensor -sensor",
        "+missing",
        "-missing",
        "+sensor\t-baseline",
    ] {
        assert!(configured.select(Some(header), true).is_err(), "{header}");
    }
    // Each token is checked in order, syntax before configuration, so the
    // first bad token decides the error: `+Sensor +missing` is invalid syntax
    // and `+sensor +missing` names `missing`. Every name is looked up, not only
    // the first.
    for header in ["sensor", "+Sensor +missing"] {
        assert!(
            matches!(
                configured.select(Some(header), true),
                Err(EgressProfileSelectionError::InvalidRequest)
            ),
            "{header}"
        );
    }
    for header in ["+missing", "+sensor +missing"] {
        assert!(
            matches!(
                configured.select(Some(header), true),
                Err(EgressProfileSelectionError::Unconfigured(name)) if name == "missing"
            ),
            "{header}"
        );
    }
}

#[test]
fn fork_selection_only_adds_profiles_to_the_source() {
    let configured = EgressProfiles::from_config(
        r#"{
        "baseline":{"default":true,"allow":[{"ip":"192.0.2.1"}]},
        "sensor":{"allow":[{"domain":"sensor.example.test"}]},
        "audit":{"allow":[{"domain":"audit.example.test"}]}
    }"#,
    )
    .unwrap();
    let names = |profiles: &EgressProfileSelection| {
        profiles
            .names
            .iter()
            .map(|n| n.0.clone())
            .collect::<Vec<_>>()
    };
    // A fork without the header changes nothing, and current defaults are not re-added.
    assert!(configured.parse_fork_additions(None).unwrap().is_empty());
    let additions = configured
        .parse_fork_additions(Some("+audit +sensor"))
        .unwrap();
    assert_eq!(names(&additions), ["audit", "sensor"]);
    configured.ensure_configured(&additions).unwrap();

    let source = configured.select(Some("+sensor"), true).unwrap();
    let (target, added) = source.extend_with(&additions);
    assert_eq!(names(&target), ["audit", "baseline", "sensor"]);
    // Only names the source lacked are composed onto its saved policy.
    assert_eq!(names(&added), ["audit"]);

    // A removal is rejected wherever it appears in the header.
    for header in ["-baseline", "+audit -baseline"] {
        assert!(
            matches!(
                configured.parse_fork_additions(Some(header)),
                Err(EgressProfileSelectionError::ForkRemoval)
            ),
            "{header}"
        );
    }
    // Every token's syntax is checked before the removal rule, so a removal
    // followed by a malformed token is invalid syntax.
    for header in [
        "",
        "audit",
        "+Audit",
        "+audit +audit",
        "+audit\t+sensor",
        "-baseline audit",
    ] {
        assert!(
            matches!(
                configured.parse_fork_additions(Some(header)),
                Err(EgressProfileSelectionError::InvalidRequest)
            ),
            "{header}"
        );
    }
    // Configuration is checked separately, at admission, so a replay can parse
    // a name the operator has since removed.
    let missing = configured.parse_fork_additions(Some("+missing")).unwrap();
    assert!(matches!(
        configured.ensure_configured(&missing),
        Err(EgressProfileSelectionError::Unconfigured(name)) if name == "missing"
    ));
    // Every name is checked, not only the first: here a configured name sorts
    // first, and the first unconfigured one is reported.
    let partly = configured
        .parse_fork_additions(Some("+audit +missing +other"))
        .unwrap();
    assert!(matches!(
        configured.ensure_configured(&partly),
        Err(EgressProfileSelectionError::Unconfigured(name)) if name == "missing"
    ));
    assert_eq!(configured.resolve(&partly).unwrap_err().0, "missing");
}

#[test]
fn persisted_selection_reads_back_saved_names() {
    let selection =
        EgressProfileSelection::from_persisted(vec!["sensor".into(), "audit".into()]).unwrap();
    assert_eq!(selection.as_names(), ["audit", "sensor"]);
    assert!(
        EgressProfileSelection::from_persisted(Vec::new())
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        EgressProfileSelection::from_persisted(vec!["sensor".into(), "Audit".into()])
            .unwrap_err()
            .to_string(),
        "profile names must contain 1 to 255 lowercase letters, digits, or hyphens"
    );
}
