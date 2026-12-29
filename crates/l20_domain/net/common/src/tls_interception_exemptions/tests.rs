use super::*;
use crate::{EgressDefaultAction, EgressPolicyV1, TlsInterception};

#[test]
fn unset_is_a_noop() {
    let configured =
        TlsInterceptionExemptions::from_environment(Err(std::env::VarError::NotPresent)).unwrap();
    assert!(configured.is_none());
    let mut policy = NetworkPolicyV1::deny_all();
    policy.tls_interception = TlsInterception::On;
    assert_eq!(compose(configured.as_ref(), None, Some(&policy)), None);
    assert_eq!(
        compose(configured.as_ref(), Some(policy.clone()), None),
        Some(policy)
    );
}

#[rstest::rstest]
#[case(TlsInterception::On, false)]
#[case(TlsInterception::On, true)]
#[case(TlsInterception::Off, false)]
#[case(TlsInterception::Off, true)]
fn composition_only_changes_on_mode_exemptions(
    #[case] interception: TlsInterception,
    #[case] inherited: bool,
) {
    let configured = TlsInterceptionExemptions::from_config(
        r#"[{"domain":"relay.example.test"},{"wildcard_domain":"*.relay.example.test"},
            {"domain":"relay.example.test"}]"#,
    )
    .unwrap();
    let existing: EgressDestinationV1 =
        EgressDestinationV1::Domain("relay.example.test".parse().unwrap());
    let wildcard = EgressDestinationV1::WildcardDomain("*.relay.example.test".parse().unwrap());
    let base = NetworkPolicyV1 {
        tls_interception: interception,
        tls_interception_exemptions: vec![existing.clone()],
        egress: EgressPolicyV1::new(
            EgressDefaultAction::Deny,
            vec![EgressDestinationV1::Domain(
                "allowed.example.test".parse().unwrap(),
            )],
            vec![existing.clone()],
        )
        .unwrap(),
        ..NetworkPolicyV1::deny_all()
    };
    let requested = (!inherited).then(|| base.clone());
    let composed = compose(Some(&configured), requested.clone(), Some(&base));
    if interception.is_off() {
        assert_eq!(composed, requested);
    } else {
        let composed = composed.unwrap();
        let mut expected = base.clone();
        expected.tls_interception_exemptions = vec![existing, wildcard];
        assert_eq!(composed, expected);
        assert_eq!(
            compose(Some(&configured), Some(composed.clone()), Some(&base)),
            Some(composed.clone())
        );
        assert_eq!(compose(Some(&configured), None, Some(&composed)), None);
        assert!(!composed.allows_domain("relay.example.test"));
        assert!(!composed.allows_domain("child.relay.example.test"));
        assert_eq!(
            composed.tls_interception_for("192.0.2.10".parse().unwrap(), None),
            TlsInterception::On
        );
        assert_eq!(
            composed.tls_interception_for(
                "192.0.2.10".parse().unwrap(),
                Some(&"child.relay.example.test".parse().unwrap()),
            ),
            TlsInterception::Off
        );
    }
}

#[test]
fn exact_grants_ignore_unreachable_exemptions_but_reject_conflicting_ones() {
    let mut policy = NetworkPolicyV1::deny_all();
    policy.tls_interception = TlsInterception::On;
    policy.egress.exact_endpoints.push(crate::ExactEndpointV1 {
        host: "api.example.test".parse().unwrap(),
        port: 443,
        method: "GET".into(),
        path: "/status".into(),
    });
    let unrelated =
        TlsInterceptionExemptions::from_config(r#"[{"wildcard_domain":"*.other.test"}]"#).unwrap();
    assert_eq!(
        compose_checked(Some(&unrelated), Some(policy.clone()), None).unwrap(),
        Some(policy.clone())
    );
    assert_eq!(
        compose_checked(Some(&unrelated), None, Some(&policy)).unwrap(),
        None
    );
    let conflict =
        TlsInterceptionExemptions::from_config(r#"[{"wildcard_domain":"*.example.test"}]"#)
            .unwrap();
    assert!(matches!(
        compose_checked(Some(&conflict), Some(policy.clone()), None),
        Err(crate::NetworkPolicyProtoError::InvalidEndpoint)
    ));
    policy
        .egress
        .allow
        .push(EgressDestinationV1::Domain("other.test".parse().unwrap()).into());
    assert!(matches!(
        compose_checked(None, Some(policy), None),
        Err(crate::NetworkPolicyProtoError::InvalidEndpoint)
    ));
}

#[test]
fn override_takes_precedence_over_template() {
    let configured =
        TlsInterceptionExemptions::from_config(r#"[{"wildcard_domain":"*.relay.example.test"}]"#)
            .unwrap();
    let off = NetworkPolicyV1::deny_all();
    let mut on = NetworkPolicyV1::allow_all();
    on.tls_interception = TlsInterception::On;
    assert_eq!(
        compose(Some(&configured), Some(off.clone()), Some(&on)),
        Some(off.clone())
    );
    let composed = compose(Some(&configured), Some(on.clone()), Some(&off)).unwrap();
    on.tls_interception_exemptions = configured.destinations.clone();
    assert_eq!(composed, on);
    assert_eq!(compose(Some(&configured), None, None), None);
}

#[rstest::rstest]
#[case("")]
#[case("[]")]
#[case("null")]
#[case("{}")]
#[case(r#"[{"domain":"bad host"}]"#)]
#[case(r#"[{"wildcard_domain":"relay.example.test"}]"#)]
#[case(r#"[{"wildcard_domain":"*.*.example.test"}]"#)]
#[case(r#"[{"ip":"192.0.2.10"}]"#)]
#[case(r#"[{"cidr":"192.0.2.0/24"}]"#)]
#[case(r#"[{"domain":"relay.example.test"},{"ip":"192.0.2.10"}]"#)]
fn invalid_config_is_rejected(#[case] raw: &str) {
    TlsInterceptionExemptions::from_environment(Ok(raw.to_owned())).unwrap_err();
}
