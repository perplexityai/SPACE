use super::*;

#[test]
fn selection_header_is_read_only_for_federated_requests() {
    let header = |values: &[&[u8]]| {
        let mut headers = axum::http::HeaderMap::new();
        for value in values {
            headers.append(HEADER, axum::http::HeaderValue::from_bytes(value).unwrap());
        }
        headers
    };
    assert_eq!(
        federated_selection_header(&header(&[b"+sensor"]), false).unwrap(),
        None
    );
    assert_eq!(
        federated_selection_header(&header(&[]), true).unwrap(),
        Some(None)
    );
    assert_eq!(
        federated_selection_header(&header(&[b"+sensor"]), true).unwrap(),
        Some(Some("+sensor"))
    );
    assert!(matches!(
        federated_selection_header(&header(&[b"+sensor", b"+audit"]), true),
        Err(EgressProfileSelectionError::InvalidRequest)
    ));
    assert!(matches!(
        federated_selection_header(&header(&[b"+\xff"]), true),
        Err(EgressProfileSelectionError::InvalidRequest)
    ));
}

#[test]
fn fork_additions_header_is_ignored_while_additions_are_off() {
    let mut headers = axum::http::HeaderMap::new();
    headers.insert(HEADER, axum::http::HeaderValue::from_static("-sensor"));
    assert_eq!(fork_additions_header(&headers, true, false).unwrap(), None);
    assert_eq!(fork_additions_header(&headers, false, true).unwrap(), None);
    assert_eq!(
        fork_additions_header(&headers, true, true).unwrap(),
        Some(Some("-sensor"))
    );
}

#[test]
fn composition_adds_the_ecw_resolvers_and_keeps_error_responses() {
    let configured = EgressProfilesHandle::from(
        EgressProfiles::from_config(r#"{"sensor":{"allow":[{"domain":"sensor.example.test"}]}}"#)
            .unwrap(),
    );
    let selection = configured.parse_fork_additions(Some("+sensor")).unwrap();
    let resolved = configured.resolve(&selection).unwrap();
    let allow = |policy: &NetworkPolicyV1| serde_json::to_value(&policy.egress.allow).unwrap();
    let with_resolvers = serde_json::json!([
        {"domain":"sensor.example.test"}, {"cidr":"8.8.8.8/32"}, {"cidr":"1.1.1.1/32"}
    ]);

    // A deny-by-default base gets the ECW resolvers, whichever policy is the base.
    for (policy, template) in [
        (None, Some(NetworkPolicyV1::deny_all())),
        (
            Some(NetworkPolicyV1::deny_all()),
            Some(NetworkPolicyV1::allow_all()),
        ),
        (Some(NetworkPolicyV1::deny_all()), None),
    ] {
        let composed = compose_override(&resolved, policy, template.as_ref())
            .unwrap()
            .unwrap();
        assert_eq!(allow(&composed), with_resolvers);
        assert!(["8.8.8.8", "1.1.1.1"].iter().all(|resolver| {
            composed
                .egress_decision_for_ip(resolver.parse().unwrap())
                .is_allowed()
        }));
    }
    let composed = compose_override(&resolved, None, Some(&NetworkPolicyV1::allow_all()))
        .unwrap()
        .unwrap();
    assert_eq!(
        allow(&composed),
        serde_json::json!([{"domain":"sensor.example.test"}])
    );
    // No profiles: the request's policy passes through untouched.
    let none = EgressProfiles::default();
    assert_eq!(compose_override(&none, None, None).unwrap(), None);
    assert_eq!(
        compose_override(&none, Some(NetworkPolicyV1::deny_all()), None).unwrap(),
        Some(NetworkPolicyV1::deny_all())
    );

    let error = compose_override(&resolved, None, None).unwrap_err();
    assert_eq!(error.status(), axum::http::StatusCode::BAD_REQUEST);
    assert_eq!(
        error.to_string(),
        "cannot inherit network policy: sandbox has no template policy"
    );
    let missing = configured
        .parse_fork_additions(Some("+gone +missing"))
        .unwrap();
    let error = configured.resolve(&missing).unwrap_err();
    assert_eq!(error.status(), axum::http::StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        error.to_string(),
        "saved egress profile is not configured: gone"
    );
}

/// `pplx-space-net-egress-profiles`'s `tests::composition_preserves_policy_and_deny_precedence`
/// composes with a stand-in resolver step. This repeats its resolver and
/// idempotence checks with the step api passes, which skips a resolver an
/// allowed destination already covers.
#[rstest::rstest]
#[case(false)]
#[case(true)]
fn composition_with_the_ecw_resolvers_is_idempotent(#[case] exemptions_enabled: bool) {
    use pplx_space_net_common::{EgressDefaultAction, EgressDestinationV1, TlsInterception};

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
    let disabled =
        EgressProfiles::from_config(r#"{"sensor":{"allow":[{"domain":"sensor.example.test"}]}}"#)
            .unwrap();
    let recompose = |profiles: &EgressProfiles, policy: &NetworkPolicyV1| {
        compose_override(profiles, Some(policy.clone()), None)
            .unwrap()
            .unwrap()
    };
    for default_action in [EgressDefaultAction::Deny, EgressDefaultAction::Allow] {
        let base = NetworkPolicyV1 {
            version: Default::default(),
            tls_interception: TlsInterception::On,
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

        let composed = recompose(&egress, &base);
        assert_eq!(
            composed.tls_interception_for("8.8.8.8".parse().unwrap(), None),
            TlsInterception::On
        );
        assert!(["8.8.8.8", "1.1.1.1"].iter().all(|resolver| {
            composed
                .egress_decision_for_ip(resolver.parse().unwrap())
                .is_allowed()
        }));
        assert_eq!(recompose(&egress, &composed), composed);
        assert_eq!(recompose(&disabled, &composed), composed);
    }

    // A destination that covers one resolver: only the other is added, once.
    let mut covered = NetworkPolicyV1::deny_all();
    covered
        .egress
        .allow
        .push(EgressDestinationV1::Cidr("8.8.8.0/24".parse().unwrap()).into());
    let composed = recompose(&disabled, &covered);
    assert_eq!(
        serde_json::to_value(&composed.egress.allow).unwrap(),
        serde_json::json!([
            {"cidr":"8.8.8.0/24"}, {"domain":"sensor.example.test"}, {"cidr":"1.1.1.1/32"}
        ])
    );
    assert_eq!(recompose(&disabled, &composed), composed);
}

#[test]
fn from_env_rejects_two_label_wildcard_profile_when_flag_is_off() {
    let raw = r#"{"relay":{"allow":[{"wildcard_domain":"*.*.relay.example.test","ports":"443"}]}}"#;
    if !pplx_space_test_env::enter_test_process(&[
        (ENV_VAR, Some(std::ffi::OsStr::new(raw))),
        (
            crate::controllers::TWO_LABEL_WILDCARD_DOMAIN_ENABLED_ENV,
            None,
        ),
    ]) {
        return;
    }
    let error = from_env().unwrap_err();
    assert!(
        matches!(error, EgressProfilesConfigError::TwoLabelWildcardNotEnabled),
        "unexpected error: {error}"
    );
}

#[test]
fn from_env_accepts_two_label_wildcard_profile_when_flag_is_on() {
    let raw = r#"{"relay":{"allow":[{"wildcard_domain":"*.*.relay.example.test","ports":"443"}]}}"#;
    if !pplx_space_test_env::enter_test_process(&[
        (ENV_VAR, Some(std::ffi::OsStr::new(raw))),
        (
            crate::controllers::TWO_LABEL_WILDCARD_DOMAIN_ENABLED_ENV,
            Some(std::ffi::OsStr::new("On")),
        ),
    ]) {
        return;
    }
    let profiles = from_env().expect("two-label wildcard profile should load when flag is on");
    assert!(profiles.has_two_label_wildcard_domains());
}
