use super::*;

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
    egress.compose_override(None, None).unwrap_err();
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

        let composed = egress.compose(&base);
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
        assert_eq!(egress.compose(&composed), composed);
        let disabled = EgressProfiles::from_config(
            r#"{"sensor":{"allow":[{"domain":"sensor.example.test"}]}}"#,
        )
        .unwrap();
        assert_eq!(disabled.compose(&composed), composed);
    }
}

#[rstest::rstest]
#[case("")]
#[case("[]")]
#[case("null")]
#[case(r#"{"sensor":{"allow":[]}}"#)]
#[case(r#"{"Sensor":{"allow":[{"ip":"192.0.2.1"}]}}"#)]
#[case(r#"{"":{"allow":[{"ip":"192.0.2.1"}]}}"#)]
#[case(r#"{"sensor":{"allow":[{"ip":"not-an-ip"}]}}"#)]
#[case(r#"{"sensor":{"allow":[{"domain":"not a domain"}]}}"#)]
#[case(r#"{"sensor":{"allow":[{"unknown":"example.test"}]}}"#)]
#[case(r#"{"sensor":{"allow":[{"wildcard_domain":"*.example.test"}]}}"#)]
#[case(r#"{"sensor":{"allow":[{"cidr":"192.0.2.0/33"}]}}"#)]
#[case(r#"{"sensor":{"allow":[{"cidr":"2001:db8::/129"}]}}"#)]
#[case(r#"{"sensor":{"allow":[{"ip":"192.0.2.1"}]},"sensor":{"allow":[{"ip":"192.0.2.2"}]}}"#)]
fn rejects_invalid_or_unsupported_configuration(#[case] raw: &str) {
    EgressProfiles::from_config(raw).unwrap_err();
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

    assert!(matches!(
        configured.parse_fork_additions(Some("-baseline")),
        Err(EgressProfileSelectionError::ForkRemoval)
    ));
    for header in ["", "audit", "+Audit", "+audit +audit", "+audit\t+sensor"] {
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
}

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

/// The admission counters' tags and the warnings this module logs, in order,
/// while `run` runs.
fn admissions(run: impl FnOnce()) -> (Vec<Vec<String>>, Vec<String>) {
    use pplx_space_observability::test_capture::{CapturedEventsLayer, field_value};
    use tracing_subscriber::layer::SubscriberExt;

    let layer = CapturedEventsLayer::new().with_target("pplx_space_api::egress_profiles");
    let events = layer.events();
    let capture = pplx_space_metrics_emit::test_capture::capture_counters_guard();
    {
        let _guard = tracing::subscriber::set_default(tracing_subscriber::registry().with(layer));
        run();
    }
    let counters = capture
        .finish()
        .into_iter()
        .filter(|counter| counter.name == "space.sandbox.egress_profile_admission")
        .map(|counter| {
            assert_eq!(counter.value, 1);
            counter.tags
        })
        .collect();
    let logs = events
        .events()
        .iter()
        .map(|event| field_value(event, "message").unwrap_or_default().to_owned())
        .collect();
    (counters, logs)
}

fn admission(outcome: &str, reason: &str, profile: &str) -> Vec<String> {
    vec![
        format!("outcome:{outcome}"),
        format!("reason:{reason}"),
        format!("profile:{profile}"),
    ]
}

#[test]
fn admission_metric_and_warnings_follow_each_selection_result() {
    let configured = EgressProfiles::from_config(
        r#"{
        "baseline":{"default":true,"allow":[{"ip":"192.0.2.1"}]},
        "sensor":{"allow":[{"domain":"sensor.example.test"}]},
        "audit":{"allow":[{"domain":"audit.example.test"}]}
    }"#,
    )
    .unwrap();
    let ready = |profile| admission("ok", "ready", profile);
    let invalid = admission("failed", "invalid_request", "unknown");
    let unconfigured = admission("failed", "unconfigured", "unknown");
    let invalid_log = "invalid egress profile request";
    let unconfigured_log = "unconfigured egress profile requested";
    let removal_log = "fork requested an egress profile removal";

    // Federated selection records each selected name once it is admitted.
    for (header, expected) in [
        (None, vec![ready("baseline")]),
        (Some("+sensor"), vec![ready("baseline"), ready("sensor")]),
        (Some("+sensor -baseline"), vec![ready("sensor")]),
    ] {
        assert_eq!(
            admissions(|| {
                configured.select(header, true).unwrap();
            }),
            (expected, vec![]),
            "{header:?}"
        );
    }
    // A non-federated request applies nothing; a header on one is recorded.
    assert_eq!(
        admissions(|| assert!(
            configured
                .select(Some("+sensor"), false)
                .unwrap()
                .is_empty()
        )),
        (vec![invalid.clone()], vec![invalid_log.to_owned()])
    );
    assert_eq!(
        admissions(|| assert!(configured.select(None, false).unwrap().is_empty())),
        (vec![], vec![])
    );
    for (header, expected, log) in [
        ("sensor", &invalid, invalid_log),
        ("+Sensor +missing", &invalid, invalid_log),
        ("+missing", &unconfigured, unconfigured_log),
        // An unconfigured name fails the request before any name is admitted.
        ("+sensor +missing", &unconfigured, unconfigured_log),
    ] {
        assert_eq!(
            admissions(|| {
                configured.select(Some(header), true).unwrap_err();
            }),
            (vec![expected.clone()], vec![log.to_owned()]),
            "{header}"
        );
    }

    // Fork additions record only rejected syntax, never an admission.
    for header in [None, Some("+audit"), Some("+missing")] {
        assert_eq!(
            admissions(|| {
                configured.parse_fork_additions(header).unwrap();
            }),
            (vec![], vec![]),
            "{header:?}"
        );
    }
    for (header, log) in [
        ("-baseline", removal_log),
        ("+audit -baseline", removal_log),
        ("audit", invalid_log),
        ("-baseline audit", invalid_log),
    ] {
        assert_eq!(
            admissions(|| {
                configured.parse_fork_additions(Some(header)).unwrap_err();
            }),
            (vec![invalid.clone()], vec![log.to_owned()]),
            "{header}"
        );
    }

    // Admitting a fork records every addition, or only the first unknown one.
    let additions = configured
        .parse_fork_additions(Some("+sensor +audit"))
        .unwrap();
    assert_eq!(
        admissions(|| configured.ensure_configured(&additions).unwrap()),
        (vec![ready("audit"), ready("sensor")], vec![])
    );
    let missing = configured
        .parse_fork_additions(Some("+audit +missing +other"))
        .unwrap();
    assert_eq!(
        admissions(|| {
            configured.ensure_configured(&missing).unwrap_err();
        }),
        (
            vec![unconfigured.clone()],
            vec![unconfigured_log.to_owned()]
        )
    );

    // A saved name is trusted, so a missing definition is tagged with it.
    assert_eq!(
        admissions(|| {
            configured.resolve(&additions).unwrap();
        }),
        (vec![], vec![])
    );
    assert_eq!(
        admissions(|| {
            configured.resolve(&missing).unwrap_err();
        }),
        (vec![admission("failed", "unconfigured", "missing")], vec![])
    );

    // The header boundary records its own rejections.
    let header = |values: &[&[u8]]| {
        let mut headers = axum::http::HeaderMap::new();
        for value in values {
            headers.append(HEADER, axum::http::HeaderValue::from_bytes(value).unwrap());
        }
        headers
    };
    assert_eq!(
        admissions(|| {
            federated_selection_header(&header(&[b"+sensor"]), false).unwrap();
        }),
        (vec![invalid.clone()], vec![invalid_log.to_owned()])
    );
    for values in [&[&b"+sensor"[..], b"+audit"][..], &[b"+\xff"]] {
        assert_eq!(
            admissions(|| {
                federated_selection_header(&header(values), true).unwrap_err();
            }),
            (vec![invalid.clone()], vec![invalid_log.to_owned()])
        );
    }
}

#[test]
fn composition_adds_the_ecw_resolvers_and_keeps_error_responses() {
    let configured =
        EgressProfiles::from_config(r#"{"sensor":{"allow":[{"domain":"sensor.example.test"}]}}"#)
            .unwrap();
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
        let composed = resolved
            .compose_override(policy, template.as_ref())
            .unwrap()
            .unwrap();
        assert_eq!(allow(&composed), with_resolvers);
        assert!(["8.8.8.8", "1.1.1.1"].iter().all(|resolver| {
            composed
                .egress_decision_for_ip(resolver.parse().unwrap())
                .is_allowed()
        }));
    }
    let composed = resolved
        .compose_override(None, Some(&NetworkPolicyV1::allow_all()))
        .unwrap()
        .unwrap();
    assert_eq!(
        allow(&composed),
        serde_json::json!([{"domain":"sensor.example.test"}])
    );
    // No profiles: the request's policy passes through untouched.
    let none = EgressProfiles::default();
    assert_eq!(none.compose_override(None, None).unwrap(), None);
    assert_eq!(
        none.compose_override(Some(NetworkPolicyV1::deny_all()), None)
            .unwrap(),
        Some(NetworkPolicyV1::deny_all())
    );

    let error = resolved.compose_override(None, None).unwrap_err();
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

#[test]
fn from_env_reads_the_configured_profiles() {
    if !pplx_space_test_env::enter_test_process(&[(
        "SPACE_EGRESS_PROFILES",
        Some(std::ffi::OsStr::new(
            r#"{"baseline":{"default":true,"allow":[{"ip":"192.0.2.1"}]}}"#,
        )),
    )]) {
        return;
    }
    let profiles = EgressProfiles::from_env().unwrap();
    assert_eq!(
        profiles.select(None, true).unwrap().as_names(),
        ["baseline"]
    );
}

#[cfg(unix)]
#[test]
fn from_env_rejects_a_non_unicode_value() {
    use std::os::unix::ffi::OsStrExt;
    if !pplx_space_test_env::enter_test_process(&[(
        "SPACE_EGRESS_PROFILES",
        Some(std::ffi::OsStr::from_bytes(b"\xff")),
    )]) {
        return;
    }
    assert_eq!(
        EgressProfiles::from_env().unwrap_err().to_string(),
        "SPACE_EGRESS_PROFILES is not valid Unicode"
    );
}
