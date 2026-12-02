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
                select(&configured, header, true).unwrap();
            }),
            (expected, vec![]),
            "{header:?}"
        );
    }
    // A non-federated request applies nothing; a header on one is recorded.
    assert_eq!(
        admissions(|| assert!(
            select(&configured, Some("+sensor"), false)
                .unwrap()
                .is_empty()
        )),
        (vec![invalid.clone()], vec![invalid_log.to_owned()])
    );
    assert_eq!(
        admissions(|| assert!(select(&configured, None, false).unwrap().is_empty())),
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
                select(&configured, Some(header), true).unwrap_err();
            }),
            (vec![expected.clone()], vec![log.to_owned()]),
            "{header}"
        );
    }

    // Fork additions record only rejected syntax, never an admission.
    for header in [None, Some("+audit"), Some("+missing")] {
        assert_eq!(
            admissions(|| {
                parse_fork_additions(&configured, header).unwrap();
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
                parse_fork_additions(&configured, Some(header)).unwrap_err();
            }),
            (vec![invalid.clone()], vec![log.to_owned()]),
            "{header}"
        );
    }

    // Admitting a fork records every addition, or only the first unknown one.
    let additions = parse_fork_additions(&configured, Some("+sensor +audit")).unwrap();
    assert_eq!(
        admissions(|| ensure_configured(&configured, &additions).unwrap()),
        (vec![ready("audit"), ready("sensor")], vec![])
    );
    let missing = parse_fork_additions(&configured, Some("+audit +missing +other")).unwrap();
    assert_eq!(
        admissions(|| {
            ensure_configured(&configured, &missing).unwrap_err();
        }),
        (
            vec![unconfigured.clone()],
            vec![unconfigured_log.to_owned()]
        )
    );

    // A saved name is trusted, so a missing definition is tagged with it.
    assert_eq!(
        admissions(|| {
            resolve(&configured, &additions).unwrap();
        }),
        (vec![], vec![])
    );
    assert_eq!(
        admissions(|| {
            resolve(&configured, &missing).unwrap_err();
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
    let selection = parse_fork_additions(&configured, Some("+sensor")).unwrap();
    let resolved = resolve(&configured, &selection).unwrap();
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
    let missing = parse_fork_additions(&configured, Some("+gone +missing")).unwrap();
    let error = resolve(&configured, &missing).unwrap_err();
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
    let profiles = from_env().unwrap();
    assert_eq!(
        select(&profiles, None, true).unwrap().as_names(),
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
        from_env().unwrap_err().to_string(),
        "SPACE_EGRESS_PROFILES is not valid Unicode"
    );
}
