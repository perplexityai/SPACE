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
    let profiles = EgressProfilesHandle::from(from_env().unwrap());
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
        from_env().unwrap_err().to_string(),
        "SPACE_EGRESS_PROFILES is not valid Unicode"
    );
}
