use super::*;

fn cli(extra: &[&str]) -> Cli {
    Cli::try_parse_from(
        [
            "space-netgtw-svc",
            "--socket",
            "/tmp/gateway-control.sock",
            "--sandbox-id",
            "019d84bd-280d-7331-99c6-b63377f3a3a2",
        ]
        .into_iter()
        .chain(extra.iter().copied()),
    )
    .unwrap()
}

#[test]
fn route_hints_remain_optional_and_partial_at_startup() {
    let absent = cli(&[]).into_config().unwrap();
    assert!(absent.route_identity.is_none());

    // Warm-pool policy state is independent of a partially enriched execution
    // identity. Parsing it must not require a complete ingress permit.
    let partial = cli(&[
        "--no-identity",
        "--route-generation",
        "7",
        "--pod-uid",
        "test-pod",
    ])
    .into_config()
    .unwrap();
    assert_eq!(partial.initial_policy_state, InitialPolicyState::NoIdentity);
    let identity = partial.route_identity.unwrap();
    assert_eq!(identity.sandbox_id, Some(partial.sandbox_id));
    assert!(identity.substrate_kind.is_none());
    assert_eq!(
        identity.effective_substrate_kind(),
        Some(NodeManagedBy::Kubernetes)
    );
    identity.try_into_complete().unwrap_err();

    // The CLI accepts u64, while the route wire vocabulary uses i64. Reject
    // overflow here instead of truncating it or passing an invalid generation.
    cli(&["--execution-generation", "18446744073709551615"])
        .into_config()
        .unwrap_err();
}

// The address rules are net-common's; this checks only that the repeated flag
// keeps its order and that the gateway applies the list rules before running.
#[test]
fn reserved_dns_upstream_flags_select_plain_dns_in_order() {
    assert_eq!(
        cli(&[]).into_config().unwrap().reserved_dns_upstream,
        ReservedDnsUpstream::PublicDnsOverTls
    );
    assert_eq!(
        cli(&[
            "--reserved-dns-upstream",
            "10.0.1.2",
            "--reserved-dns-upstream",
            "10.0.0.2",
        ])
        .into_config()
        .unwrap()
        .reserved_dns_upstream,
        ReservedDnsUpstream::PlainDns("10.0.1.2,10.0.0.2".parse().unwrap())
    );
    cli(&[
        "--reserved-dns-upstream",
        "10.0.0.2",
        "--reserved-dns-upstream",
        "10.0.0.2",
    ])
    .into_config()
    .unwrap_err();
    Cli::try_parse_from([
        "space-netgtw-svc",
        "--socket",
        "/tmp/gateway-control.sock",
        "--sandbox-id",
        "019d84bd-280d-7331-99c6-b63377f3a3a2",
        "--reserved-dns-upstream",
        "169.254.169.253",
    ])
    .err()
    .expect("a link-local resolver is not dialable from the gateway");
}
