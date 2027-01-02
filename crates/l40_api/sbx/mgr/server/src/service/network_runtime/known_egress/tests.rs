use super::super::netgtw_launch_args;
use super::{
    KnownEgressAssignmentError, KnownEgressConfig, KnownEgressLocalError, MAX_KNOWN_EGRESS_DOMAINS,
    NetGatewayLaunchConfig, known_egress_domains_from_assignment, local_known_egress_domains,
    net_gateway_launch_config_with,
};
use pplx_space_feature_flags::{FeatureFlagClient, SPACE_NET_GATEWAY_KNOWN_EGRESS_DOMAINS_FLAG};

fn flag_values<'a>(args: &'a [String], flag: &str) -> Vec<&'a str> {
    args.windows(2)
        .filter(|pair| pair[0] == flag)
        .map(|pair| pair[1].as_str())
        .collect()
}

#[test]
fn known_egress_assignment_becomes_gateway_launch_arguments() {
    let domains = known_egress_domains_from_assignment(serde_json::json!([
        "Egress-Proxy.Example.Test.",
        "git-proxy.example.test"
    ]))
    .unwrap();
    let args = netgtw_launch_args(
        "sbx-1",
        false,
        None,
        &NetGatewayLaunchConfig {
            known_egress_domains: domains,
            ..Default::default()
        },
    );

    assert_eq!(
        flag_values(&args, "--known-egress-domain"),
        ["egress-proxy.example.test", "git-proxy.example.test"]
    );
    assert!(matches!(
        known_egress_domains_from_assignment(serde_json::json!(["not a domain"])),
        Err(KnownEgressAssignmentError::InvalidDomains(_))
    ));
    assert!(matches!(
        known_egress_domains_from_assignment(serde_json::json!(vec![
            "example.com";
            MAX_KNOWN_EGRESS_DOMAINS + 1
        ])),
        Err(KnownEgressAssignmentError::TooManyDomains(_))
    ));
}

/// The object form carries the same domains as the bare array.
///
/// It exists for OpenFeature backends, whose JSON resolution returns a
/// structure and so cannot express a top-level array at all. Both forms are
/// compared against the same expected output rather than each being asserted
/// separately, because the thing that matters is that a deployment reading
/// this flag gets identical gateway arguments whichever backend serves it.
#[test]
fn a_known_egress_assignment_reads_the_same_as_an_array_or_as_a_domains_object() {
    let expected = ["egress-proxy.example.test", "git-proxy.example.test"];
    let names = ["Egress-Proxy.Example.Test.", "git-proxy.example.test"];

    let from_array = known_egress_domains_from_assignment(serde_json::json!(names)).unwrap();
    let from_object =
        known_egress_domains_from_assignment(serde_json::json!({"domains": names})).unwrap();

    assert_eq!(from_array, from_object);
    assert_eq!(
        flag_values(
            &netgtw_launch_args(
                "sbx-1",
                false,
                None,
                &NetGatewayLaunchConfig {
                    known_egress_domains: from_object,
                    ..Default::default()
                },
            ),
            "--known-egress-domain"
        ),
        expected
    );
}

/// flagd's stringified array reads the same as a real one.
///
/// flagd 0.2.2 hands back a nested array as its JSON text, so without this the
/// flag resolves to no domains at all whenever a deployment serves it through
/// flagd — silently, since an empty list is also what "unset" means. All three
/// shapes are compared against one expected output rather than asserted
/// separately, because the contract is that a deployment gets identical
/// gateway arguments whichever backend and encoding it ends up with.
#[test]
fn a_known_egress_assignment_reads_the_same_when_flagd_stringifies_the_array() {
    let names = ["Egress-Proxy.Example.Test.", "git-proxy.example.test"];

    let from_array = known_egress_domains_from_assignment(serde_json::json!(names)).unwrap();
    let from_object =
        known_egress_domains_from_assignment(serde_json::json!({"domains": names})).unwrap();
    let from_stringified = known_egress_domains_from_assignment(serde_json::json!({
        "domains": serde_json::to_string(&names).unwrap(),
    }))
    .unwrap();

    assert_eq!(from_array, from_stringified);
    assert_eq!(from_object, from_stringified);
    assert_eq!(
        flag_values(
            &netgtw_launch_args(
                "sbx-1",
                false,
                None,
                &NetGatewayLaunchConfig {
                    known_egress_domains: from_stringified,
                    ..Default::default()
                },
            ),
            "--known-egress-domain"
        ),
        ["egress-proxy.example.test", "git-proxy.example.test"]
    );
}

/// A string under `domains` that is not an encoded array is still rejected.
///
/// Decoding is confined to "this member must be a list", so a string that does
/// not decode to one has to fail rather than silently disable diagnostics —
/// otherwise the workaround for flagd would become a hole that swallows every
/// malformed assignment.
#[test]
fn a_stringified_known_egress_value_that_is_not_an_array_is_rejected() {
    for encoded in [
        "egress-proxy.example.test",
        "[\"not a domain\"]",
        "{\"domains\": []}",
        "[",
    ] {
        assert!(
            matches!(
                known_egress_domains_from_assignment(serde_json::json!({ "domains": encoded })),
                Err(KnownEgressAssignmentError::InvalidDomains(_))
            ),
            "{encoded:?} should not parse as a domain list"
        );
    }
}

/// An object carrying the wrong keys is rejected. Unwrapping the envelope must
/// not turn into "accept any object": a misspelled key, or the quota flag's
/// JSON pointed at this flag by mistake, has to fail rather than read as "no
/// domains" — because a rejected assignment falls back to the local list, and
/// a typo silently adopting whatever that holds is worse than a loud failure.
#[test]
fn a_known_egress_object_with_the_wrong_keys_is_rejected() {
    for assignment in [
        serde_json::json!({"domain": ["example.com"]}),
        serde_json::json!({"domains": "example.com"}),
        serde_json::json!({"unspecified": 8, "overrides": {}}),
    ] {
        assert!(
            matches!(
                known_egress_domains_from_assignment(assignment.clone()),
                Err(KnownEgressAssignmentError::InvalidDomains(_))
            ),
            "{assignment} should not parse as known-egress domains"
        );
    }
}

/// An empty envelope is an answer — "no domains" — not a malformed document.
///
/// An OpenFeature backend resolves a JSON flag as a *structure*, so `{}` is how
/// an operator clearing the list in flagd spells it; there is no absent value
/// available. Reading it as an error would send the resolver to its local-list
/// fallback and reinstate exactly what the operator just cleared.
///
/// Asserted alongside the shapes that must still fail, because the distinction
/// is the whole point: no keys is empty, wrong keys is an error.
#[test]
fn an_empty_known_egress_envelope_reads_as_no_domains() {
    for assignment in [
        serde_json::json!({}),
        serde_json::json!({"domains": null}),
        serde_json::json!({"domains": []}),
        serde_json::json!([]),
        // A flag provider's JSON assignment can return a top-level null. Without its
        // own arm it fails array parsing and incorrectly reinstates the local list.
        serde_json::json!(null),
        // And an empty string under the key, which is an operator clearing the
        // value rather than a stringified array that failed to decode.
        serde_json::json!({"domains": ""}),
        serde_json::json!({"domains": "  "}),
    ] {
        assert_eq!(
            known_egress_domains_from_assignment(assignment.clone()).unwrap(),
            Vec::<pplx_space_net_common::DomainName>::new(),
            "{assignment} should read as no domains"
        );
    }

    // And it reaches the gateway as "no domains" rather than the local list,
    // which is the behaviour an operator clearing the flag is asking for.
    for cleared in [
        serde_json::json!({}),
        serde_json::json!(null),
        serde_json::json!({"domains": ""}),
    ] {
        let serving_empty = FeatureFlagClient::fixed_json([(
            SPACE_NET_GATEWAY_KNOWN_EGRESS_DOMAINS_FLAG.key(),
            cleared.clone(),
        )]);
        assert_eq!(
            launched_domains(&serving_empty, &deploy_config("local.example.test")),
            Vec::<String>::new(),
            "{cleared} should clear the list, not reinstate the local one"
        );
    }
}

// ---------------------------------------------------------------------------
// Known-egress configuration
// ---------------------------------------------------------------------------

/// A client that serves `names` as a bare JSON array for the known-egress flag.
fn client_serving(names: &[&str]) -> FeatureFlagClient {
    FeatureFlagClient::fixed_json([(
        SPACE_NET_GATEWAY_KNOWN_EGRESS_DOMAINS_FLAG.key(),
        serde_json::json!(names),
    )])
}

fn deploy_config(domains: &str) -> KnownEgressConfig {
    KnownEgressConfig::from_values(Some(domains))
}

/// The domains a launch actually carries, which is the only thing the gateway
/// sees. Asserted through the launch arguments rather than off the resolver,
/// because a resolver that is right and a launch path that drops the value is
/// the failure this plumbing exists to prevent.
fn launched_domains(
    feature_flags: &FeatureFlagClient,
    known_egress: &KnownEgressConfig,
) -> Vec<String> {
    let launch_config =
        net_gateway_launch_config_with(feature_flags, "sbx-1", known_egress, Ok(None))
            .expect("unset reserved DNS upstreams must not fail launch config");
    let args = netgtw_launch_args("sbx-1", false, None, &launch_config);
    flag_values(&args, "--known-egress-domain")
        .into_iter()
        .map(str::to_owned)
        .collect()
}

/// A malformed assignment leaves the local list standing.
///
/// `JsonFlag` declares that a read the caller *rejects* lands on local
/// configuration, exactly like a read that resolved nothing — otherwise a
/// garbage document in a console this deployment may not own silently kills
/// diagnostics the deployment configured for itself.
///
/// Asserted with a non-empty local list and a provider that serves something
/// unparseable, so a resolver that returned an empty vector here fails rather
/// than looking like the master was off.
#[test]
fn a_rejected_assignment_falls_back_to_the_local_list() {
    let serving_garbage = FeatureFlagClient::fixed_json([(
        SPACE_NET_GATEWAY_KNOWN_EGRESS_DOMAINS_FLAG.key(),
        serde_json::json!({"domain": ["typo.example.test"]}),
    )]);

    assert_eq!(
        launched_domains(&serving_garbage, &deploy_config("local.example.test")),
        ["local.example.test"]
    );
    // With no local list there is nothing to fall back to, so the answer is
    // still empty — the fallback is to local configuration, not to a default.
    assert_eq!(
        launched_domains(&serving_garbage, &deploy_config("")),
        Vec::<String>::new()
    );
}

/// Nothing resolved: the local list is the answer.
///
/// This is the whole point of the change — before it, a deployment that
/// configures no flag provider could not populate the list by any means.
#[test]
fn no_provider_launches_the_local_list() {
    assert_eq!(
        launched_domains(
            &FeatureFlagClient::disabled(),
            &deploy_config("Local.Example.Test., other.example.test")
        ),
        ["local.example.test", "other.example.test"]
    );
    assert_eq!(
        launched_domains(&FeatureFlagClient::disabled(), &deploy_config("")),
        Vec::<String>::new()
    );
}

/// An assignment replaces the local list rather than adding to it.
///
/// Asserted with both sides non-empty and disjoint, so a resolver that
/// concatenated them would fail here rather than read as a pass.
#[test]
fn an_assignment_replaces_the_local_list_rather_than_extending_it() {
    assert_eq!(
        launched_domains(
            &client_serving(&["from-provider.example.test"]),
            &deploy_config("local.example.test")
        ),
        ["from-provider.example.test"]
    );
}

/// An assignment that resolves to an empty list still wins over the local one.
///
/// "The provider said no domains" and "the provider said nothing" are
/// different answers, and only the second falls through to local configuration.
#[test]
fn an_empty_assignment_is_an_answer_and_not_a_fallthrough() {
    assert_eq!(
        launched_domains(&client_serving(&[]), &deploy_config("local.example.test")),
        Vec::<String>::new()
    );
}

/// The local list goes through the same `DomainName` validation an assignment
/// does, so a name a flag assignment would reject is rejected here too.
#[test]
fn the_local_list_is_normalized_and_validated_like_an_assignment() {
    assert_eq!(
        local_known_egress_domains(Some(
            " Egress-Proxy.Example.Test. , git-proxy.example.test "
        ))
        .unwrap(),
        known_egress_domains_from_assignment(serde_json::json!([
            "Egress-Proxy.Example.Test.",
            "git-proxy.example.test"
        ]))
        .unwrap()
    );
    // Empty members are separators, not domains, so a trailing comma is not an
    // error and does not become an empty argument.
    assert_eq!(
        local_known_egress_domains(Some("example.test,,")).unwrap(),
        local_known_egress_domains(Some("example.test")).unwrap()
    );
    assert!(local_known_egress_domains(None).unwrap().is_empty());
    assert!(local_known_egress_domains(Some("   ")).unwrap().is_empty());
}

/// One bad entry rejects the whole local list, matching the assignment path.
///
/// Dropping just the bad entry would launch a list nobody configured, and the
/// diagnostics would look healthy while quietly missing a domain.
#[test]
fn one_invalid_local_entry_rejects_the_whole_list() {
    assert!(matches!(
        local_known_egress_domains(Some("example.test,not a domain")),
        Err(KnownEgressLocalError::InvalidDomain { .. })
    ));
    assert!(matches!(
        local_known_egress_domains(Some(
            &["example.test"; MAX_KNOWN_EGRESS_DOMAINS + 1].join(",")
        )),
        Err(KnownEgressLocalError::TooManyDomains(_))
    ));
    // Exactly at the cap is accepted, on both paths. Without this, tightening
    // `>` to `>=` would reject a legal list and no test would notice.
    assert_eq!(
        local_known_egress_domains(Some(&["example.test"; MAX_KNOWN_EGRESS_DOMAINS].join(",")))
            .unwrap()
            .len(),
        MAX_KNOWN_EGRESS_DOMAINS
    );
    assert_eq!(
        known_egress_domains_from_assignment(serde_json::json!(vec![
            "example.test";
            MAX_KNOWN_EGRESS_DOMAINS
        ]))
        .unwrap()
        .len(),
        MAX_KNOWN_EGRESS_DOMAINS
    );
    // A rejected list leaves no local domains.
    let parsed = KnownEgressConfig::from_values(Some("not a domain"));
    assert!(parsed.domains.is_empty());
}

/// A rejected local list is distinguishable from one that was never set.
///
/// Both leave `domains` empty, so without a separate flag the two look
/// identical from outside the process — and "no domains" is also the default,
/// which makes a typo read as a deliberate choice. Asserted against an unset
/// list *and* an empty-but-present one, so the flag tracks "was rejected"
/// rather than merely "is empty".
#[test]
fn a_rejected_local_list_is_not_mistaken_for_an_unset_one() {
    let rejected = KnownEgressConfig::from_values(Some("not a domain"));
    assert!(rejected.local_list_rejected);
    assert!(rejected.domains.is_empty());

    for absent in [None, Some(""), Some("  "), Some(",")] {
        let parsed = KnownEgressConfig::from_values(absent);
        assert!(
            !parsed.local_list_rejected,
            "{absent:?} is an unset list, not a rejected one"
        );
        assert!(parsed.domains.is_empty());
    }

    // A list that parses leaves the flag clear even though it is non-empty,
    // so the flag means "rejected" and not "we looked at it".
    let accepted = KnownEgressConfig::from_values(Some("example.test"));
    assert!(!accepted.local_list_rejected);
    assert_eq!(accepted.domains.len(), 1);
}

#[test]
fn net_gateway_launch_config_fails_closed_on_invalid_reserved_dns_upstreams() {
    let feature_flags = FeatureFlagClient::disabled();
    let known_egress = KnownEgressConfig::from_values(None);

    let err = net_gateway_launch_config_with(
        &feature_flags,
        "sbx-1",
        &known_egress,
        Err(super::super::ReservedDnsUpstreamConfigError::NotUnicode),
    )
    .expect_err("invalid reserved DNS upstreams must fail gateway launch config");
    assert_eq!(
        err,
        super::super::ReservedDnsUpstreamConfigError::NotUnicode
    );

    let valid: pplx_space_net_common::ReservedDnsUpstreams = "10.0.0.2,10.0.0.3".parse().unwrap();
    let config =
        net_gateway_launch_config_with(&feature_flags, "sbx-1", &known_egress, Ok(Some(&valid)))
            .expect("valid reserved DNS upstreams must succeed");
    let args = netgtw_launch_args("sbx-1", false, None, &config);
    assert_eq!(
        flag_values(&args, "--reserved-dns-upstream"),
        ["10.0.0.2", "10.0.0.3"]
    );
}
