use super::*;

#[cfg(target_os = "linux")]
mod linux;

fn strings(entries: &[&str]) -> Vec<String> {
    entries.iter().map(ToString::to_string).collect()
}

pub(super) fn exceptions(allow: &[&str], deny: &[&str]) -> GuestEgressExceptions {
    GuestEgressExceptions::resolve(&strings(allow), &strings(deny), None, None).unwrap()
}

#[test]
fn allow_destinations_accept_only_one_unicast_address_and_tcp_port() {
    let accepted = exceptions(
        &["10.0.0.5:443", "100.64.1.7:8080", "172.20.0.10:5432"],
        &[],
    );
    assert_eq!(
        accepted.allow_destinations().collect::<Vec<_>>(),
        ["10.0.0.5:443", "100.64.1.7:8080", "172.20.0.10:5432"]
    );

    for refused in [
        "10.0.0.0/8:443",
        "10.0.0.5/32:443",
        "10.0.0.5",
        "10.0.0.5:0",
        "10.0.0.5:*",
        "10.0.0.5:65536",
        "010.0.0.5:443",
        "[::1]:443",
        "example.internal:443",
        "",
        "127.0.0.1:443",
        "169.254.169.254:80",
        "169.254.170.2:80",
        "169.254.0.21:443",
        "10.11.0.1:443",
        "10.12.255.254:443",
        "0.0.0.0:443",
        "255.255.255.255:443",
        "224.0.0.1:443",
    ] {
        let error = GuestEgressExceptions::resolve(&strings(&[refused]), &[], None, None)
            .expect_err(refused);
        assert!(
            matches!(error, GuestEgressConfigError::Invalid { setting, .. } if setting == ALLOW_FILE_KEY),
            "{refused}: {error}"
        );
    }
}

#[test]
fn deny_cidrs_accept_only_canonical_ranges_that_spare_the_guest_gateway() {
    let accepted = exceptions(&[], &["100.64.0.0/10", "198.18.0.0/15", "203.0.113.9/32"]);
    assert_eq!(
        accepted.deny_cidrs().collect::<Vec<_>>(),
        ["100.64.0.0/10", "198.18.0.0/15", "203.0.113.9/32"]
    );

    for refused in [
        "100.64.0.0",
        "100.64.0.0/0",
        "100.64.0.0/33",
        "100.64.0.1/10",
        "fd00::/8",
        "100.64.0.0/ten",
        "169.254.0.0/16",
        "169.254.0.0/24",
        "128.0.0.0/1",
    ] {
        let error = GuestEgressExceptions::resolve(&[], &strings(&[refused]), None, None)
            .expect_err(refused);
        assert!(
            matches!(error, GuestEgressConfigError::Invalid { setting, .. } if setting == DENY_FILE_KEY),
            "{refused}: {error}"
        );
    }
}

#[test]
fn duplicate_and_excess_entries_fail_instead_of_collapsing() {
    assert!(matches!(
        GuestEgressExceptions::resolve(
            &strings(&["10.0.0.5:443", "10.0.0.5:443"]),
            &[],
            None,
            None
        ),
        Err(GuestEgressConfigError::Invalid { .. })
    ));
    assert!(matches!(
        GuestEgressExceptions::resolve(
            &[],
            &strings(&["100.64.0.0/10", "100.64.0.0/10"]),
            None,
            None
        ),
        Err(GuestEgressConfigError::Invalid { .. })
    ));
    let many: Vec<_> = (1..=MAX_ENTRIES + 1)
        .map(|host| format!("10.0.{}.{}:443", host / 256, host % 256))
        .collect();
    assert!(matches!(
        GuestEgressExceptions::resolve(&many, &[], None, None),
        Err(GuestEgressConfigError::TooMany { count, .. }) if count == MAX_ENTRIES + 1
    ));
}

#[test]
fn environment_replaces_the_file_list_of_its_own_kind() {
    let file_allow = strings(&["10.0.0.5:443"]);
    let file_deny = strings(&["100.64.0.0/10"]);
    let resolved = GuestEgressExceptions::resolve(
        &file_allow,
        &file_deny,
        Some(" 10.0.0.6:443 , 10.0.0.7:8443 "),
        None,
    )
    .unwrap();
    assert_eq!(
        resolved.allow_destinations().collect::<Vec<_>>(),
        ["10.0.0.6:443", "10.0.0.7:8443"]
    );
    assert_eq!(resolved.deny_cidrs().collect::<Vec<_>>(), ["100.64.0.0/10"]);

    let error =
        GuestEgressExceptions::resolve(&file_allow, &file_deny, None, Some("100.64.0.0/10,"))
            .unwrap_err();
    assert!(
        matches!(error, GuestEgressConfigError::Invalid { setting, .. } if setting == DENY_ENV),
        "{error}"
    );
}

#[test]
fn no_exceptions_leave_the_packaged_policy_byte_identical() {
    let packaged = crate::firewall::packaged_pre_tproxy_guardrails_policy_for_test();
    assert_eq!(
        GuestEgressExceptions::default()
            .wrap_pre_tproxy_policy(packaged)
            .unwrap(),
        packaged
    );
}

#[test]
fn deny_rules_follow_the_established_return() {
    let packaged = crate::firewall::packaged_pre_tproxy_guardrails_policy_for_test();
    let configured = exceptions(&["10.0.0.5:443"], &["100.64.0.0/10", "203.0.113.9/32"]);
    let commands: Vec<Value> = serde_json::from_str(&format!(
        "[{}]",
        configured.wrap_pre_tproxy_policy(packaged).unwrap()
    ))
    .unwrap();
    let rules: Vec<&Value> = commands
        .iter()
        .map(|command| &command["add"]["rule"])
        .collect();
    let comment = |rule: &Value| rule["comment"].as_str().unwrap_or_default().to_owned();
    let established = rules
        .iter()
        .position(|rule| comment(rule) == "pre-tproxy-allow-established-related")
        .unwrap();

    let mut denies = 0;
    for (position, rule) in rules.iter().enumerate() {
        if comment(rule).starts_with("operator-egress-deny-") {
            denies += 1;
            assert!(position > established, "{rule}");
        }
    }
    assert_eq!(denies, 2);
}

/// The pre-TPROXY chain as `nft -j list chain` prints it after installing
/// the node-manager guards and then `rules`: handles, a bare `ct state`
/// value and no `meta l4proto tcp` in a rule with a later `tcp` match.
fn listed_chain(rules: &str) -> Value {
    let guard = |comment: &str| json!({ "add": { "rule": { "comment": comment, "expr": [{ "drop": null }] } } });
    let mut commands = vec![guard(SOURCE_GUARD_COMMENT), guard(MPTCP_GUARD_COMMENT)];
    commands.extend(serde_json::from_str::<Vec<Value>>(&format!("[{rules}]")).unwrap());
    listing(commands)
}

/// The pre-TPROXY chain of a namespace ruleset as `nft -j list chain`
/// prints it, as [`listed_chain`] does.
pub(crate) fn listed_pre_tproxy_chain(namespace_rules: &str) -> Value {
    let rules: Value = serde_json::from_str(namespace_rules).unwrap();
    listing(
        rules["nftables"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|command| {
                command.pointer("/add/rule/chain") == Some(&json!(PRE_TPROXY_GUARDRAILS_CHAIN))
            })
            .cloned()
            .collect(),
    )
}

fn listing(commands: Vec<Value>) -> Value {
    let mut entries = vec![json!({ "metainfo": { "json_schema_version": 1 } })];
    for (handle, command) in commands.into_iter().enumerate() {
        let mut rule = command["add"]["rule"].clone();
        rule["handle"] = json!(handle + 2);
        let expr = rule["expr"].as_array_mut().unwrap();
        let tcp_match =
            |expr: &Value| expr.pointer("/match/left/payload/protocol") == Some(&json!("tcp"));
        if let Some(protocol) = expr.iter().position(|expr| *expr == tcp())
            && expr.iter().skip(protocol + 1).any(tcp_match)
        {
            expr.remove(protocol);
        }
        for expr in rule["expr"].as_array_mut().unwrap() {
            if expr.pointer("/match/left/ct/key") == Some(&json!("state"))
                && expr["match"]["right"] == json!({ "set": ["new"] })
            {
                expr["match"]["op"] = json!("==");
                expr["match"]["right"] = json!("new");
            }
        }
        entries.push(json!({ "rule": rule }));
    }
    json!({ "nftables": entries })
}

#[test]
fn chain_validation_requires_exactly_the_configured_exceptions_in_order() {
    let packaged = crate::firewall::packaged_pre_tproxy_guardrails_policy_for_test();
    let configured = exceptions(&["10.0.0.5:443", "172.20.0.10:5432"], &["100.64.0.0/10"]);
    let chain = listed_chain(&configured.wrap_pre_tproxy_policy(packaged).unwrap());
    configured.validate_chain(&chain).unwrap();
    GuestEgressExceptions::default()
        .validate_chain(&listed_chain(packaged))
        .unwrap();

    for stale in [
        GuestEgressExceptions::default(),
        exceptions(&["10.0.0.5:443"], &["100.64.0.0/10"]),
        exceptions(&["172.20.0.10:5432", "10.0.0.5:443"], &["100.64.0.0/10"]),
        exceptions(&["10.0.0.5:443", "172.20.0.10:5433"], &["100.64.0.0/10"]),
        exceptions(&["10.0.0.5:443", "172.20.0.10:5432"], &["100.64.0.0/11"]),
        exceptions(&["10.0.0.5:443", "172.20.0.10:5432"], &[]),
    ] {
        assert!(stale.validate_chain(&chain).is_err(), "{stale:?}");
        assert!(
            configured
                .validate_chain(&listed_chain(
                    &stale.wrap_pre_tproxy_policy(packaged).unwrap()
                ))
                .is_err()
        );
    }

    let mut widened = chain.clone();
    let accept = widened["nftables"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|entry| entry["rule"]["comment"] == "operator-egress-allow-10.0.0.5-tcp-443")
        .unwrap();
    accept["rule"]["expr"].as_array_mut().unwrap().remove(3);
    assert!(configured.validate_chain(&widened).is_err());

    // A deny narrowed to TCP: nft lists the protocol match because no `tcp`
    // match follows it.
    let mut narrowed = chain.clone();
    let deny = narrowed["nftables"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|entry| entry["rule"]["comment"] == "operator-egress-deny-100.64.0.0-10")
        .unwrap();
    deny["rule"]["expr"]
        .as_array_mut()
        .unwrap()
        .insert(1, tcp());
    assert!(configured.validate_chain(&narrowed).is_err());

    // Each exception moved where it does not do its job: an accept after the
    // RFC1918 drop or before a guard, a drop before a packaged rule.
    for (comment, before) in [
        (
            "operator-egress-allow-172.20.0.10-tcp-5432",
            "platform-egress-pre-tproxy-guardrail-rfc1918-172",
        ),
        (
            "operator-egress-allow-10.0.0.5-tcp-443",
            MPTCP_GUARD_COMMENT,
        ),
        (
            "operator-egress-allow-10.0.0.5-tcp-443",
            SOURCE_GUARD_COMMENT,
        ),
        (
            "operator-egress-deny-100.64.0.0-10",
            "platform-egress-pre-tproxy-guardrail-rfc1918-192",
        ),
    ] {
        let moved = move_rule_before(&chain, comment, before);
        assert!(
            configured.validate_chain(&moved).is_err(),
            "{comment} before {before}"
        );
    }
    let wide = exceptions(&["10.0.0.5:443"], &[]);
    let chain = listed_chain(&wide.wrap_pre_tproxy_policy(packaged).unwrap());
    wide.validate_chain(&chain).unwrap();
    let moved = move_rule_before(
        &chain,
        "operator-egress-allow-10.0.0.5-tcp-443",
        "pre-tproxy-allow-established-related",
    );
    assert!(wide.validate_chain(&moved).is_err());
}

fn move_rule_before(chain: &Value, comment: &str, before: &str) -> Value {
    let mut chain = chain.clone();
    let entries = chain["nftables"].as_array_mut().unwrap();
    let from = entries
        .iter()
        .position(|entry| entry["rule"]["comment"] == comment)
        .unwrap();
    let rule = entries.remove(from);
    let to = entries
        .iter()
        .position(|entry| entry["rule"]["comment"] == before)
        .unwrap();
    entries.insert(to, rule);
    chain
}

// Catches accepts placed anywhere but just before a closing run of RFC1918
// drops: into a policy without an RFC1918 drop, or one with another rule
// after it.
// A node manager refuses such a policy at startup, and a namespace built so
// fails validation.
#[test]
fn accepts_go_only_into_a_policy_that_ends_with_its_rfc1918_drops() {
    let packaged = crate::firewall::packaged_pre_tproxy_guardrails_policy_for_test();
    let commands: Vec<Value> = serde_json::from_str(&format!("[{packaged}]")).unwrap();
    let joined = |commands: &[Value]| {
        commands
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(",")
    };
    let comment = |command: &Value| {
        command["add"]["rule"]["comment"]
            .as_str()
            .unwrap_or_default()
            .to_owned()
    };
    let configured = exceptions(&["10.0.0.5:443"], &[]);

    let without: Vec<Value> = commands
        .iter()
        .filter(|command| !comment(command).starts_with(RFC1918_COMMENT_PREFIX))
        .cloned()
        .collect();
    assert!(matches!(
        configured.wrap_pre_tproxy_policy(&joined(&without)),
        Err(GuestEgressPolicyError::NoRfc1918Drop)
    ));
    exceptions(&[], &["100.64.0.0/10"])
        .wrap_pre_tproxy_policy(&joined(&without))
        .unwrap();
    let imds = "platform-egress-pre-tproxy-guardrail-cloud-imds";
    let mut late = commands.clone();
    let rule = late.remove(late.iter().position(|c| comment(c) == imds).unwrap());
    late.push(rule);
    assert!(matches!(
        configured.wrap_pre_tproxy_policy(&joined(&late)),
        Err(GuestEgressPolicyError::RuleAfterRfc1918Drop { comment }) if comment == imds
    ));

    let chain = listed_chain(&configured.wrap_pre_tproxy_policy(packaged).unwrap());
    configured.validate_chain(&chain).unwrap();
    let mut late = chain.clone();
    let entries = late["nftables"].as_array_mut().unwrap();
    let rule = entries.remove(
        entries
            .iter()
            .position(|entry| entry["rule"]["comment"] == imds)
            .unwrap(),
    );
    entries.push(rule);
    assert!(configured.validate_chain(&late).is_err());
    let mut guardless = chain;
    guardless["nftables"]
        .as_array_mut()
        .unwrap()
        .retain(|entry| entry["rule"]["comment"] != SOURCE_GUARD_COMMENT);
    let error = configured.validate_chain(&guardless).unwrap_err();
    assert!(error.contains("lacks a guard"), "{error}");
}
