//! An update without an expected policy reference can't replace or clear a
//! stored override that has forward rules, or store one.

use super::*;

/// A policy with one forward rule. Writers reject rules until they accept
/// them, but the store writes JSON, so a test can place one.
fn with_forward_rule() -> NetworkPolicyV1 {
    let mut policy = NetworkPolicyV1::deny_all();
    policy.tls_interception = pplx_space_net_common::TlsInterception::On;
    policy.egress.allow = vec![
        pplx_space_net_common::EgressDestinationV1::Domain("api.example.test".parse().unwrap())
            .into(),
    ];
    policy.egress.forward_rules = vec![pplx_space_net_common::EgressForwardRuleV1 {
        rule_id: "forward".to_string(),
        destination: pplx_space_net_common::NetworkCredentialDestinationV1::new(
            "api.example.test".parse().unwrap(),
            None,
            None,
        )
        .unwrap(),
        target: pplx_space_net_common::EgressForwardTargetV1::new(
            "proxy.example.net".parse().unwrap(),
            None,
            None,
        )
        .unwrap(),
        credential_header_bindings: Vec::new(),
    }];
    policy
}

fn sandbox_with_override(
    override_policy: NetworkPolicyV1,
    authority: PolicyAuthority,
) -> Connection {
    let conn = test_conn();
    insert_test_sandbox(
        &conn,
        TestSandboxInsert {
            network_policy_override: Some(override_policy),
            network_policy_generation: 5,
            network_policy_authority: authority,
            ..TestSandboxInsert::new("sandbox", "policy01", SandboxState::Started)
        },
    );
    conn
}

fn stored(conn: &Connection) -> (Option<NetworkPolicyV1>, u64) {
    let row = get_sandbox(conn, "sandbox").unwrap().unwrap();
    (row.network_policy_override, row.network_policy_generation)
}

#[test]
fn an_unguarded_update_leaves_a_stored_override_with_forward_rules() {
    let conn = sandbox_with_override(with_forward_rule(), PolicyAuthority::Cluster);
    let replace = |forward_rules| {
        update_network_policy_override(
            &conn,
            "sandbox",
            Some(&NetworkPolicyV1::allow_all()),
            6,
            PolicyAuthority::Cluster,
            false,
            false,
            forward_rules,
        )
        .unwrap()
        .decision
    };

    let unguarded = ForwardRulesWrite::Unguarded {
        template_default_has_rules: false,
    };
    assert_eq!(
        replace(unguarded),
        NetworkPolicyOverrideUpdate::RefusedUnguarded
    );
    assert_eq!(stored(&conn), (Some(with_forward_rule()), 5));

    assert_eq!(
        replace(ForwardRulesWrite::Guarded),
        NetworkPolicyOverrideUpdate::Apply
    );
    assert_eq!(stored(&conn), (Some(NetworkPolicyV1::allow_all()), 6));
}

#[test]
fn an_unguarded_update_cannot_store_forward_rules() {
    let conn = sandbox_with_override(NetworkPolicyV1::deny_all(), PolicyAuthority::Cluster);

    let outcome = update_network_policy_override(
        &conn,
        "sandbox",
        Some(&with_forward_rule()),
        6,
        PolicyAuthority::Cluster,
        true,
        true,
        ForwardRulesWrite::Unguarded {
            template_default_has_rules: false,
        },
    )
    .unwrap();

    assert_eq!(
        outcome,
        NetworkPolicyOverrideUpdateOutcome {
            decision: NetworkPolicyOverrideUpdate::RefusedUnguarded,
            queued_live_gateway: false,
            queued_dirty_ref: false,
        }
    );
    assert_eq!(stored(&conn), (Some(NetworkPolicyV1::deny_all()), 5));
}

#[test]
fn an_unguarded_local_clear_leaves_an_override_with_forward_rules() {
    let conn = sandbox_with_override(with_forward_rule(), PolicyAuthority::Local);

    let outcome = clear_local_network_policy(
        &conn,
        "sandbox",
        true,
        true,
        ForwardRulesWrite::Unguarded {
            template_default_has_rules: false,
        },
    )
    .unwrap();

    assert_eq!(
        outcome.decision,
        NetworkPolicyOverrideUpdate::RefusedUnguarded
    );
    assert_eq!(stored(&conn), (Some(with_forward_rule()), 5));
}

/// A request the store wouldn't act on changes nothing, so it isn't refused:
/// a cluster update leaves a locally owned override, and resending the stored
/// override only repairs delivery.
#[test]
fn an_unguarded_request_that_changes_nothing_is_not_refused() {
    let conn = sandbox_with_override(with_forward_rule(), PolicyAuthority::Local);
    let cluster_update = update_network_policy_override(
        &conn,
        "sandbox",
        None,
        9,
        PolicyAuthority::Cluster,
        false,
        false,
        ForwardRulesWrite::Unguarded {
            template_default_has_rules: false,
        },
    )
    .unwrap();
    assert_eq!(cluster_update.decision, NetworkPolicyOverrideUpdate::Skip);
    assert_eq!(stored(&conn), (Some(with_forward_rule()), 5));

    let conn = sandbox_with_override(with_forward_rule(), PolicyAuthority::Cluster);
    let resend = update_network_policy_override(
        &conn,
        "sandbox",
        Some(&with_forward_rule()),
        5,
        PolicyAuthority::Cluster,
        false,
        false,
        ForwardRulesWrite::Unguarded {
            template_default_has_rules: false,
        },
    )
    .unwrap();
    assert_eq!(resend.decision, NetworkPolicyOverrideUpdate::Skip);
    assert_eq!(stored(&conn), (Some(with_forward_rule()), 5));
}

/// When the template default has forward rules, an unguarded request can't
/// move a sandbox off it or onto it.
#[test]
fn an_unguarded_change_to_or_from_a_template_default_with_forward_rules_is_refused() {
    let with_rules = ForwardRulesWrite::Unguarded {
        template_default_has_rules: true,
    };
    let conn = test_conn();
    insert_test_sandbox(
        &conn,
        TestSandboxInsert {
            network_policy_generation: 5,
            ..TestSandboxInsert::new("sandbox", "policy01", SandboxState::Started)
        },
    );
    let set_override = update_network_policy_override(
        &conn,
        "sandbox",
        Some(&NetworkPolicyV1::allow_all()),
        6,
        PolicyAuthority::Cluster,
        false,
        false,
        with_rules,
    )
    .unwrap();
    assert_eq!(
        set_override.decision,
        NetworkPolicyOverrideUpdate::RefusedUnguarded
    );
    assert_eq!(stored(&conn), (None, 5));

    let conn = sandbox_with_override(NetworkPolicyV1::deny_all(), PolicyAuthority::Cluster);
    let inherit = |forward_rules| {
        update_network_policy_override(
            &conn,
            "sandbox",
            None,
            6,
            PolicyAuthority::Cluster,
            false,
            false,
            forward_rules,
        )
        .unwrap()
        .decision
    };
    assert_eq!(
        inherit(with_rules),
        NetworkPolicyOverrideUpdate::RefusedUnguarded
    );
    assert_eq!(stored(&conn), (Some(NetworkPolicyV1::deny_all()), 5));
    let without_rules = ForwardRulesWrite::Unguarded {
        template_default_has_rules: false,
    };
    assert_eq!(inherit(without_rules), NetworkPolicyOverrideUpdate::Apply);
    assert_eq!(stored(&conn), (None, 6));

    let conn = sandbox_with_override(NetworkPolicyV1::deny_all(), PolicyAuthority::Local);
    let clear = clear_local_network_policy(&conn, "sandbox", false, false, with_rules).unwrap();
    assert_eq!(
        clear.decision,
        NetworkPolicyOverrideUpdate::RefusedUnguarded
    );
    assert_eq!(stored(&conn), (Some(NetworkPolicyV1::deny_all()), 5));
}

/// A pool adoption writes the adopted sandbox's policy in its own
/// transaction. Without an expected digest it can't replace a donor's stored
/// override that has forward rules, or store one; it answers whether it wrote.
#[test]
fn an_unguarded_adoption_write_leaves_a_donor_override_with_forward_rules() {
    let deny_all = NetworkPolicyV1::deny_all();
    let unguarded = ForwardRulesWrite::Unguarded {
        template_default_has_rules: false,
    };
    // (case, donor override, requested override, forward_rules, writes)
    let cases = [
        (
            "donor rules",
            Some(with_forward_rule()),
            Some(&deny_all),
            unguarded,
            false,
        ),
        (
            "donor rules, inheriting",
            Some(with_forward_rule()),
            None,
            unguarded,
            false,
        ),
        (
            "requested rules",
            Some(deny_all.clone()),
            Some(&with_forward_rule()),
            unguarded,
            false,
        ),
        (
            "inherited rules",
            Some(deny_all.clone()),
            None,
            ForwardRulesWrite::Unguarded {
                template_default_has_rules: true,
            },
            false,
        ),
        (
            "guarded",
            Some(with_forward_rule()),
            None,
            ForwardRulesWrite::Guarded,
            true,
        ),
        ("no rules", Some(deny_all.clone()), None, unguarded, true),
    ];
    for (case, donor, requested, forward_rules, writes) in cases {
        let conn = sandbox_with_override(donor.clone().unwrap(), PolicyAuthority::Cluster);

        let wrote = adopt_network_policy_fields(
            &conn,
            "sandbox",
            requested,
            7,
            PolicyAuthority::Cluster,
            forward_rules,
        )
        .unwrap();

        assert_eq!(wrote, writes, "{case}");
        let expected = if writes {
            (requested.cloned(), 7)
        } else {
            (donor, 5)
        };
        assert_eq!(stored(&conn), expected, "{case}");
    }
}
