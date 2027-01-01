use super::*;
use pplx_space_net_common::{
    CredentialHeaderBindingV1, EgressForwardRuleV1, EgressForwardTargetV1,
    NetworkCredentialDestinationV1,
};

fn rule_bearing_policy() -> NetworkPolicyV1 {
    let mut policy = NetworkPolicyV1::deny_all();
    policy.egress.forward_rules = vec![EgressForwardRuleV1 {
        rule_id: "r1".into(),
        destination: NetworkCredentialDestinationV1::new(
            "api.example.test".parse().unwrap(),
            None,
            None,
        )
        .unwrap(),
        target: EgressForwardTargetV1::new("proxy.example.net".parse().unwrap(), None, None)
            .unwrap(),
        credential_header_bindings: vec![CredentialHeaderBindingV1 {
            header_name: "authorization".into(),
            credential_reference_id: "00000000-0000-4000-8000-000000000001".parse().unwrap(),
        }],
    }];
    policy
}

/// Unset and off values read as off, the shared on values as emit, and an
/// unrecognized value as off.
#[test]
fn the_setting_reads_as_emit_only_for_an_on_value() {
    use GuardedClusterPolicyWrites::{Emit, Off};
    for (raw, expected) in [
        (None, Off),
        (Some("false"), Off),
        (Some("0"), Off),
        (Some("off"), Off),
        (Some("true"), Emit),
        (Some("1"), Emit),
        (Some(" On "), Emit),
        (Some("emit"), Off),
        (Some(""), Off),
    ] {
        assert_eq!(
            GuardedClusterPolicyWrites::from_setting(raw),
            expected,
            "{raw:?}"
        );
    }
}

/// A rule-free policy has a reference only while emitting; a rule-bearing
/// policy has one either way.
#[test]
fn a_policy_with_forward_rules_is_referenced_with_the_setting_off() {
    use GuardedClusterPolicyWrites::{Emit, Off};
    let rule_free = NetworkPolicyV1::allow_all();
    let rule_bearing = rule_bearing_policy();
    assert!(!Off.references(&rule_free));
    assert!(Emit.references(&rule_free));
    assert!(Off.references(&rule_bearing));
    assert!(Emit.references(&rule_bearing));
}

/// The reference names the scope, owner and generation it's given and the
/// policy's digest; there's none at generation zero, for an owner the
/// format can't carry, or for a rule-free policy with the setting off.
#[test]
fn a_reference_names_its_owner_generation_and_digest() {
    use EffectiveNetworkPolicyRefScope::{Sandbox, Template};
    use GuardedClusterPolicyWrites::{Emit, Off};
    let allow = NetworkPolicyV1::allow_all();
    let rules = rule_bearing_policy();
    let cluster = |scope, owner: &str, generation, policy: &NetworkPolicyV1| {
        Some(
            EffectiveNetworkPolicyRef::cluster(
                scope,
                owner,
                generation,
                network_policy_hash(policy),
            )
            .unwrap(),
        )
    };
    let cases = [
        (
            "an override while emitting",
            Emit,
            Sandbox,
            "sbx",
            3,
            &allow,
            cluster(Sandbox, "sbx", 3, &allow),
        ),
        (
            "an inheritor while emitting",
            Emit,
            Template,
            "base",
            9,
            &allow,
            cluster(Template, "base", 9, &allow),
        ),
        (
            "a rule-bearing default while emitting",
            Emit,
            Template,
            "base",
            9,
            &rules,
            cluster(Template, "base", 9, &rules),
        ),
        (
            "a rule-free policy with the setting off",
            Off,
            Sandbox,
            "sbx",
            3,
            &allow,
            None,
        ),
        (
            "a rule-bearing override with the setting off",
            Off,
            Sandbox,
            "sbx",
            3,
            &rules,
            cluster(Sandbox, "sbx", 3, &rules),
        ),
        (
            "a rule-bearing default with the setting off",
            Off,
            Template,
            "base",
            9,
            &rules,
            cluster(Template, "base", 9, &rules),
        ),
        ("generation zero", Emit, Sandbox, "sbx", 0, &rules, None),
        ("an empty owner", Emit, Template, "", 9, &rules, None),
        (
            "an owner holding ':'",
            Emit,
            Template,
            "a:b",
            9,
            &rules,
            None,
        ),
    ];
    for (case, writes, scope, owner, generation, policy, expected) in cases {
        assert_eq!(
            expected_cluster_policy_ref(writes, scope, owner, generation, policy),
            expected,
            "{case}"
        );
    }
    let reference = expected_cluster_policy_ref(Emit, Template, "base", 9, &allow).unwrap();
    assert_eq!(reference.scope(), Some(Template));
    assert_eq!(reference.generation(), Some(9));
    assert_ne!(
        expected_cluster_policy_ref(Emit, Template, "base", 9, &rules),
        Some(reference),
        "another policy at the same owner and generation names another digest"
    );
}
