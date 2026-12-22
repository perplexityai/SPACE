use super::*;
use pplx_space_net_common::proto::NetworkPolicySource;
use pplx_space_net_common::{
    CredentialHeaderBindingV1, EffectiveNetworkPolicyRefScope, EgressForwardRuleV1,
    EgressForwardTargetV1, NetworkCredentialDestinationV1,
};
use pplx_space_sandbox_model::SandboxId;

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

fn row(
    own: Option<NetworkPolicyV1>,
    generation: i64,
    template: Option<&str>,
    template_policy: Option<(NetworkPolicyV1, i64)>,
) -> SandboxPolicyRow {
    let (template_network_policy_json, template_network_policy_generation) = match template_policy {
        Some((policy, generation)) => (Some(policy), Some(generation)),
        None => (None, None),
    };
    SandboxPolicyRow {
        sandbox_id: SandboxId::from_uuid(uuid::Uuid::from_u128(7)),
        template_id: template.map(str::to_owned),
        network_policy_json: own,
        network_policy_generation: generation,
        template_network_policy_json,
        template_network_policy_generation,
    }
}

/// A reference names an owner at a generation, so a policy without either
/// goes without one, and so does a rule-free policy while the setting is off.
/// A rule-bearing policy always carries one.
#[test]
fn a_sandbox_policy_names_a_reference_only_with_an_owner_and_generation_to_name() {
    use GuardedClusterPolicyWrites::{Emit, Off};
    let allow = NetworkPolicyV1::allow_all;
    let sandbox = "00000000-0000-0000-0000-000000000007";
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
            "an override at its own generation",
            Emit,
            row(Some(allow()), 3, Some("base"), Some((allow(), 9))),
            cluster(
                EffectiveNetworkPolicyRefScope::Sandbox,
                sandbox,
                3,
                &allow(),
            ),
        ),
        (
            "an inheritor at its template's generation",
            Emit,
            row(None, 3, Some("base"), Some((allow(), 9))),
            cluster(
                EffectiveNetworkPolicyRefScope::Template,
                "base",
                9,
                &allow(),
            ),
        ),
        (
            "an override at generation zero",
            Emit,
            row(Some(allow()), 0, None, None),
            None,
        ),
        (
            "an inheritor of a template at generation zero",
            Emit,
            row(None, 3, Some("base"), Some((allow(), 0))),
            None,
        ),
        (
            "an inheritor whose template is missing, so it takes deny-all",
            Emit,
            row(None, 3, Some("base"), None),
            None,
        ),
        (
            "an inheritor without a template",
            Emit,
            row(None, 3, None, None),
            None,
        ),
        (
            "a rule-free policy with the setting off",
            Off,
            row(Some(allow()), 3, None, None),
            None,
        ),
        (
            "a rule-bearing override with the setting off",
            Off,
            row(Some(rule_bearing_policy()), 3, None, None),
            cluster(
                EffectiveNetworkPolicyRefScope::Sandbox,
                sandbox,
                3,
                &rule_bearing_policy(),
            ),
        ),
        (
            "a rule-bearing default with the setting off",
            Off,
            row(None, 3, Some("base"), Some((rule_bearing_policy(), 9))),
            cluster(
                EffectiveNetworkPolicyRefScope::Template,
                "base",
                9,
                &rule_bearing_policy(),
            ),
        ),
    ];
    for (case, writes, row, expected) in cases {
        assert_eq!(
            expected_sandbox_policy_ref(&row, writes),
            expected,
            "{case}"
        );
    }
}

/// A template default names its template at its generation, under the same
/// rules: none at generation zero, where a template without a policy of its
/// own is answered with deny-all, and none for a rule-free default while the
/// setting is off.
#[test]
fn a_template_default_names_a_reference_only_with_a_generation_to_name() {
    use GuardedClusterPolicyWrites::{Emit, Off};
    let rule_free = NetworkPolicyV1::allow_all();
    let rule_bearing = rule_bearing_policy();
    let reference = |policy: &NetworkPolicyV1| {
        Some(
            EffectiveNetworkPolicyRef::cluster(
                EffectiveNetworkPolicyRefScope::Template,
                "base",
                9,
                network_policy_hash(policy),
            )
            .unwrap(),
        )
    };
    let deny_all = NetworkPolicyV1::deny_all();
    let cases = [
        (
            "a default while emitting",
            Emit,
            &rule_free,
            9,
            reference(&rule_free),
        ),
        ("the deny-all substitute", Emit, &deny_all, 0, None),
        (
            "a rule-free default with the setting off",
            Off,
            &rule_free,
            9,
            None,
        ),
        (
            "a rule-bearing default with the setting off",
            Off,
            &rule_bearing,
            9,
            reference(&rule_bearing),
        ),
        (
            "a rule-bearing default at generation zero",
            Off,
            &rule_bearing,
            0,
            None,
        ),
    ];
    for (case, writes, policy, generation, expected) in cases {
        assert_eq!(
            expected_template_policy_ref("base", policy, generation, writes),
            expected,
            "{case}"
        );
    }
}

#[test]
fn a_rule_bearing_policy_is_refused_to_a_reader_that_cant_carry_references() {
    let rule_free = NetworkPolicyV1::allow_all();
    let rule_bearing = rule_bearing_policy();
    refuse_forward_rules_without_guarded_read(false, [&rule_free])
        .expect("a rule-free batch goes to any reader");
    refuse_forward_rules_without_guarded_read(true, [&rule_free, &rule_bearing])
        .expect("a guarded reader takes forward rules");
    let refused = refuse_forward_rules_without_guarded_read(false, [&rule_free, &rule_bearing])
        .expect_err("an unguarded reader can't be given forward rules");
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
}

/// Once references are emitted, a cluster-authority report naming a
/// reference is recorded when the reference is the expected one, or when it
/// names the reported generation and the status would show the report stale.
/// Any other report contradicts the expected reference and isn't recorded:
/// other content at the expected generation, the expected source and
/// generation under another reference, or a reference at another generation
/// than the report. A report without a reference, a sandbox the cluster
/// names none for and a report under another authority are recorded as before
/// references.
#[test]
fn an_applied_report_is_recorded_unless_it_contradicts_the_expected_reference() {
    use GuardedClusterPolicyWrites::{Emit, Off};
    use NetworkPolicySource::{Override, Template};
    use PolicyAuthority::{Cluster, Local};
    let reference = |generation, policy: &NetworkPolicyV1| {
        EffectiveNetworkPolicyRef::cluster(
            EffectiveNetworkPolicyRefScope::Sandbox,
            "00000000-0000-0000-0000-000000000007",
            generation,
            network_policy_hash(policy),
        )
        .unwrap()
    };
    let expected = reference(3, &NetworkPolicyV1::allow_all());
    let template_expected = EffectiveNetworkPolicyRef::cluster(
        EffectiveNetworkPolicyRefScope::Template,
        "refs-base",
        3,
        network_policy_hash(&NetworkPolicyV1::deny_all()),
    )
    .unwrap();
    let same = expected.to_string();
    let other_content = reference(3, &NetworkPolicyV1::deny_all()).to_string();
    let other_generation = reference(2, &NetworkPolicyV1::allow_all()).to_string();
    let local_template = EffectiveNetworkPolicyRef::local(
        EffectiveNetworkPolicyRefScope::Template,
        "refs-base",
        network_policy_hash(&NetworkPolicyV1::allow_all()),
    )
    .unwrap()
    .to_string();
    let reported =
        |authority, source, generation, published| (authority, source, generation, published);
    let cases = [
        (
            "the expected reference",
            Emit,
            reported(Some(Cluster), Override, 3, same.as_str()),
            Some(&expected),
            true,
        ),
        (
            "other content at that generation",
            Emit,
            reported(Some(Cluster), Override, 3, &other_content),
            Some(&expected),
            false,
        ),
        (
            "another generation",
            Emit,
            reported(Some(Cluster), Override, 2, &other_generation),
            Some(&expected),
            true,
        ),
        (
            "a reference at another generation than the report",
            Emit,
            reported(Some(Cluster), Override, 3, &other_generation),
            Some(&expected),
            false,
        ),
        (
            "an override at the expected template generation",
            Emit,
            reported(Some(Cluster), Override, 3, same.as_str()),
            Some(&template_expected),
            true,
        ),
        (
            "the expected source and generation under another reference",
            Emit,
            reported(Some(Cluster), Template, 3, same.as_str()),
            Some(&template_expected),
            false,
        ),
        (
            "a local reference under cluster authority",
            Emit,
            reported(Some(Cluster), Override, 3, &local_template),
            Some(&expected),
            false,
        ),
        (
            "an unparsable reference",
            Emit,
            reported(Some(Cluster), Override, 3, "not a reference"),
            Some(&expected),
            false,
        ),
        (
            "no reference",
            Emit,
            reported(Some(Cluster), Override, 3, ""),
            Some(&expected),
            true,
        ),
        (
            "none expected",
            Emit,
            reported(Some(Cluster), Override, 3, &other_content),
            None,
            true,
        ),
        (
            "a local-authority report",
            Emit,
            reported(Some(Local), Override, 3, &other_content),
            Some(&expected),
            true,
        ),
        (
            "a report without an authority",
            Emit,
            reported(None, Override, 3, &other_content),
            Some(&expected),
            true,
        ),
        (
            "the setting off",
            Off,
            reported(Some(Cluster), Override, 3, &other_content),
            Some(&expected),
            true,
        ),
    ];
    for (case, writes, (authority, source, generation, published), expected, recordable) in cases {
        assert_eq!(
            applied_report_is_recordable(
                writes, authority, source, generation, published, expected
            ),
            recordable,
            "{case}"
        );
    }
}
