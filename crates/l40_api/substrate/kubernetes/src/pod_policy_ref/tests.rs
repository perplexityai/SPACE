use super::*;
use GuardedClusterPolicyWrites::{Emit, Off};
use pplx_space_net_common::EffectiveNetworkPolicyRefScope;
use pplx_space_net_common::{
    CredentialHeaderBindingV1, EgressForwardRuleV1, EgressForwardTargetV1,
    NetworkCredentialDestinationV1, network_policy_hash,
};

const TEMPLATE: &str = "seed";

fn sandbox_id() -> SandboxId {
    SandboxId::from_uuid(uuid::Uuid::from_u128(0x5a))
}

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

fn override_policy(
    writes: GuardedClusterPolicyWrites,
    policy: &NetworkPolicyV1,
    generation: u64,
) -> PodNetworkPolicy {
    PodNetworkPolicy::resolve(
        writes,
        PodNetworkPolicyInputs {
            sandbox_id: sandbox_id(),
            override_policy: Some((policy, generation)),
            template: Some(TEMPLATE),
            template_policy: Some((&NetworkPolicyV1::allow_all(), 9)),
        },
    )
}

fn inherited_policy(
    writes: GuardedClusterPolicyWrites,
    template_policy: Option<(&NetworkPolicyV1, u64)>,
) -> PodNetworkPolicy {
    PodNetworkPolicy::resolve(
        writes,
        PodNetworkPolicyInputs {
            sandbox_id: sandbox_id(),
            override_policy: None,
            template: Some(TEMPLATE),
            template_policy,
        },
    )
}

fn sandbox_ref(generation: u64, policy: &NetworkPolicyV1) -> EffectiveNetworkPolicyRef {
    EffectiveNetworkPolicyRef::cluster(
        EffectiveNetworkPolicyRefScope::Sandbox,
        sandbox_id().to_string(),
        generation,
        network_policy_hash(policy),
    )
    .unwrap()
}

fn template_ref(generation: u64, policy: &NetworkPolicyV1) -> EffectiveNetworkPolicyRef {
    EffectiveNetworkPolicyRef::cluster(
        EffectiveNetworkPolicyRefScope::Template,
        TEMPLATE,
        generation,
        network_policy_hash(policy),
    )
    .unwrap()
}

/// A Pod that can send a reference: an activation's execution, not gVisor,
/// not a runtime upgrade.
fn complete() -> PodBuildIdentity {
    PodBuildIdentity {
        execution_generation: 3,
        has_activation_attempt: true,
        gvisor: false,
        runtime_upgrade: false,
    }
}

/// An override is annotated at the sandbox's generation and names the
/// sandbox at that generation; an inherited template policy is seeded at 0
/// and names the template at the template's generation; an inherited
/// default names nothing.
#[test]
fn a_pod_policy_names_its_owner_at_the_owners_generation() {
    let rule_free = NetworkPolicyV1::allow_all();
    let overridden = override_policy(Emit, &rule_free, 4);
    assert_eq!(overridden.policy, rule_free);
    assert_eq!(overridden.generation, 4);
    assert_eq!(overridden.reference(), Some(&sandbox_ref(4, &rule_free)));

    let template_policy = NetworkPolicyV1::deny_all();
    let inherited = inherited_policy(Emit, Some((&template_policy, 7)));
    assert_eq!(inherited.policy, template_policy);
    assert_eq!(inherited.generation, 0);
    assert_eq!(
        inherited.reference(),
        Some(&template_ref(7, &template_policy))
    );

    let defaulted = inherited_policy(Emit, None);
    assert_eq!(defaulted.policy, NetworkPolicyV1::default());
    assert_eq!(defaulted.generation, 0);
    assert_eq!(defaulted.reference(), None);
}

/// With emission off, only a policy with forward rules names a reference.
#[test]
fn with_emission_off_only_forward_rules_name_a_reference() {
    let rule_free = NetworkPolicyV1::allow_all();
    let rule_bearing = rule_bearing_policy();
    assert_eq!(override_policy(Off, &rule_free, 4).reference(), None);
    assert_eq!(
        inherited_policy(Off, Some((&rule_free, 7))).reference(),
        None
    );
    assert_eq!(
        override_policy(Off, &rule_bearing, 4).reference(),
        Some(&sandbox_ref(4, &rule_bearing))
    );
    assert_eq!(
        inherited_policy(Off, Some((&rule_bearing, 7))).reference(),
        Some(&template_ref(7, &rule_bearing))
    );
}

/// Each Pod build renders the reference, none, or no Pod: a runtime
/// upgrade's Pod renders none whatever the policy; a gVisor Pod, a Pod
/// without an activation attempt or execution generation, and a policy with
/// no reference to name render none without forward rules and no Pod with
/// them.
#[test]
fn a_pod_build_renders_the_reference_none_or_no_pod() {
    let rule_free = NetworkPolicyV1::allow_all();
    let rule_bearing = rule_bearing_policy();
    let incomplete = [
        (
            "gVisor",
            PodBuildIdentity {
                gvisor: true,
                ..complete()
            },
        ),
        (
            "no activation attempt",
            PodBuildIdentity {
                has_activation_attempt: false,
                ..complete()
            },
        ),
        (
            "execution generation 0",
            PodBuildIdentity {
                execution_generation: 0,
                ..complete()
            },
        ),
    ];

    for writes in [Off, Emit] {
        let free = override_policy(writes, &rule_free, 4);
        let bearing = override_policy(writes, &rule_bearing, 4);
        let expected_free = (writes == Emit).then(|| sandbox_ref(4, &rule_free));
        assert_eq!(
            free.expected_ref(sandbox_id(), complete()).unwrap(),
            expected_free.as_ref(),
            "{writes:?}"
        );
        assert_eq!(
            bearing.expected_ref(sandbox_id(), complete()).unwrap(),
            Some(&sandbox_ref(4, &rule_bearing)),
            "{writes:?}"
        );

        let upgrade = PodBuildIdentity {
            runtime_upgrade: true,
            ..complete()
        };
        assert_eq!(free.expected_ref(sandbox_id(), upgrade).unwrap(), None);
        assert_eq!(bearing.expected_ref(sandbox_id(), upgrade).unwrap(), None);
        // Neither does an upgrade's Pod refuse what no other Pod could carry.
        let upgrade_unbuildable = PodBuildIdentity {
            gvisor: true,
            has_activation_attempt: false,
            ..upgrade
        };
        assert_eq!(
            bearing
                .expected_ref(sandbox_id(), upgrade_unbuildable)
                .unwrap(),
            None
        );

        for (label, build) in incomplete {
            assert_eq!(
                free.expected_ref(sandbox_id(), build).unwrap(),
                None,
                "{writes:?} {label}"
            );
            let error = bearing.expected_ref(sandbox_id(), build).unwrap_err();
            assert!(
                matches!(error, SubstrateError::FailedPrecondition { .. }),
                "{writes:?} {label}: {error:?}"
            );
        }

        // No reference to name: an override at generation 0.
        let unnamed_free = override_policy(writes, &rule_free, 0);
        let unnamed_bearing = override_policy(writes, &rule_bearing, 0);
        assert_eq!(unnamed_free.reference(), None);
        assert_eq!(unnamed_bearing.reference(), None);
        assert_eq!(
            unnamed_free.expected_ref(sandbox_id(), complete()).unwrap(),
            None
        );
        assert!(matches!(
            unnamed_bearing.expected_ref(sandbox_id(), complete()),
            Err(SubstrateError::FailedPrecondition { .. })
        ));
    }
}

/// With emission off, a rule-free policy is built as before: the override,
/// else the template's policy, else the default, at the generation
/// `cold_pod_network_policy_generation` gave it, and no Pod renders a
/// reference.
#[test]
fn with_emission_off_a_rule_free_pod_policy_is_unchanged() {
    let override_free = NetworkPolicyV1::allow_all();
    let template_free = NetworkPolicyV1::deny_all();
    let builds = [
        complete(),
        PodBuildIdentity {
            gvisor: true,
            ..complete()
        },
        PodBuildIdentity {
            has_activation_attempt: false,
            ..complete()
        },
        PodBuildIdentity {
            runtime_upgrade: true,
            ..complete()
        },
    ];
    for (case, built, policy, has_override, sandbox_generation) in [
        (
            "override",
            override_policy(Off, &override_free, 4),
            &override_free,
            true,
            4,
        ),
        (
            "template",
            inherited_policy(Off, Some((&template_free, 7))),
            &template_free,
            false,
            3,
        ),
        (
            "default",
            inherited_policy(Off, None),
            &NetworkPolicyV1::default(),
            false,
            3,
        ),
    ] {
        assert_eq!(&built.policy, policy, "{case}");
        assert_eq!(
            built.generation,
            crate::cold_pod_network_policy_generation(has_override, sandbox_generation),
            "{case}"
        );
        for build in builds {
            assert_eq!(
                built.expected_ref(sandbox_id(), build).unwrap(),
                None,
                "{case} {build:?}"
            );
        }
    }
}
