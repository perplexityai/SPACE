//! The network policy a sandbox Pod is built with, and the policy reference
//! the Pod carries for it.
//!
//! The Pod's policy is the sandbox's override, else its template's policy,
//! else the default policy. Its annotated generation is the override's
//! generation, or 0 for an inherited policy, which the shim's first Create
//! sends as a seed ([`PodNetworkPolicy::generation`]). The reference names
//! the policy's owner at the owner's own generation: the sandbox for an
//! override, the template for an inherited template policy
//! ([`expected_cluster_policy_ref`]). An inherited default policy has no
//! owner to name and no reference.
//!
//! [`PodNetworkPolicy::expected_ref`] decides what one Pod build renders:
//! the reference, no reference, or no Pod. A Pod renders the reference when
//! the policy has one and the shim can send it: the Pod runs the SPACE shim
//! (not gVisor) and has an execution generation and an activation attempt
//! to send it with. A runtime upgrade's Pod never renders one; Sandbox
//! Manager doesn't take one on an upgrade's Start. Any other Pod goes without
//! one when its policy has no forward rules, and isn't built when it has
//! some.

use pplx_space_net_common::{
    EffectiveNetworkPolicyRef, EffectiveNetworkPolicyRefScope, NetworkPolicyV1,
};

use crate::{GuardedClusterPolicyWrites, expected_cluster_policy_ref};

/// The policy inputs one Pod build resolves its policy from.
pub struct PodNetworkPolicyInputs<'a> {
    /// The sandbox the Pod runs, as its reference names it.
    pub sandbox_id: &'a str,
    /// The sandbox's override, at the sandbox's generation.
    pub override_policy: Option<(&'a NetworkPolicyV1, u64)>,
    /// The sandbox's template.
    pub template: Option<&'a str>,
    /// The template's policy, at the template's generation.
    pub template_policy: Option<(&'a NetworkPolicyV1, u64)>,
}

/// The policy a Pod is built with, its annotated generation, and the
/// reference it carries when the build renders one.
#[derive(Debug, Clone, PartialEq)]
pub struct PodNetworkPolicy {
    pub policy: NetworkPolicyV1,
    /// What the Pod seeds sandbox-manager's network policy with. An override
    /// is seeded at the sandbox's own generation, the lineage node-ctl
    /// reconciles it on. An inherited policy is seeded at 0, which
    /// sandbox-manager keeps as a cluster placeholder: the first reconcile
    /// carries the sandbox's generation, never below 1, and replaces it with
    /// template inheritance. The template's generation is an unrelated
    /// counter and never seeds one.
    pub generation: u64,
    reference: Option<EffectiveNetworkPolicyRef>,
}

/// What a Pod build is, for [`PodNetworkPolicy::expected_ref`].
#[derive(Debug, Clone, Copy)]
pub struct PodBuildIdentity {
    pub execution_generation: i64,
    pub has_activation_attempt: bool,
    pub gvisor: bool,
    pub runtime_upgrade: bool,
}

impl PodBuildIdentity {
    /// A first build with everything the shim sends a reference with: the
    /// identity of a warm-pool slot's Pod, and the rule an adoption's own
    /// policy update follows.
    pub const COMPLETE: Self = Self {
        execution_generation: 1,
        has_activation_attempt: true,
        gvisor: false,
        runtime_upgrade: false,
    };
}

/// A Pod whose policy has egress forward rules and that can't carry its
/// policy reference; such a Pod isn't built. The message reads after the
/// sandbox's name ("sandbox X's ...").
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error(
    "network policy has egress forward rules, which a Pod carries only with its policy \
     reference, and {without}"
)]
pub struct PodPolicyRefMissing {
    without: &'static str,
}

impl PodNetworkPolicy {
    pub fn resolve(writes: GuardedClusterPolicyWrites, inputs: PodNetworkPolicyInputs<'_>) -> Self {
        let PodNetworkPolicyInputs {
            sandbox_id,
            override_policy,
            template,
            template_policy,
        } = inputs;
        match override_policy {
            Some((policy, generation)) => Self {
                policy: policy.clone(),
                generation,
                reference: expected_cluster_policy_ref(
                    writes,
                    EffectiveNetworkPolicyRefScope::Sandbox,
                    sandbox_id,
                    generation,
                    policy,
                ),
            },
            None => Self {
                policy: template_policy
                    .map(|(policy, _)| policy.clone())
                    .unwrap_or_default(),
                generation: 0,
                reference: template.zip(template_policy).and_then(
                    |(template, (policy, generation))| {
                        expected_cluster_policy_ref(
                            writes,
                            EffectiveNetworkPolicyRefScope::Template,
                            template,
                            generation,
                            policy,
                        )
                    },
                ),
            },
        }
    }

    /// The reference this policy names under the setting it was resolved
    /// with, whatever Pod carries it.
    pub fn reference(&self) -> Option<&EffectiveNetworkPolicyRef> {
        self.reference.as_ref()
    }

    /// The reference a Pod built as `build` renders for this policy, or
    /// `None`. [`PodPolicyRefMissing`] when the policy has forward rules and
    /// the Pod can't render its reference.
    pub fn expected_ref(
        &self,
        build: PodBuildIdentity,
    ) -> Result<Option<&EffectiveNetworkPolicyRef>, PodPolicyRefMissing> {
        if build.runtime_upgrade {
            return Ok(None);
        }
        let without = if build.gvisor {
            "a gVisor Pod doesn't carry a policy reference"
        } else if build.execution_generation < 1 || !build.has_activation_attempt {
            "the Pod has no activation attempt or execution generation to send a policy \
             reference with"
        } else if let Some(reference) = self.reference.as_ref() {
            return Ok(Some(reference));
        } else {
            "no policy reference can be named for the policy"
        };
        if !self.policy.has_egress_forward_rules() {
            return Ok(None);
        }
        Err(PodPolicyRefMissing { without })
    }
}
