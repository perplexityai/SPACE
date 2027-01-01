//! The network policy a sandbox Pod is built with, and the policy reference
//! the Pod carries for it: [`pplx_space_policy_authority::PodNetworkPolicy`]
//! for a sandbox, with a Pod that can't be built as a `FailedPrecondition`.

use pplx_space_net_common::{EffectiveNetworkPolicyRef, NetworkPolicyV1};
use pplx_space_policy_authority::GuardedClusterPolicyWrites;
pub(crate) use pplx_space_policy_authority::PodBuildIdentity;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_substrate::SubstrateError;

/// The policy inputs one Pod build resolves its policy from.
pub(crate) struct PodNetworkPolicyInputs<'a> {
    pub(crate) sandbox_id: SandboxId,
    /// The sandbox's override, at the sandbox's generation.
    pub(crate) override_policy: Option<(&'a NetworkPolicyV1, u64)>,
    /// The sandbox's template.
    pub(crate) template: Option<&'a str>,
    /// The template's policy, at the template's generation.
    pub(crate) template_policy: Option<(&'a NetworkPolicyV1, u64)>,
}

/// The policy a Pod is built with, its annotated generation, and the
/// reference it carries when the build renders one.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct PodNetworkPolicy(pplx_space_policy_authority::PodNetworkPolicy);

impl std::ops::Deref for PodNetworkPolicy {
    type Target = pplx_space_policy_authority::PodNetworkPolicy;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl PodNetworkPolicy {
    pub(crate) fn resolve(
        writes: GuardedClusterPolicyWrites,
        inputs: PodNetworkPolicyInputs<'_>,
    ) -> Self {
        let sandbox_id = inputs.sandbox_id.to_string();
        Self(pplx_space_policy_authority::PodNetworkPolicy::resolve(
            writes,
            pplx_space_policy_authority::PodNetworkPolicyInputs {
                sandbox_id: &sandbox_id,
                override_policy: inputs.override_policy,
                template: inputs.template,
                template_policy: inputs.template_policy,
            },
        ))
    }

    /// The policy the Pod is built with.
    pub(crate) fn into_policy(self) -> NetworkPolicyV1 {
        self.0.policy
    }

    /// The reference a Pod built as `build` renders for `sandbox_id`'s
    /// policy, or `None`. `FailedPrecondition` when the policy has forward
    /// rules and the Pod can't render its reference; such a Pod isn't built.
    pub(crate) fn expected_ref(
        &self,
        sandbox_id: SandboxId,
        build: PodBuildIdentity,
    ) -> Result<Option<&EffectiveNetworkPolicyRef>, SubstrateError> {
        self.0
            .expected_ref(build)
            .map_err(|missing| SubstrateError::FailedPrecondition {
                message: format!("sandbox {sandbox_id}'s {missing}"),
            })
    }

    /// The reference a warm-pool adoption sends with its policy update, or
    /// `None`. The adoption sends it itself, not through the Pod's shim, so
    /// only the policy decides, by the rule [`Self::expected_ref`] applies to
    /// a Pod build: `FailedPrecondition` when the policy has forward rules
    /// and no reference can be named for it.
    pub(crate) fn adopted_ref(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<Option<&EffectiveNetworkPolicyRef>, SubstrateError> {
        self.expected_ref(sandbox_id, PodBuildIdentity::COMPLETE)
    }
}

#[cfg(test)]
mod tests;
