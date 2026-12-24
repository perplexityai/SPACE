//! `SPACE_EMIT_GUARDED_CLUSTER_POLICY_WRITES` and the rule for the policy
//! reference a cluster sender attaches to a sandbox's policy.
//!
//! A reference names the policy a sandbox's gateway is expected to install:
//! its owner, the owner's generation and the policy's digest
//! ([`EffectiveNetworkPolicyRef`]). The setting and
//! [`expected_cluster_policy_ref`] are shared here so that every process that
//! sends cluster policies can use the same setting and rule, and name the same
//! reference for the same policy.

use pplx_space_net_common::{
    EffectiveNetworkPolicyRef, EffectiveNetworkPolicyRefScope, NetworkPolicyV1, network_policy_hash,
};

pub const EMIT_GUARDED_CLUSTER_POLICY_WRITES_ENV: &str = "SPACE_EMIT_GUARDED_CLUSTER_POLICY_WRITES";

/// Whether sandbox policies go out with the reference they are expected to
/// install. A policy with forward rules gets one either way.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GuardedClusterPolicyWrites {
    Off,
    Emit,
}

impl GuardedClusterPolicyWrites {
    /// Read once at startup from [`EMIT_GUARDED_CLUSTER_POLICY_WRITES_ENV`];
    /// see [`Self::from_setting`].
    pub fn from_env() -> Self {
        Self::from_setting(
            std::env::var(EMIT_GUARDED_CLUSTER_POLICY_WRITES_ENV)
                .ok()
                .as_deref(),
        )
    }

    /// The setting's value read as an on/off flag, off when unset. An
    /// unrecognized value reads as off, with a warning naming it. Logs the
    /// value it read and its decision.
    pub fn from_setting(raw: Option<&str>) -> Self {
        let writes = if pplx_space_env_vars::env_flag(raw, false) {
            Self::Emit
        } else {
            Self::Off
        };
        if let Some(raw) = raw.filter(|raw| pplx_space_env_vars::parse_env_flag(raw).is_none()) {
            tracing::warn!(
                setting = EMIT_GUARDED_CLUSTER_POLICY_WRITES_ENV,
                raw,
                "unrecognized value for an on/off setting; reading it as off"
            );
        }
        tracing::info!(
            setting = EMIT_GUARDED_CLUSTER_POLICY_WRITES_ENV,
            raw = raw.unwrap_or("<unset>"),
            emits_policy_refs = writes == Self::Emit,
            "guarded cluster policy writes"
        );
        writes
    }

    /// Whether `policy` goes out with a reference: always while emitting, and
    /// for a policy with forward rules either way.
    pub fn references(self, policy: &NetworkPolicyV1) -> bool {
        self == Self::Emit || policy.has_egress_forward_rules()
    }
}

/// The cluster reference for `policy`, owned by `owner` in `scope` at
/// `generation`, or `None` when it goes without one: a generation of zero
/// names no write, an owner the reference format can't carry (empty, or
/// holding `:`) has no reference, and a policy
/// [`GuardedClusterPolicyWrites::references`] leaves out goes without. An
/// override's owner is its sandbox at the sandbox's generation; an
/// inheritor's is its template at the template's generation.
pub fn expected_cluster_policy_ref(
    writes: GuardedClusterPolicyWrites,
    scope: EffectiveNetworkPolicyRefScope,
    owner: &str,
    generation: u64,
    policy: &NetworkPolicyV1,
) -> Option<EffectiveNetworkPolicyRef> {
    if generation == 0 || !writes.references(policy) {
        return None;
    }
    EffectiveNetworkPolicyRef::cluster(scope, owner, generation, network_policy_hash(policy)).ok()
}

#[cfg(test)]
mod tests;
