//! The policy references the cluster API sends with the sandbox policies and
//! template defaults it gives node-controller, behind
//! `SPACE_EMIT_GUARDED_CLUSTER_POLICY_WRITES`.
//!
//! A reference names the policy a sandbox's gateway is expected to install:
//! its owner, the owner's generation and the policy's digest
//! ([`EffectiveNetworkPolicyRef`]). node-controller passes it to Sandbox
//! Manager, which checks the policy against it before the write. A template
//! default's reference goes to Template Manager the same way.

use pplx_space_net_common::proto::NetworkPolicySource;
use pplx_space_net_common::{
    EffectiveNetworkPolicyRef, EffectiveNetworkPolicyRefScope, NetworkPolicyV1, network_policy_hash,
};
use pplx_space_policy_authority::PolicyAuthority;
use tonic::Status;

use crate::metadata::SandboxPolicyRow;

pub(crate) const EMIT_GUARDED_CLUSTER_POLICY_WRITES_ENV: &str =
    "SPACE_EMIT_GUARDED_CLUSTER_POLICY_WRITES";

/// Whether sandbox policies and template defaults go out with the reference
/// they are expected to be installed or stored under. A policy with forward
/// rules gets one either way.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum GuardedClusterPolicyWrites {
    Off,
    Emit,
}

impl GuardedClusterPolicyWrites {
    /// Read once at startup; an unrecognized value reads as off.
    pub(crate) fn from_env() -> Self {
        let raw = std::env::var(EMIT_GUARDED_CLUSTER_POLICY_WRITES_ENV).ok();
        let writes = if pplx_space_env_vars::env_flag(raw.as_deref(), false) {
            Self::Emit
        } else {
            Self::Off
        };
        tracing::info!(
            setting = EMIT_GUARDED_CLUSTER_POLICY_WRITES_ENV,
            raw = raw.as_deref().unwrap_or("<unset>"),
            emits_policy_refs = writes == Self::Emit,
            "guarded cluster policy writes"
        );
        writes
    }

    fn references(self, policy: &NetworkPolicyV1) -> bool {
        self == Self::Emit || policy.has_egress_forward_rules()
    }
}

/// The reference `row`'s policy is expected to install: an override names
/// the sandbox at its own generation, and an inheritor its template at the
/// template's generation. There is none for a policy without a template
/// policy to inherit (it takes deny-all), without a generation above zero to
/// name, or with an owner the reference format can't carry: node-controller
/// then compares policies as it did before references.
pub(crate) fn expected_sandbox_policy_ref(
    row: &SandboxPolicyRow,
    writes: GuardedClusterPolicyWrites,
) -> Option<EffectiveNetworkPolicyRef> {
    let (scope, owner, generation, policy) = match &row.network_policy_json {
        Some(policy) => (
            EffectiveNetworkPolicyRefScope::Sandbox,
            row.sandbox_id.to_string(),
            row.network_policy_generation,
            policy,
        ),
        None => (
            EffectiveNetworkPolicyRefScope::Template,
            row.template_id.clone().filter(|name| !name.is_empty())?,
            row.template_network_policy_generation?,
            row.template_network_policy_json.as_ref()?,
        ),
    };
    cluster_policy_ref(scope, owner, generation, policy, writes)
}

/// The reference Template Manager is expected to store `template`'s default
/// under. There is none at generation zero, where the policy is the deny-all
/// a template without one of its own is answered with, or for a name the
/// reference format can't carry: node-controller then sends the default
/// without one.
pub(crate) fn expected_template_policy_ref(
    template: &str,
    policy: &NetworkPolicyV1,
    generation: i64,
    writes: GuardedClusterPolicyWrites,
) -> Option<EffectiveNetworkPolicyRef> {
    cluster_policy_ref(
        EffectiveNetworkPolicyRefScope::Template,
        template.to_owned(),
        generation,
        policy,
        writes,
    )
}

fn cluster_policy_ref(
    scope: EffectiveNetworkPolicyRefScope,
    owner: String,
    generation: i64,
    policy: &NetworkPolicyV1,
    writes: GuardedClusterPolicyWrites,
) -> Option<EffectiveNetworkPolicyRef> {
    let generation = u64::try_from(generation).ok().filter(|&g| g > 0)?;
    if !writes.references(policy) {
        return None;
    }
    EffectiveNetworkPolicyRef::cluster(scope, owner, generation, network_policy_hash(policy)).ok()
}

/// Whether a node's report of the policy a sandbox's gateway applied may be
/// recorded as observed. Once references are emitted, a cluster-authority
/// report naming the reference its gateway installed is recorded when that
/// is the expected reference, or when the reference names the reported
/// `generation` and the status would show the report stale: another
/// generation or another `source` than the expected one. Otherwise it
/// contradicts the expected reference: other content at the expected
/// generation, the expected source and generation under another reference,
/// a reference at another generation than the report, a local policy the
/// gateway still holds, or an unreadable reference. Recorded, such a report
/// would show the cluster's policy as applied. A report without a reference
/// (an older node-controller or Sandbox Manager, or a gateway that doesn't
/// verify digests), a sandbox the cluster names none for, and a report under
/// any other authority are recorded as before references.
pub(crate) fn applied_report_is_recordable(
    writes: GuardedClusterPolicyWrites,
    authority: Option<PolicyAuthority>,
    source: NetworkPolicySource,
    generation: u64,
    published_ref: &str,
    expected: Option<&EffectiveNetworkPolicyRef>,
) -> bool {
    let Some(expected) = expected else {
        return true;
    };
    if writes == GuardedClusterPolicyWrites::Off
        || authority != Some(PolicyAuthority::Cluster)
        || published_ref.is_empty()
    {
        return true;
    }
    let Ok(published) = published_ref.parse::<EffectiveNetworkPolicyRef>() else {
        return false;
    };
    if published.generation() != Some(generation) {
        return false;
    }
    if &published == expected {
        return true;
    }
    let expected_source = match expected.scope() {
        Some(EffectiveNetworkPolicyRefScope::Template) => NetworkPolicySource::Template,
        Some(EffectiveNetworkPolicyRefScope::Sandbox) => NetworkPolicySource::Override,
        None => NetworkPolicySource::Unspecified,
    };
    expected.generation() != Some(generation) || source != expected_source
}

/// Refuse a batch holding a policy with forward rules to a reader that
/// doesn't carry references: such a policy may only be written guarded.
pub(crate) fn refuse_forward_rules_without_guarded_read<'a>(
    guarded_read: bool,
    policies: impl IntoIterator<Item = &'a NetworkPolicyV1>,
) -> Result<(), Status> {
    if guarded_read
        || !policies
            .into_iter()
            .any(NetworkPolicyV1::has_egress_forward_rules)
    {
        return Ok(());
    }
    Err(Status::failed_precondition(
        "a network policy with egress forward rules needs a caller that carries policy references (guarded_read)",
    ))
}

#[cfg(test)]
mod tests;
