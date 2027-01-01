//! The policy references the cluster API sends with the sandbox policies it
//! gives node-controller, behind `SPACE_EMIT_GUARDED_CLUSTER_POLICY_WRITES`.
//!
//! A reference names the policy a sandbox's gateway is expected to install:
//! its owner, the owner's generation and the policy's digest
//! ([`EffectiveNetworkPolicyRef`]). node-controller passes it to Sandbox
//! Manager, which checks the policy against it before the write. The setting
//! and the reference rule come from `pplx-space-policy-authority`, where
//! they're shared so that every process that sends cluster policies can use
//! the same setting and rule.

use pplx_space_net_common::proto::NetworkPolicySource;
use pplx_space_net_common::{
    EffectiveNetworkPolicyRef, EffectiveNetworkPolicyRefScope, NetworkPolicyV1,
};
pub(crate) use pplx_space_policy_authority::GuardedClusterPolicyWrites;
use pplx_space_policy_authority::{PolicyAuthority, expected_cluster_policy_ref};
use tonic::Status;

use crate::metadata::SandboxPolicyRow;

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
            row.template_id.clone()?,
            row.template_network_policy_generation?,
            row.template_network_policy_json.as_ref()?,
        ),
    };
    let generation = u64::try_from(generation).ok()?;
    expected_cluster_policy_ref(writes, scope, &owner, generation, policy)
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
