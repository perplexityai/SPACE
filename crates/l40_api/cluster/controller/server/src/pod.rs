use pplx_space_sandbox_model::SandboxId;

use k8s_openapi::api::core::v1::Pod;
use pplx_space_cluster_pool::PoolSlot;
use pplx_space_control_plane::controllers::substrate::kubernetes::SandboxPodView;
use pplx_space_net_common::{EffectiveNetworkPolicyRef, NetworkPolicyV1};
use pplx_space_policy_authority::{
    GuardedClusterPolicyWrites, PodBuildIdentity, PodNetworkPolicy, PodNetworkPolicyInputs,
    PodPolicyRefMissing,
};
use pplx_space_sandbox_model::SandboxActivationAttemptId;
use pplx_space_sandbox_pod::{
    MAX_SANDBOX_NETWORK_POLICY_ANNOTATION_BYTES, NodeGroupPlacement, PodEnvironment,
    PooledPodNetworkPolicy, SandboxPodCommon, SandboxPodConfigValues, SandboxPodRequest,
    SandboxPoolPodMetadata, build_sandbox_pod, sandbox_pod_name,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadyPodMetadata {
    pub uid: String,
    pub pod_ip: String,
    pub node_name: String,
}

pub fn pool_pod_name(sandbox_id: SandboxId) -> String {
    sandbox_pod_name(sandbox_id, 1)
}

/// The template policy a warm slot's Pod is built with, and the template
/// reference that names it.
#[derive(Debug, Clone, PartialEq)]
pub struct SlotPodNetworkPolicy {
    pub network_policy_json: String,
    pub expected_network_policy_ref: EffectiveNetworkPolicyRef,
    /// The policy has egress forward rules, so the Pod requires the
    /// forward-rules node label.
    pub egress_forward_rules: bool,
}

/// Why a warm slot's Pod can't carry its template's policy.
#[derive(Debug, thiserror::Error)]
pub enum SlotNetworkPolicyError {
    /// The policy has forward rules and no reference can be named for it.
    #[error(transparent)]
    RefMissing(#[from] PodPolicyRefMissing),
    #[error("network policy doesn't serialize: {0}")]
    Serialize(#[source] serde_json::Error),
    #[error(
        "network policy annotation is {0} bytes, exceeds {MAX_SANDBOX_NETWORK_POLICY_ANNOTATION_BYTES} byte limit"
    )]
    TooLarge(usize),
}

/// The policy a warm slot for `template` is built with, from the template's
/// policy at its generation, by the rule a sandbox Pod that inherits its
/// template's policy follows ([`PodNetworkPolicy`]): a slot Pod is a first
/// build with an activation attempt, so it renders the template reference
/// whenever the policy names one. `None` builds the Pod without policy
/// annotations. An error builds no slot.
pub fn slot_network_policy(
    writes: GuardedClusterPolicyWrites,
    reserved_sandbox_id: SandboxId,
    template: &str,
    template_policy: Option<(&NetworkPolicyV1, u64)>,
) -> Result<Option<SlotPodNetworkPolicy>, SlotNetworkPolicyError> {
    let sandbox_id = reserved_sandbox_id.to_string();
    let policy = PodNetworkPolicy::resolve(
        writes,
        PodNetworkPolicyInputs {
            sandbox_id: &sandbox_id,
            override_policy: None,
            template: Some(template),
            template_policy,
        },
    );
    let Some(reference) = policy.expected_ref(PodBuildIdentity::COMPLETE)? else {
        return Ok(None);
    };
    let network_policy_json =
        serde_json::to_string(&policy.policy).map_err(SlotNetworkPolicyError::Serialize)?;
    if network_policy_json.len() > MAX_SANDBOX_NETWORK_POLICY_ANNOTATION_BYTES {
        return Err(SlotNetworkPolicyError::TooLarge(network_policy_json.len()));
    }
    Ok(Some(SlotPodNetworkPolicy {
        network_policy_json,
        expected_network_policy_ref: reference.clone(),
        egress_forward_rules: policy.policy.has_egress_forward_rules(),
    }))
}

pub fn build_pool_pod(
    config: &SandboxPodConfigValues,
    slot: &PoolSlot,
    node_group_placement: Option<&NodeGroupPlacement>,
    environment: Option<PodEnvironment>,
    network_policy: Option<&SlotPodNetworkPolicy>,
) -> Pod {
    let env = std::collections::BTreeMap::new();
    let content_hash = slot.content_hash.to_string();
    let shared_config = config.for_namespace(&slot.pod_namespace);
    build_sandbox_pod(
        &shared_config,
        SandboxPodRequest::Pooled {
            common: SandboxPodCommon {
                pod_name: &slot.pod_name,
                sandbox_id: slot.reserved_sandbox_id,
                execution_generation: 1,
                // A pool slot is one control-plane activation attempt: its ID
                // remains stable across Create/Wake retries and a replacement
                // slot receives a distinct ID.
                activation_attempt_id: Some(SandboxActivationAttemptId::from_uuid(slot.id)),
                template: slot.template_name.as_str(),
                content_hash: Some(&content_hash),
                env: &env,
                traceparent: None,
                environment,
            },
            pool: SandboxPoolPodMetadata {
                slot_id: slot.id,
                config_id: slot.config_id,
                vcpu: slot.vcpu,
                memory: slot.memory,
                disk_mib: slot.disk_mib,
                disk_io_limits: slot.disk_io_limits,
            },
            // Warm pools are generic-only: a pooled pod carries no org
            // identity, so the caller resolves this set against no org at all
            // and it therefore names only generic groups and never a dedicated
            // target — which is exactly what the pod builder requires of an
            // org-less pod. `None` (the gate off, or a cluster with no generic
            // group) renders no node-group constraints.
            node_group_placement,
            network_policy: network_policy.map(|policy| PooledPodNetworkPolicy {
                network_policy_json: &policy.network_policy_json,
                expected_network_policy_ref: &policy.expected_network_policy_ref,
                egress_forward_rules: policy.egress_forward_rules,
            }),
        },
    )
}

pub fn ready_pod_metadata(pod: &SandboxPodView) -> Option<ReadyPodMetadata> {
    if pod.is_deleting() || pod.phase() != Some("Running") || !pod.is_ready() {
        return None;
    }

    Some(ReadyPodMetadata {
        uid: pod.uid()?.to_owned(),
        pod_ip: pod.pod_ip()?.to_owned(),
        node_name: pod.node_name()?.to_owned(),
    })
}

pub(crate) fn pod_ready(conditions: Option<&[k8s_openapi::api::core::v1::PodCondition]>) -> bool {
    conditions
        .into_iter()
        .flatten()
        .any(|condition| condition.type_ == "Ready" && condition.status == "True")
}

#[cfg(test)]
mod tests;
