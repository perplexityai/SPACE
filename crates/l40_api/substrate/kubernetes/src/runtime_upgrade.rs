//! The resume- and start-time runtime upgrade decision, on Kubernetes.
//!
//! [`KubernetesSubstrate::activation_runtime_upgrade`] reads the policy, the
//! sandbox's recorded execution and the environment catalog, and turns
//! [`decide`]'s plan into the `WakeRequest.runtime_upgrade` the activation's
//! Wake carries. Placement doesn't change: a restore pod placed on the node
//! that holds the sandbox's checkpoint upgrades it there, and one placed
//! elsewhere receives the checkpoint's storage URI in the Wake's start context,
//! from which the node stages the disk before it upgrades it. A stopped
//! sandbox's pod is bound to the node holding its disk, as for any start.

use super::KubernetesSubstrate;
use pplx_space_runtime_environment_policy_store::RuntimeEnvironmentState;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_substrate::SubstrateError;
use pplx_space_substrate::runtime_upgrade::{
    RestoreMemoryDrop, RuntimePlan, UpgradeActivation, attribute, decide, stranded_error,
};
use std::collections::BTreeSet;
use std::sync::Arc;

impl KubernetesSubstrate {
    pub fn with_memory_drop(mut self, memory_drop: Option<Arc<dyn RestoreMemoryDrop>>) -> Self {
        self.memory_drop = memory_drop;
        self
    }

    pub fn has_memory_drop(&self) -> bool {
        self.memory_drop.is_some()
    }

    pub fn invalidate_runtime_policy_cache(&self) {
        self.runtime_policy.invalidate();
    }

    #[cfg(any(test, feature = "test-support"))]
    pub async fn cached_runtime_policy_for_test(
        &self,
    ) -> Result<
        Arc<pplx_space_runtime_environment_policy_store::RuntimeEnvironmentPolicyRecord>,
        SubstrateError,
    > {
        self.runtime_policy
            .get(|| self.store.runtime_environment_policy_record())
            .await
    }

    /// The runtime upgrade an activation of `sandbox_id` asks the node for,
    /// or `None` to start or restore as recorded. A stranded sandbox is
    /// refused. `restore_storage_uri` is the restore's selected checkpoint,
    /// when it has one.
    pub(super) async fn activation_runtime_upgrade(
        &self,
        sandbox_id: SandboxId,
        activation: UpgradeActivation,
        restore_storage_uri: Option<&str>,
    ) -> Result<Option<pplx_space_sbx_mgr_client::proto::WakeRuntimeUpgrade>, SubstrateError> {
        if !self.k8s.runtime_upgrade_at_activation.is_enabled() {
            return Ok(None);
        }
        let policy_record = self
            .runtime_policy
            .get(|| self.store.runtime_environment_policy_record())
            .await?;
        let policy = &policy_record.policy;
        // Without a default the policy narrows nothing, so no evidence is
        // needed.
        if policy.default_environment.is_none() {
            record(sandbox_id, activation, RuntimePlan::AsRecorded);
            return Ok(None);
        }
        let recorded = match activation {
            UpgradeActivation::Restore => {
                self.store
                    .restore_checkpoint_execution(sandbox_id, restore_storage_uri)
                    .await?
            }
            UpgradeActivation::Start => self.store.last_published_execution(sandbox_id).await?,
        };
        // A resume's upgrade boots the node's copy of the checkpoint only if
        // the node can tell it's this one, by its local artifact; a checkpoint
        // without that identity is left to the node's own restore.
        let Some(recorded) = recorded.filter(|recorded| {
            activation == UpgradeActivation::Start || recorded.local_artifact_id.is_some()
        }) else {
            return Ok(unattributed(sandbox_id, activation));
        };
        // A bound record on an allowed environment stays whatever the catalog
        // says, so the common case reads no catalog.
        if let Some(bound) = recorded
            .execution
            .environment
            .as_deref()
            .and_then(|environment| environment.parse().ok())
            && policy.environments.get(&bound) == Some(&RuntimeEnvironmentState::Allowed)
        {
            record(sandbox_id, activation, RuntimePlan::AsRecorded);
            return Ok(None);
        }
        let catalog = self.store.unretired_runtime_environments().await?;
        let Some(from) = attribute(&recorded.execution, &catalog, policy.legacy_unbound_allowed)
        else {
            return Ok(unattributed(sandbox_id, activation));
        };
        let from_catalog = catalog
            .iter()
            .find(|environment| environment.reference == from);
        let empty_retired = BTreeSet::new();
        let plan = match decide(policy, &empty_retired, activation, from, from_catalog) {
            // The cached policy may be up to its TTL old. Before asking the
            // node to discard a checkpoint's memory, decide again on the
            // policy as it is now: an environment allowed again in the
            // meantime restores as recorded.
            RuntimePlan::ColdBootUpgrade(to_default)
                if to_default.authorization(activation).memory_loss =>
            {
                let current = self
                    .runtime_policy
                    .refresh(|| self.store.runtime_environment_policy_record())
                    .await?;
                decide(
                    &current.policy,
                    &empty_retired,
                    activation,
                    from,
                    from_catalog,
                )
            }
            plan => plan,
        };
        record(sandbox_id, activation, plan);
        match plan {
            RuntimePlan::AsRecorded
            | RuntimePlan::RestoreOnDefault(_)
            | RuntimePlan::DropMemoryAndColdBoot(_) => Ok(None),
            RuntimePlan::ColdBootUpgrade(to_default) => {
                let upgrade = to_default.wake_upgrade(
                    sandbox_id,
                    activation,
                    &recorded.subject,
                    recorded.local_artifact_id,
                );
                tracing::info!(
                    sandbox_id = %sandbox_id,
                    operation_id = %upgrade.operation_id,
                    "waking the sandbox by its runtime upgrade"
                );
                Ok(Some(upgrade))
            }
            RuntimePlan::Stranded(to_default) => Err(stranded_error(sandbox_id, to_default)),
        }
    }
}

/// No recorded execution attributes the sandbox to a catalog environment. The
/// node's execution policy still refuses a runtime that may not execute; this
/// only means the control plane can't move it first.
fn unattributed(
    sandbox_id: SandboxId,
    activation: UpgradeActivation,
) -> Option<pplx_space_sbx_mgr_client::proto::WakeRuntimeUpgrade> {
    tracing::info!(
        sandbox_id = %sandbox_id,
        activation = activation.as_str(),
        "no recorded execution attributes this sandbox to a catalog environment; \
         activating as recorded"
    );
    crate::metrics::runtime_upgrade::activation_decision(
        activation.as_str(),
        "unattributed",
        "none",
    );
    None
}

/// Count and log one decision.
fn record(sandbox_id: SandboxId, activation: UpgradeActivation, plan: RuntimePlan) {
    let to_default = match plan {
        RuntimePlan::AsRecorded => None,
        RuntimePlan::RestoreOnDefault(to_default)
        | RuntimePlan::DropMemoryAndColdBoot(to_default)
        | RuntimePlan::ColdBootUpgrade(to_default)
        | RuntimePlan::Stranded(to_default) => Some(to_default),
    };
    let cause = to_default.map_or("none", |to_default| to_default.cause.as_str());
    crate::metrics::runtime_upgrade::activation_decision(activation.as_str(), plan.as_str(), cause);
    if let Some(to_default) = to_default {
        tracing::info!(
            sandbox_id = %sandbox_id,
            activation = activation.as_str(),
            plan = plan.as_str(),
            from = %to_default.from,
            to = %to_default.to,
            cause,
            "decided the sandbox's runtime at activation"
        );
    }
}
