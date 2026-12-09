//! The resume- and start-time runtime upgrade decision, on Kubernetes.
//!
//! [`KubernetesSubstrate::activation_runtime_upgrade`] reads the policy, the
//! sandbox's recorded execution and the environment catalog, and turns
//! [`decide`]'s plan into the [`PodUpgrade`] the activation's pod carries
//! (`pod_runtime_upgrade.rs`): its shim runs the upgrade at container create,
//! and the activation's Wake carries none. Placement doesn't change: a
//! restore pod placed on the node that holds the sandbox's checkpoint
//! upgrades it there, and one placed elsewhere carries the checkpoint's
//! storage URI, from which the node stages the checkpoint before it upgrades
//! it. A stopped sandbox's pod is bound to the node holding its disk, as for
//! any start.

use super::KubernetesSubstrate;
use super::pod_ops::pinned_node_lacks_environment;
use super::pod_ops::{UpgradePod, kube_error_for_substrate, pod_matches_execution_generation};
use super::pod_runtime_upgrade::{
    MissingPod, NotStartedPod, PodUpgrade, PodUpgradeFailure, PodUpgradeWait,
    settled_pod_is_recorded,
};
use super::sandbox_pod_view::{SandboxPodKey, SandboxPodView};
use super::store::ReconciledActivationFence;
use super::support::execution_pod_create_in_flight;
use super::{is_suspended_lifecycle, normalize_lifecycle};
use pplx_space_runtime_environment_policy_store::RuntimeEnvironmentState;
use pplx_space_sandbox_model::{
    SandboxActivationAttemptId, SandboxId, SandboxLifecycle, SandboxTransitionTargetState,
};
use pplx_space_sandbox_pod::PodRuntimeUpgradeTargetState;
use pplx_space_snapshot_model::LocalArtifactId;
use pplx_space_substrate::SubstrateError;
use pplx_space_substrate::runtime_upgrade::{
    EnvironmentMove, RestoreMemoryDrop, RuntimePlan, UpgradeActivation, UpgradeCause, attribute,
    decide, stranded_error,
};
use std::collections::BTreeSet;
use std::sync::Arc;
use tokio::time::Instant;

impl KubernetesSubstrate {
    /// The runtime upgrade an activation of `sandbox_id` renders on its pod,
    /// leaving the sandbox started, or `None` to start or restore as
    /// recorded. A stranded sandbox is refused. `restore_storage_uri` is the
    /// restore's selected checkpoint, when it has one, and
    /// `restore_source_node` the node holding its local copy.
    ///
    /// With the environment placement gate on, an upgrade whose pod would be
    /// pre-bound to a node that doesn't publish the upgrade's target is
    /// refused here too, with the 409 the pod build would answer
    /// ([`pinned_node_lacks_environment`]), so it's refused before the
    /// activation claims the execution. A claimed execution whose
    /// materialization fails while it renders an upgrade can't show that no
    /// pod carrying it runs, so the restore would stay `restoring`. A
    /// restore's pod is pre-bound to its source node when it has no storage
    /// URI (`parse_pod_create_context`), and a start's to the node holding
    /// its disk.
    pub(super) async fn activation_runtime_upgrade(
        &self,
        sandbox_id: SandboxId,
        activation: UpgradeActivation,
        restore_storage_uri: Option<&str>,
        restore_source_node: Option<&str>,
    ) -> Result<Option<PodUpgrade>, SubstrateError> {
        if !self.k8s.runtime_upgrade_at_activation.is_enabled() {
            return Ok(None);
        }
        let Some(decided) = self
            .decide_runtime_upgrade(sandbox_id, activation, restore_storage_uri)
            .await?
        else {
            return Ok(None);
        };
        if self.k8s.environment_placement.refuses() {
            let pinned = match activation {
                UpgradeActivation::Restore => restore_storage_uri
                    .is_none()
                    .then(|| restore_source_node.map(str::to_owned))
                    .flatten(),
                UpgradeActivation::Start => self.disk_node_name(sandbox_id).await?,
            };
            if let Some(node_name) = pinned
                && self.cached_node_lacks_environment(&node_name, &decided.movement.to)
            {
                self.ensure_restore_source_not_in_v2_drain(sandbox_id, &node_name)
                    .await?;
                return Err(pinned_node_lacks_environment(
                    sandbox_id,
                    &node_name,
                    &decided.movement.to,
                ));
            }
        }
        Ok(Some(decided.pod_upgrade(
            sandbox_id,
            PodRuntimeUpgradeTargetState::Started,
        )))
    }

    /// [`Self::activation_runtime_upgrade`]'s decision, whatever the
    /// activation setting: the move and the upgrade that makes it, or `None`
    /// to stay on the recorded environment. A stranded sandbox is refused.
    pub(super) async fn decide_runtime_upgrade(
        &self,
        sandbox_id: SandboxId,
        activation: UpgradeActivation,
        restore_storage_uri: Option<&str>,
    ) -> Result<Option<DecidedUpgrade>, SubstrateError> {
        self.plan_runtime_upgrade(sandbox_id, activation, restore_storage_uri, true)
            .await
    }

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

    async fn plan_runtime_upgrade(
        &self,
        sandbox_id: SandboxId,
        activation: UpgradeActivation,
        restore_storage_uri: Option<&str>,
        emit: bool,
    ) -> Result<Option<DecidedUpgrade>, SubstrateError> {
        let policy_record = self
            .runtime_policy
            .get(|| self.store.runtime_environment_policy_record())
            .await?;
        let policy = &policy_record.policy;
        // Without a default the policy narrows nothing, so no evidence is
        // needed.
        if policy.default_environment.is_none() {
            if emit {
                record(sandbox_id, activation, RuntimePlan::AsRecorded);
            }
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
            return Ok(emit.then(|| unattributed(sandbox_id, activation)).flatten());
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
            if emit {
                record(sandbox_id, activation, RuntimePlan::AsRecorded);
            }
            return Ok(None);
        }
        let catalog = self.store.unretired_runtime_environments().await?;
        let Some(from) = attribute(&recorded.execution, &catalog, policy.legacy_unbound_allowed)
        else {
            return Ok(emit.then(|| unattributed(sandbox_id, activation)).flatten());
        };
        let from_catalog = catalog
            .iter()
            .find(|environment| environment.reference == from);
        let mut fell_back = false;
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
            // A deprecated environment still executes, so a user's start
            // needn't move off it. With the gate on, its pod is pinned to the
            // node holding its disk and requires the target there, so where
            // that node doesn't publish the target it starts as recorded
            // rather than being refused.
            RuntimePlan::ColdBootUpgrade(to_default)
                if activation == UpgradeActivation::Start
                    && to_default.cause == UpgradeCause::Deprecated
                    && self.k8s.environment_placement.refuses()
                    && self
                        .disk_node_lacks_environment(sandbox_id, to_default.to)
                        .await? =>
            {
                if emit {
                    tracing::info!(
                        sandbox_id = %sandbox_id,
                        from = %to_default.from,
                        to = %to_default.to,
                        "the stopped sandbox's disk node doesn't publish the default environment \
                         while the environment placement gate is on; starting it under its \
                         deprecated one"
                    );
                }
                fell_back = true;
                RuntimePlan::AsRecorded
            }
            plan => plan,
        };
        // The node loads a memory edge's checkpoint under the default, while
        // the pod's environment is the checkpoint's producer
        // (`resolve_pod_environment`): the gate would count and place it as
        // an environment it doesn't boot. No memory edge is certified yet, so
        // refuse rather than misplace one.
        if let RuntimePlan::RestoreOnDefault(to_default) = plan
            && self.k8s.environment_placement.evaluates()
        {
            if emit {
                crate::metrics::runtime_upgrade::activation_decision(
                    activation.as_str(),
                    "restore_on_default_refused",
                    to_default.cause.as_str(),
                );
                tracing::warn!(
                    sandbox_id = %sandbox_id,
                    from = %to_default.from,
                    to = %to_default.to,
                    gate = %self.k8s.environment_placement,
                    "refused a memory-edge restore while the environment placement gate evaluates"
                );
            }
            return Err(SubstrateError::Unsupported {
                message: format!(
                    "sandbox {sandbox_id}'s checkpoint would restore under {} through a \
                     memory edge from {}, which isn't supported while {} is {}: its pod \
                     would record the environment it doesn't boot",
                    to_default.to,
                    to_default.from,
                    pplx_space_substrate_placement::environment_placement::EnvironmentPlacementGate::ENV,
                    self.k8s.environment_placement,
                ),
            });
        }
        if emit {
            if fell_back {
                // `as_recorded` with cause `deprecated` is only this fallback: a
                // deprecated sandbox without an edge counts as cause `none`, so
                // the sandboxes an unlabeled node held back count on their own.
                crate::metrics::runtime_upgrade::activation_decision(
                    activation.as_str(),
                    "as_recorded",
                    UpgradeCause::Deprecated.as_str(),
                );
            } else {
                record(sandbox_id, activation, plan);
            }
        }
        match plan {
            RuntimePlan::AsRecorded
            | RuntimePlan::RestoreOnDefault(_)
            | RuntimePlan::DropMemoryAndColdBoot(_) => Ok(None),
            RuntimePlan::ColdBootUpgrade(to_default) => Ok(Some(DecidedUpgrade {
                movement: to_default,
                activation,
                subject: recorded.subject,
                checkpoint: recorded.local_artifact_id,
            })),
            RuntimePlan::Stranded(to_default) => Err(stranded_error(sandbox_id, to_default)),
        }
    }

    /// Reconcile the `Started` activation fence and settle any pod runtime
    /// upgrade before `Wake` (joiners settle first, then verify the fence).
    pub(super) async fn reconcile_and_settle_started_activation(
        &self,
        sandbox_id: SandboxId,
        attempt_id: SandboxActivationAttemptId,
        joined_id: Option<SandboxActivationAttemptId>,
        rendered_upgrade: Option<Option<PodUpgrade>>,
        uri: Option<&str>,
        deadline: Instant,
    ) -> Result<ReconciledActivationFence, SubstrateError> {
        let access = rendered_upgrade.is_none();
        let reconcile = || {
            let t = SandboxTransitionTargetState::Started;
            self.store
                .reconcile_activation_fence(sandbox_id, attempt_id, joined_id, t)
        };
        let settle = |name, missing, not_started, carrier, up, owned| async move {
            let wait = PodUpgradeWait {
                missing,
                not_started,
                carrier,
            };
            self.settle_pod_runtime_upgrade_for_attempt(sandbox_id, name, wait, up, deadline, owned)
                .await
                .map_err(PodUpgradeFailure::into_error)
        };
        if let Some(owner_id) = joined_id {
            let joined = self
                .joined_started_runtime_upgrade(sandbox_id, owner_id, rendered_upgrade, uri)
                .await
                .map_err(|(err, _)| err)?;
            let settled = match joined.as_ref() {
                Some((n, Some(u))) => Some(
                    settle(
                        n,
                        MissingPod::NotCreatedYet,
                        NotStartedPod::Keep,
                        None,
                        u,
                        None,
                    )
                    .await?,
                ),
                _ => None,
            };
            let fence = reconcile().await?;
            let pod_name = &fence.execution.pod_name;
            if joined.as_ref().is_some_and(|(n, _)| pod_name != n) {
                return Err(SubstrateError::Unavailable {
                    message: format!("sandbox {sandbox_id}'s joined execution pod changed; retry"),
                });
            }
            if let Some(uid) = settled {
                settled_pod_is_recorded(
                    sandbox_id,
                    uid.as_deref(),
                    fence.execution.pod_uid.as_ref(),
                )?;
            }
            return Ok(fence);
        }

        let fence = reconcile().await?;
        let restoring =
            normalize_lifecycle(&fence.execution.lifecycle) == SandboxLifecycle::Restoring.as_str();
        let owned = fence
            .owned_attempt_id()
            .map(|id| (id, fence.execution.generation));
        let (upgrade, carrier) = match rendered_upgrade.flatten() {
            Some(up) => (Some(up), None),
            None if restoring => match self
                .carried_runtime_upgrade(sandbox_id, &fence.execution.pod_name, None)
                .await?
            {
                Some(carried) => (Some(carried.upgrade), Some(carried.carrier)),
                None => (None, None),
            },
            None => (None, None),
        };
        if let Some(up) = upgrade.as_ref() {
            let ns = if owned.is_some() && access && restoring {
                NotStartedPod::Delete
            } else {
                NotStartedPod::Keep
            };
            let uid = settle(
                &fence.execution.pod_name,
                MissingPod::Gone,
                ns,
                carrier,
                up,
                owned,
            )
            .await?;
            settled_pod_is_recorded(sandbox_id, uid.as_deref(), fence.execution.pod_uid.as_ref())?;
        }
        Ok(fence)
    }

    /// Resolve `(pod_name, upgrade)` for an activation joining `owner_attempt_id`
    /// toward `started`: `Ok(None)` outside `stopped`/`restoring`/`suspended`,
    /// `Ok(Some(..))` for the target pod or create, or `Err(..)` when the joined
    /// attempt ended, hasn't replaced a predecessor yet, or has unreadable annotations.
    pub(super) async fn joined_started_runtime_upgrade(
        &self,
        sandbox_id: SandboxId,
        owner_attempt_id: SandboxActivationAttemptId,
        rendered_upgrade: Option<Option<PodUpgrade>>,
        restore_storage_uri: Option<&str>,
    ) -> Result<Option<(String, Option<PodUpgrade>)>, (SubstrateError, UpgradePod)> {
        let refuse = |detail: &str, pod: UpgradePod| {
            let message = format!("sandbox {sandbox_id}'s joined activation {detail}; retry");
            Err((SubstrateError::Unavailable { message }, pod))
        };
        let (absent, may_run) = (UpgradePod::Absent, UpgradePod::MayRun);
        let Some(ex) = self
            .store
            .active_execution_status(sandbox_id)
            .await
            .map_err(|e| (e, absent))?
        else {
            return refuse("is not active", absent);
        };
        let lifecycle = normalize_lifecycle(&ex.lifecycle);
        if !matches!(lifecycle.as_str(), "stopped" | "restoring" | "suspended") {
            return Ok(None);
        }
        if ex.activation_attempt_id != Some(owner_attempt_id) {
            return refuse("ended before completion", absent);
        }
        let stopped = lifecycle == SandboxLifecycle::Stopped.as_str();
        if stopped
            && self
                .store
                .execution_predates_current_stop(sandbox_id, ex.generation)
                .await
                .map_err(|e| (e, absent))?
        {
            return refuse("hasn't replaced the stopped execution", absent);
        }
        let kube_err = |e| (kube_error_for_substrate("read joined pod", e), may_run);
        let uncached = self
            .read_sandbox_pod_uncached_bounded(&ex.pod_name)
            .await
            .map_err(kube_err)?;
        let is_gen =
            |p: &SandboxPodView| pod_matches_execution_generation(p, sandbox_id, ex.generation);
        let matches_ex = |p: &SandboxPodView| {
            ex.pod_uid
                .as_ref()
                .is_some_and(|u| p.uid() == Some(u.as_str()))
                || is_gen(p)
        };
        let creating = ex.pod_uid.is_none() && execution_pod_create_in_flight(ex.state);
        let pod = match uncached.filter(|p| matches_ex(p)) {
            Some(pod) => Some(pod),
            None if creating => self.lookup_sandbox_pod(&ex.pod_name).filter(|p| {
                is_gen(p) && p.has_annotation(SandboxPodKey::RuntimeUpgradeOperationId)
            }),
            None => None,
        };
        let act = if stopped {
            UpgradeActivation::Start
        } else {
            UpgradeActivation::Restore
        };
        let Some(pod) = pod else {
            return match rendered_upgrade.flatten() {
                Some(up) => Ok(Some((ex.pod_name, Some(up)))),
                None => refuse("hasn't materialized its pod", absent),
            };
        };
        let owner_created = ex.route_activation_id == Some(owner_attempt_id);
        let op = |d: DecidedUpgrade| {
            d.movement
                .operation_id(sandbox_id, d.activation, &d.subject)
        };
        let wanted = async |uri| match &rendered_upgrade {
            Some(decided) => Ok(decided.as_ref().map(|u| u.operation_id)),
            None if !self.k8s.runtime_upgrade_at_activation.is_enabled() => Ok(None),
            None => Ok(self
                .plan_runtime_upgrade(sandbox_id, act, uri, false)
                .await?
                .map(op)),
        };
        if pod.has_annotation(SandboxPodKey::RuntimeUpgradeOperationId) {
            let Some(up) = PodUpgrade::carried_by(&pod) else {
                return refuse("pod carries an unreadable upgrade", may_run);
            };
            if up.target_state == PodRuntimeUpgradeTargetState::Stopped {
                return refuse("hasn't replaced the stopped upgrade pod", absent);
            }
            if stopped
                && !owner_created
                && wanted(None).await.map_err(|e| (e, may_run))? != Some(up.operation_id)
            {
                return refuse("hasn't replaced the prior upgrade pod", may_run);
            }
            return Ok(Some((ex.pod_name, Some(up))));
        }
        let stale_susp = is_suspended_lifecycle(&lifecycle)
            && !pod.has_annotation(SandboxPodKey::SuspendRestoreStorageUri)
            && !pod.has_annotation(SandboxPodKey::SuspendRestoreSourceNode);
        if pod.is_deleting() || pod.is_terminal() || stale_susp {
            return refuse("hasn't replaced the prior pod", absent);
        }
        let uri =
            restore_storage_uri.or_else(|| pod.annotation(SandboxPodKey::SuspendRestoreStorageUri));
        if !owner_created && wanted(uri).await.map_err(|e| (e, absent))?.is_some() {
            return refuse("hasn't replaced the prior execution pod", absent);
        }
        Ok(Some((ex.pod_name, None)))
    }
}

impl KubernetesSubstrate {
    /// Whether the node holding stopped `sandbox_id`'s disk, which its start
    /// is pinned to (`stopped_restore_plan`), is in the Node cache and
    /// doesn't publish `environment`. A disk on no node, or on one the cache
    /// doesn't have, answers `false`, as the pinned pod's own pre-check does.
    async fn disk_node_lacks_environment(
        &self,
        sandbox_id: SandboxId,
        environment: pplx_space_execution_spec::EnvironmentReference,
    ) -> Result<bool, SubstrateError> {
        Ok(self
            .disk_node_name(sandbox_id)
            .await?
            .is_some_and(|node_name| self.cached_node_lacks_environment(&node_name, &environment)))
    }

    /// The node holding stopped `sandbox_id`'s disk, which its start is
    /// pinned to (`stopped_restore_plan`); `None` for a disk on no node.
    async fn disk_node_name(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<Option<String>, SubstrateError> {
        let source = self.store.restore_source_plan(sandbox_id).await?;
        Ok(source
            .node_name
            .filter(|_| !source.stopped_evacuation_unplaced))
    }
}

/// A cold-boot upgrade [`KubernetesSubstrate::decide_runtime_upgrade`] chose.
#[derive(Clone, Debug)]
pub(super) struct DecidedUpgrade {
    pub(super) movement: EnvironmentMove,
    pub(super) activation: UpgradeActivation,
    /// What is booted: the checkpoint for a restore, the recorded execution
    /// for a start. It names the operation.
    pub(super) subject: String,
    /// The local artifact of the checkpoint a restore was decided from,
    /// which the node must find pinned to boot it.
    pub(super) checkpoint: Option<LocalArtifactId>,
}

impl DecidedUpgrade {
    /// The upgrade as `sandbox_id`'s pod renders it, leaving the sandbox in
    /// `target_state`. A `started` target derives its operation from what is
    /// booted, so every retry names the same operation under the same
    /// authorization. A `stopped` target names a fresh one on every
    /// decision, which keeps it apart from a start's operation, since a node
    /// refuses to reuse an operation for another target state. Activations
    /// render only `started` targets.
    pub(super) fn pod_upgrade(
        &self,
        sandbox_id: SandboxId,
        target_state: PodRuntimeUpgradeTargetState,
    ) -> PodUpgrade {
        let operation_id = match target_state {
            PodRuntimeUpgradeTargetState::Started => {
                self.movement
                    .operation_id(sandbox_id, self.activation, &self.subject)
            }
            PodRuntimeUpgradeTargetState::Stopped => uuid::Uuid::now_v7(),
        };
        let authorization = self.movement.authorization(self.activation);
        tracing::info!(
            sandbox_id = %sandbox_id,
            %operation_id,
            target_state = target_state.as_str(),
            "booting the sandbox's pod through its runtime upgrade"
        );
        PodUpgrade {
            operation_id,
            target: self.movement.to,
            authorization_id: authorization.authorization_id,
            authorization_reason: authorization.reason,
            memory_loss: authorization.memory_loss,
            target_state,
            checkpoint_local_artifact_id: self.checkpoint,
        }
    }
}

/// No recorded execution attributes the sandbox to a catalog environment. The
/// node's execution policy still refuses a runtime that may not execute; this
/// only means the control plane can't move it first.
fn unattributed<T>(sandbox_id: SandboxId, activation: UpgradeActivation) -> Option<T> {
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
