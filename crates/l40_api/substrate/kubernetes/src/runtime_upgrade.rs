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

use std::sync::Arc;
use std::time::Duration;

use super::KubernetesSubstrate;
use super::execution::UserRestoreJoin;
use super::pod_ops::{
    UpgradePod, kube_error_for_substrate, pinned_node_lacks_environment,
    pod_matches_execution_generation,
};
use super::pod_runtime_upgrade::{
    MissingPod, NotStartedPod, PodUpgrade, PodUpgradeFailure, PodUpgradeWait,
    settled_pod_is_recorded,
};
use super::runtime_upgrade_dispatch::{
    dispatch_store_error, pod_upgrade_from_dispatch, until_upgrade_deadline,
};
use super::sandbox_pod_view::{SandboxPodKey, SandboxPodView};
use super::store::{
    K8sStore, ReconciledActivationFence, RestoreClaim, RestoreClaimRevert, UserRestoreObservation,
};
use super::support::{execution_pod_create_in_flight, remaining_ready_window};
use super::{is_suspended_lifecycle, normalize_lifecycle};
use pplx_space_runtime_environment_policy_store::RuntimeEnvironmentState;
use pplx_space_sandbox_model::{
    SandboxActivationAttemptId, SandboxId, SandboxLifecycle, SandboxTransitionTargetState,
};
use pplx_space_sandbox_pod::PodRuntimeUpgradeTargetState;
use pplx_space_sandbox_store::runtime_upgrade_dispatches::{
    self as store, RuntimeUpgradeDispatchTargetState as StoreTarget,
};
use pplx_space_snapshot_model::{LocalArtifactId, SnapshotId};
use pplx_space_substrate::SubstrateError;
use pplx_space_substrate::runtime_upgrade::{
    EnvironmentMove, RestoreMemoryDrop, RestoreMemoryDropOutcome, RuntimePlan, UpgradeActivation,
    UpgradeCause, attribute, decide, has_memory_retired_environment, stranded_error,
    unattributed_memory_retired_error,
};
use tokio::time::Instant;

/// Wall-clock ceiling on a detached restore-time memory drop task.
const RESTORE_MEMORY_DROP_BUDGET: Duration = Duration::from_secs(600);
/// Bound on parking/releasing the user restore lease after pre-pod failure
/// (kept below `space-cluster-controller`'s 10 s `SHUTDOWN_DRAIN_TIMEOUT`).
pub(super) const RESTORE_DROP_CLEANUP_TIMEOUT: Duration = Duration::from_secs(5);
/// Bound on post-timeout observation and caller-awaited pre-pod cleanup.
pub(super) const FINAL_RESTORE_OBSERVATION_MAX_RESERVE: Duration = Duration::from_millis(250);

/// What a Kubernetes activation does with the runtime-upgrade decision.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum ActivationRuntimePlan {
    NoWakeUpgrade,
    DropMemoryAndColdBoot(EnvironmentMove),
    PodUpgrade(PodUpgrade),
}

#[derive(Clone, Debug)]
enum PlannedActivation {
    AsRecorded,
    DropMemoryAndColdBoot(EnvironmentMove),
    ColdBootUpgrade(DecidedUpgrade),
}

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
        fence_epoch: u64,
    ) -> Result<Option<PodUpgrade>, SubstrateError> {
        match self
            .decide_activation_runtime_at_epoch(
                sandbox_id,
                activation,
                restore_storage_uri,
                restore_source_node,
                true,
                fence_epoch,
            )
            .await?
        {
            ActivationRuntimePlan::NoWakeUpgrade => Ok(None),
            ActivationRuntimePlan::PodUpgrade(upgrade) => Ok(Some(upgrade)),
            ActivationRuntimePlan::DropMemoryAndColdBoot(to_default) => {
                Err(retryable_timeout(format!(
                    "sandbox {sandbox_id} requires a restore-time memory drop from {} to {} \
                     before pod placement",
                    to_default.from, to_default.to
                )))
            }
        }
    }

    /// [`Self::activation_runtime_upgrade`]'s cold-boot upgrade decision,
    /// whatever the activation setting: the move and the upgrade that makes
    /// it, or `None` to stay on the recorded environment. A stranded sandbox
    /// is refused.
    pub(super) async fn decide_runtime_upgrade(
        &self,
        sandbox_id: SandboxId,
        activation: UpgradeActivation,
        restore_storage_uri: Option<&str>,
    ) -> Result<Option<DecidedUpgrade>, SubstrateError> {
        match self
            .plan_runtime_upgrade(sandbox_id, activation, restore_storage_uri, true, true)
            .await?
        {
            PlannedActivation::AsRecorded | PlannedActivation::DropMemoryAndColdBoot(_) => Ok(None),
            PlannedActivation::ColdBootUpgrade(decided) => Ok(Some(decided)),
        }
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

    /// Decide the activation runtime plan before pod creation (`allow_runtime_upgrade`
    /// is `false` for node-drain evacuations; `memory_retired` always runs).
    #[cfg(test)]
    pub(super) async fn decide_activation_runtime(
        &self,
        sandbox_id: SandboxId,
        activation: UpgradeActivation,
        restore_storage_uri: Option<&str>,
        restore_source_node: Option<&str>,
        allow_runtime_upgrade: bool,
    ) -> Result<ActivationRuntimePlan, SubstrateError> {
        self.decide_activation_runtime_at_epoch(
            sandbox_id,
            activation,
            restore_storage_uri,
            restore_source_node,
            allow_runtime_upgrade,
            0,
        )
        .await
    }

    pub(super) async fn decide_activation_runtime_at_epoch(
        &self,
        sandbox_id: SandboxId,
        activation: UpgradeActivation,
        restore_storage_uri: Option<&str>,
        restore_source_node: Option<&str>,
        allow_runtime_upgrade: bool,
        fence_epoch: u64,
    ) -> Result<ActivationRuntimePlan, SubstrateError> {
        let upgrade_at_activation =
            allow_runtime_upgrade && self.k8s.runtime_upgrade_at_activation.is_enabled();
        match self
            .plan_runtime_upgrade(
                sandbox_id,
                activation,
                restore_storage_uri,
                upgrade_at_activation,
                true,
            )
            .await?
        {
            PlannedActivation::AsRecorded => Ok(ActivationRuntimePlan::NoWakeUpgrade),
            PlannedActivation::DropMemoryAndColdBoot(to_default) => {
                Ok(ActivationRuntimePlan::DropMemoryAndColdBoot(to_default))
            }
            PlannedActivation::ColdBootUpgrade(mut decided) => {
                if self.k8s.environment_placement.refuses() {
                    let pinned = match activation {
                        UpgradeActivation::Restore => restore_storage_uri
                            .is_none()
                            .then(|| restore_source_node.map(str::to_owned))
                            .flatten(),
                        UpgradeActivation::Start => match decided.disk_node_name.take() {
                            Some(node_name) => node_name,
                            None => self.disk_node_name(sandbox_id).await?,
                        },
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
                Ok(ActivationRuntimePlan::PodUpgrade(decided.pod_upgrade(
                    sandbox_id,
                    PodRuntimeUpgradeTargetState::Started,
                    fence_epoch,
                )))
            }
        }
    }

    async fn plan_runtime_upgrade(
        &self,
        sandbox_id: SandboxId,
        activation: UpgradeActivation,
        restore_storage_uri: Option<&str>,
        consider_cold_boot_upgrade: bool,
        emit: bool,
    ) -> Result<PlannedActivation, SubstrateError> {
        if !consider_cold_boot_upgrade && activation == UpgradeActivation::Start {
            return Ok(PlannedActivation::AsRecorded);
        }
        // Restores refresh from an unlocked read first so allowed or
        // unconfigured paths stay off `runtime_environment_policy FOR UPDATE`;
        // paths where `memory_retired` can apply re-read under `FOR KEY SHARE`.
        let policy_record = match activation {
            UpgradeActivation::Restore => {
                self.runtime_policy
                    .refresh(|| self.store.runtime_environment_policy_record())
                    .await?
            }
            UpgradeActivation::Start => {
                self.runtime_policy
                    .get(|| self.store.runtime_environment_policy_record())
                    .await?
            }
        };
        let policy = &policy_record.policy;
        // Without a default the policy narrows nothing (`retire` also requires
        // a committed default), so no evidence or policy lock is needed.
        if policy.default_environment.is_none() {
            if emit && consider_cold_boot_upgrade {
                record(sandbox_id, activation, RuntimePlan::AsRecorded);
            }
            return Ok(PlannedActivation::AsRecorded);
        }
        let retirement_possible = activation == UpgradeActivation::Restore
            && (has_memory_retired_environment(&policy_record)
                || policy
                    .environments
                    .values()
                    .any(|state| *state == RuntimeEnvironmentState::Deprecated));
        if !consider_cold_boot_upgrade && !retirement_possible {
            return Ok(PlannedActivation::AsRecorded);
        }
        let recorded = match activation {
            UpgradeActivation::Restore => {
                self.store
                    .restore_checkpoint_execution(sandbox_id, restore_storage_uri)
                    .await?
            }
            UpgradeActivation::Start => self.store.last_published_execution(sandbox_id).await?,
        };
        let Some(recorded) = recorded else {
            let policy_record = if retirement_possible {
                self.runtime_policy
                    .refresh(|| self.store.runtime_environment_policy_serialized())
                    .await?
            } else {
                policy_record
            };
            let guard_unattributed_restore = activation == UpgradeActivation::Restore
                && has_memory_retired_environment(&policy_record);
            return finish_unattributed(
                sandbox_id,
                activation,
                &policy_record,
                guard_unattributed_restore,
                emit && consider_cold_boot_upgrade,
                emit,
            );
        };
        // A resume's upgrade boots the node's copy of the checkpoint only if
        // the node can tell it's this one, by its local artifact; when memory
        // retirement can't apply, leave an unidentified checkpoint to the
        // node's own restore.
        if !retirement_possible
            && activation == UpgradeActivation::Restore
            && recorded.local_artifact_id.is_none()
        {
            return finish_unattributed(
                sandbox_id,
                activation,
                &policy_record,
                false,
                emit && consider_cold_boot_upgrade,
                emit,
            );
        }
        // A bound record on an allowed environment stays whatever the catalog
        // says (`retire` also requires a committed `deprecated` state), so the
        // common case reads neither the catalog nor the serialized policy lock.
        if let Some(bound) = recorded
            .execution
            .environment
            .as_deref()
            .and_then(|environment| environment.parse().ok())
        {
            let state = policy.environments.get(&bound);
            if state == Some(&RuntimeEnvironmentState::Allowed) {
                if emit && consider_cold_boot_upgrade {
                    record(sandbox_id, activation, RuntimePlan::AsRecorded);
                }
                return Ok(PlannedActivation::AsRecorded);
            }
            if !consider_cold_boot_upgrade
                && state != Some(&RuntimeEnvironmentState::Deprecated)
                && !policy_record.memory_retired_environments.contains(&bound)
            {
                return Ok(PlannedActivation::AsRecorded);
            }
        }
        let (policy_record, catalog) = if retirement_possible {
            self.refresh_serialized_policy_and_catalog().await?
        } else {
            (
                policy_record,
                self.store.unretired_runtime_environments().await?,
            )
        };
        let policy = &policy_record.policy;
        let guard_unattributed_restore = activation == UpgradeActivation::Restore
            && has_memory_retired_environment(&policy_record);
        let Some(from) = attribute(&recorded.execution, &catalog, policy.legacy_unbound_allowed)
        else {
            return finish_unattributed(
                sandbox_id,
                activation,
                &policy_record,
                guard_unattributed_restore,
                emit && consider_cold_boot_upgrade,
                emit,
            );
        };
        let from_catalog = catalog
            .iter()
            .find(|environment| environment.reference == from);
        let mut fell_back = false;
        let mut disk_node_name = None;
        let (policy_record, from, plan) = match decide(
            policy,
            &policy_record.memory_retired_environments,
            activation,
            from,
            from_catalog,
        ) {
            // Re-read the live serialized policy and catalog before authorizing
            // checkpoint memory loss when `retirement_possible` didn't already
            // serialize this activation.
            plan if !retirement_possible
                && matches!(
                    plan,
                    RuntimePlan::ColdBootUpgrade(to_default)
                        if to_default.authorization(activation).memory_loss
                ) =>
            {
                let (current, fresh_catalog) = self.refresh_serialized_policy_and_catalog().await?;
                let guard_fresh_restore = activation == UpgradeActivation::Restore
                    && !current.memory_retired_environments.is_empty();
                let Some(fresh_from) = attribute(
                    &recorded.execution,
                    &fresh_catalog,
                    current.policy.legacy_unbound_allowed,
                ) else {
                    return finish_unattributed(
                        sandbox_id,
                        activation,
                        &current,
                        guard_fresh_restore,
                        emit && consider_cold_boot_upgrade,
                        emit,
                    );
                };
                let fresh_from_catalog = fresh_catalog
                    .iter()
                    .find(|environment| environment.reference == fresh_from);
                let next = decide(
                    &current.policy,
                    &current.memory_retired_environments,
                    activation,
                    fresh_from,
                    fresh_from_catalog,
                );
                (current, fresh_from, next)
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
                        .disk_node_lacks_environment(sandbox_id, to_default.to, &mut disk_node_name)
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
                (policy_record, from, RuntimePlan::AsRecorded)
            }
            plan => (policy_record, from, plan),
        };
        let memory_retired = activation == UpgradeActivation::Restore
            && policy_record.memory_retired_environments.contains(&from);
        if !consider_cold_boot_upgrade && !memory_retired {
            return Ok(PlannedActivation::AsRecorded);
        }
        if !memory_retired
            && activation == UpgradeActivation::Restore
            && recorded.local_artifact_id.is_none()
        {
            return finish_unattributed(
                sandbox_id,
                activation,
                &policy_record,
                false,
                emit && consider_cold_boot_upgrade,
                emit,
            );
        }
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
            RuntimePlan::AsRecorded | RuntimePlan::RestoreOnDefault(_) => {
                Ok(PlannedActivation::AsRecorded)
            }
            RuntimePlan::DropMemoryAndColdBoot(to_default) => {
                Ok(PlannedActivation::DropMemoryAndColdBoot(to_default))
            }
            RuntimePlan::ColdBootUpgrade(to_default) => {
                Ok(PlannedActivation::ColdBootUpgrade(DecidedUpgrade {
                    movement: to_default,
                    activation,
                    subject: recorded.subject,
                    checkpoint: recorded.local_artifact_id,
                    checkpoint_id: recorded.checkpoint_id,
                    disk_node_name,
                }))
            }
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
                .joined_started_runtime_upgrade(
                    sandbox_id,
                    owner_id,
                    rendered_upgrade,
                    uri,
                    deadline,
                )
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
            None if restoring => match until_upgrade_deadline(
                deadline,
                self.carried_runtime_upgrade(sandbox_id, &fence.execution.pod_name, None),
            )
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
        deadline: Instant,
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
        let uncached = until_upgrade_deadline(deadline, async {
            self.read_sandbox_pod_uncached_bounded(&ex.pod_name)
                .await
                .map_err(|e| kube_error_for_substrate("read joined pod", e))
        })
        .await
        .map_err(|e| (e, may_run))?;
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
            if let Some(r) = self
                .dispatch_row(sandbox_id)
                .await
                .map_err(|e| (e, may_run))?
                .filter(|r| !r.is_settled())
            {
                if r.target_state == StoreTarget::Stopped {
                    return refuse("hasn't replaced the stopped upgrade pod", absent);
                }
                if r.execution_generation.map(i64::from) == Some(ex.generation) {
                    return Ok(Some((ex.pod_name, Some(pod_upgrade_from_dispatch(&r)))));
                }
            }
            return match rendered_upgrade.flatten() {
                Some(up) => Ok(Some((ex.pod_name, Some(up)))),
                None => refuse("hasn't materialized its pod", absent),
            };
        };
        let owner_created = ex.route_activation_id == Some(owner_attempt_id);
        let wanted = async |uri| match &rendered_upgrade {
            Some(decided) => Ok(decided.as_ref().map(|u| u.operation_id)),
            None if !self.k8s.runtime_upgrade_at_activation.is_enabled() => Ok(None),
            None => {
                let ep = store::fence_epoch(self.pool(), sandbox_id)
                    .await
                    .map_err(|e| dispatch_store_error("epoch", &e))?;
                Ok(
                    match self
                        .plan_runtime_upgrade(sandbox_id, act, uri, true, false)
                        .await?
                    {
                        PlannedActivation::ColdBootUpgrade(d) => {
                            Some(d.movement.operation_id_at_epoch(
                                sandbox_id,
                                d.activation,
                                &d.subject,
                                ep,
                            ))
                        }
                        PlannedActivation::AsRecorded
                        | PlannedActivation::DropMemoryAndColdBoot(_) => None,
                    },
                )
            }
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
        cached_disk_node: &mut Option<Option<String>>,
    ) -> Result<bool, SubstrateError> {
        let disk_node = cached_disk_node.insert(self.disk_node_name(sandbox_id).await?);
        Ok(disk_node
            .as_deref()
            .is_some_and(|node_name| self.cached_node_lacks_environment(node_name, &environment)))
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

/// A cold-boot upgrade [`KubernetesSubstrate::plan_runtime_upgrade`] chose.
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
    /// Snapshot ID of the checkpoint a restore was decided from; `None` for a
    /// `stopped` start.
    pub(super) checkpoint_id: Option<SnapshotId>,
    /// Cached `disk_node_name` lookup when `plan_runtime_upgrade` already read
    /// `restore_source_plan` for a deprecated `Start` check under the
    /// environment placement gate (`Some(None)` = unplaced disk).
    pub(super) disk_node_name: Option<Option<String>>,
}

impl DecidedUpgrade {
    /// The upgrade as `sandbox_id`'s pod renders it, leaving the sandbox in
    /// `target_state`. A `started` target derives its operation from what is
    /// booted and `fence_epoch`, so every retry names the same operation under
    /// the same authorization. A `stopped` target names a fresh one on every
    /// decision: its claim records the operation on the execution, in the
    /// same transaction and before any pod carries it, and every retry
    /// reads it back from there. A fresh id also keeps it apart from a
    /// start's operation, which a node refuses to reuse for another target
    /// state, and from one the control plane abandoned on the node
    /// (`AbandonRuntimeUpgrade`), which the node refuses for good.
    pub(super) fn pod_upgrade(
        &self,
        sandbox_id: SandboxId,
        target_state: PodRuntimeUpgradeTargetState,
        fence_epoch: u64,
    ) -> PodUpgrade {
        let operation_id = match target_state {
            PodRuntimeUpgradeTargetState::Started => self.movement.operation_id_at_epoch(
                sandbox_id,
                self.activation,
                &self.subject,
                fence_epoch,
            ),
            PodRuntimeUpgradeTargetState::Stopped => uuid::Uuid::now_v7(),
        };
        let authorization = self.movement.authorization(self.activation);
        tracing::info!(
            sandbox_id = %sandbox_id,
            %operation_id,
            fence_epoch,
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
            checkpoint_id: self.checkpoint_id,
            pinned_worker_node_name: None,
            fence_epoch,
        }
    }
}

impl KubernetesSubstrate {
    async fn refresh_serialized_policy_and_catalog(
        &self,
    ) -> Result<
        (
            Arc<pplx_space_runtime_environment_policy_store::RuntimeEnvironmentPolicyRecord>,
            Vec<pplx_space_substrate::runtime_upgrade::CatalogEnvironment>,
        ),
        SubstrateError,
    > {
        let mut catalog = None;
        let policy = self
            .runtime_policy
            .refresh(|| async {
                let (fresh_policy, fresh_catalog) = self
                    .store
                    .runtime_environment_policy_and_catalog_serialized()
                    .await?;
                catalog = Some(fresh_catalog);
                Ok::<_, SubstrateError>(fresh_policy)
            })
            .await?;
        Ok((policy, catalog.expect("refresh ran closure")))
    }

    /// Spawn or reject a restore-time checkpoint-memory drop before pod
    /// creation, then wait up to `phase_deadline` for its outcome.
    pub(super) async fn execute_restore_memory_drop<T>(
        &self,
        sandbox_id: SandboxId,
        restore_claim: Option<RestoreClaim>,
        fence_renewal: &mut Option<tokio_util::sync::DropGuard>,
        to_default: EnvironmentMove,
        owned_by_task: &std::sync::atomic::AtomicBool,
        phase_deadline: Instant,
    ) -> Result<T, SubstrateError> {
        let Some(restore_lease_token) = restore_claim.and_then(RestoreClaim::restore_lease_token)
        else {
            let recovery = if matches!(restore_claim, Some(RestoreClaim::FreshFromSuspended { .. }))
            {
                "or restore/wake/delete the sandbox"
            } else {
                "or delete the sandbox"
            };
            return Err(SubstrateError::FailedPrecondition {
                message: format!(
                    "sandbox {sandbox_id} cannot drop retired checkpoint memory from {} to {} \
                     without a user restore lease; unretire with \
                     PUT /admin/api/v1/runtime-environments/{}/memory (action: \"unretire\", \
                     moving the environment to deprecated first if blocked) {recovery}",
                    to_default.from, to_default.to, to_default.from
                ),
            });
        };
        let Some(memory_drop) = self.memory_drop.clone() else {
            return Err(retryable_timeout(format!(
                "sandbox {sandbox_id} requires a restore-time memory drop from {} to {}, \
                 which is disabled on this replica; retry",
                to_default.from, to_default.to
            )));
        };
        // No execution dispatch fence exists before pod creation; drop any guard
        // now so the detached drop task doesn't poll `sandbox_k8s_executions`.
        *fence_renewal = None;
        let store = self.store.clone();
        let restore_waiters = self.restore_waiters.clone();
        let shutdown_token = self.shutdown_token.clone();
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.task_tracker.spawn(async move {
            let (error, committed_drop) = run_restore_memory_drop_task(
                &store,
                memory_drop.as_ref(),
                &shutdown_token,
                sandbox_id,
                restore_lease_token,
                to_default,
            )
            .await;
            if !committed_drop {
                park_or_release_after_restore_drop_failure(
                    &store,
                    sandbox_id,
                    restore_claim,
                    restore_lease_token,
                )
                .await;
            }
            restore_waiters.notify_poller();
            let _ = tx.send(error);
        });
        owned_by_task.store(true, std::sync::atomic::Ordering::Release);
        match tokio::time::timeout_at(phase_deadline, rx).await {
            Ok(Ok(error)) => Err(error),
            Ok(Err(_)) | Err(_) => Err(self
                .in_flight_detached_restore_memory_drop(sandbox_id)
                .await),
        }
    }

    pub(super) async fn finish_timed_out_user_restore_wait(
        &self,
        sandbox_id: SandboxId,
        mut last_lease_deadline: Option<Instant>,
        mut sealed_wait: bool,
    ) -> Result<UserRestoreJoin, SubstrateError> {
        let reserve_deadline = Instant::now() + FINAL_RESTORE_OBSERVATION_MAX_RESERVE;
        if let Ok(obs) = tokio::time::timeout_at(
            reserve_deadline,
            self.store.observe_user_restore(sandbox_id),
        )
        .await
        {
            match obs {
                Ok(UserRestoreObservation::MemoryDropped) => {
                    return Err(super::store::memory_dropped_restore_pending());
                }
                Ok(UserRestoreObservation::Routable {
                    generation,
                    pod_name,
                    pod_ip,
                }) => {
                    return self
                        .binding_for_routable_pod(generation, pod_name, &pod_ip)
                        .map(|binding| UserRestoreJoin::Completed(Box::new(binding)));
                }
                Ok(
                    UserRestoreObservation::Claimable | UserRestoreObservation::StartedUnroutable,
                ) => {
                    sealed_wait = false;
                    last_lease_deadline = None;
                }
                Ok(UserRestoreObservation::InFlight {
                    lease_remaining,
                    memory_drop_sealed,
                }) => {
                    last_lease_deadline = Some(Instant::now() + lease_remaining);
                    sealed_wait = memory_drop_sealed;
                }
                Err(err @ SubstrateError::NotFound { .. }) => return Err(err),
                Err(_) => {}
            }
        }
        if sealed_wait {
            return Err(super::store::memory_drop_in_progress());
        }
        Err(SubstrateError::RestoreInFlight {
            message: format!(
                "sandbox restore is already in flight for sandbox {sandbox_id}; \
                 retry the same sandbox after the restore lease expires"
            ),
            lease_remaining: last_lease_deadline.map(remaining_ready_window),
        })
    }

    pub(super) async fn in_flight_detached_restore_memory_drop(
        &self,
        sandbox_id: SandboxId,
    ) -> SubstrateError {
        let mut lease_remaining = None;
        if let Ok(obs) = tokio::time::timeout(
            FINAL_RESTORE_OBSERVATION_MAX_RESERVE,
            self.store.observe_user_restore(sandbox_id),
        )
        .await
        {
            match obs {
                Ok(UserRestoreObservation::MemoryDropped) => {
                    return super::store::memory_dropped_restore_pending();
                }
                Ok(UserRestoreObservation::InFlight {
                    memory_drop_sealed: true,
                    ..
                }) => return super::store::memory_drop_in_progress(),
                Ok(UserRestoreObservation::InFlight {
                    lease_remaining: remaining,
                    memory_drop_sealed: false,
                }) => lease_remaining = Some(remaining),
                Err(err @ SubstrateError::NotFound { .. }) => return err,
                Ok(_) | Err(_) => {}
            }
        }
        SubstrateError::RestoreInFlight {
            message: format!(
                "sandbox {sandbox_id} restore-time memory drop is in flight; \
                 retry the same sandbox"
            ),
            lease_remaining,
        }
    }

    #[expect(clippy::too_many_arguments, reason = "explicit pre-pod cleanup inputs")]
    pub(super) async fn cleanup_pre_pod_restore_failure(
        &self,
        sandbox_id: SandboxId,
        restore_claim: Option<RestoreClaim>,
        assigned_attempt: Option<(pplx_space_sandbox_model::SandboxActivationAttemptId, i64)>,
        memory_drop_entered: bool,
        wait_budget_elapsed: bool,
        err: Option<&SubstrateError>,
        wake_dispatch: super::pod_ops::WakeDispatchStatus,
    ) {
        if memory_drop_entered
            && let Some(token) = restore_claim.and_then(RestoreClaim::restore_lease_token)
        {
            let store = self.store.clone();
            let waiters = self.restore_waiters.clone();
            let task = self.task_tracker.spawn(async move {
                park_or_release_after_restore_drop_failure(
                    &store,
                    sandbox_id,
                    restore_claim,
                    token,
                )
                .await;
                waiters.notify_poller();
            });
            let _ = tokio::time::timeout(FINAL_RESTORE_OBSERVATION_MAX_RESERVE, task).await;
            return;
        }
        let should_revert = (wait_budget_elapsed
            && matches!(restore_claim, Some(RestoreClaim::FreshFromSuspended { .. })))
            || super::execution::restore_failure_should_revert_to_suspended(
                restore_claim,
                err,
                wake_dispatch,
            );
        let confirmed_refusal =
            super::execution::wake_failure_should_release_restore_lease(err, wake_dispatch);
        let should_release = !should_revert && (wait_budget_elapsed || confirmed_refusal);
        let Some(restore_claim) = restore_claim.filter(|_| should_revert || should_release) else {
            return;
        };
        let check_redrive_execution =
            !confirmed_refusal && matches!(restore_claim, RestoreClaim::RedroveRestoring { .. });
        let substrate = self.clone();
        let task = self.task_tracker.spawn(async move {
            run_bounded_cleanup(sandbox_id, async {
                if should_revert {
                    substrate
                        .revert_failed_restore_claim(sandbox_id, restore_claim, assigned_attempt)
                        .await;
                } else if let Some(token) = restore_claim.restore_lease_token() {
                    if check_redrive_execution {
                        match substrate.store.active_execution_status(sandbox_id).await {
                            Ok(None) => {}
                            Ok(Some(_)) => return,
                            Err(error) => {
                                tracing::warn!(
                                    sandbox_id = %sandbox_id,
                                    %error,
                                    "failed to inspect active execution before pre-pod redrive lease release; keeping lease"
                                );
                                return;
                            }
                        }
                    }
                    release_lease_logged(&substrate.store, sandbox_id, token).await;
                }
            })
            .await;
            substrate.restore_waiters.notify_poller();
        });
        let _ = tokio::time::timeout(FINAL_RESTORE_OBSERVATION_MAX_RESERVE, task).await;
    }
}

async fn run_restore_memory_drop_task(
    store: &K8sStore,
    memory_drop: &dyn RestoreMemoryDrop,
    shutdown_token: &tokio_util::sync::CancellationToken,
    sandbox_id: SandboxId,
    restore_lease_token: uuid::Uuid,
    to_default: EnvironmentMove,
) -> (SubstrateError, bool) {
    let outcome = tokio::select! {
        biased;
        () = shutdown_token.cancelled() => {
            return (
                retryable_timeout(format!(
                    "sandbox {sandbox_id} restore-time memory drop from {} to {} was \
                     interrupted by shutdown; retry",
                    to_default.from, to_default.to
                )),
                false,
            );
        }
        timed = tokio::time::timeout(
            RESTORE_MEMORY_DROP_BUDGET,
            memory_drop.drop_for_restore(
                store.pool(),
                sandbox_id,
                restore_lease_token,
                Some(to_default.from),
            ),
        ) => match timed {
            Ok(outcome) => outcome,
            Err(_elapsed) => {
                return (
                    retryable_timeout(format!(
                        "sandbox {sandbox_id} restore-time memory drop from {} to {} \
                         exceeded {}s; retry",
                        to_default.from,
                        to_default.to,
                        RESTORE_MEMORY_DROP_BUDGET.as_secs()
                    )),
                    false,
                );
            }
        }
    };
    match outcome {
        Ok(RestoreMemoryDropOutcome::Dropped | RestoreMemoryDropOutcome::AlreadyDropped) => {
            (super::store::memory_dropped_restore_pending(), true)
        }
        Ok(RestoreMemoryDropOutcome::NotEligible { reason, retryable }) => {
            tracing::warn!(
                %sandbox_id,
                from = %to_default.from,
                to = %to_default.to,
                %reason,
                retryable,
                "restore-time memory drop refused; releasing restore claim"
            );
            let err = if retryable {
                retryable_timeout(format!(
                    "sandbox {sandbox_id} requires a restore-time memory drop from {} to {} \
                     ({reason}); retry",
                    to_default.from, to_default.to
                ))
            } else {
                SubstrateError::FailedPrecondition {
                    message: format!(
                        "sandbox {sandbox_id} cannot drop retired checkpoint memory from {} \
                         to {} ({reason}); unretire with \
                         PUT /admin/api/v1/runtime-environments/{}/memory (action: \"unretire\", \
                         moving the environment to deprecated first if blocked) or drop/delete \
                         the sandbox",
                        to_default.from, to_default.to, to_default.from
                    ),
                }
            };
            (err, false)
        }
        Err(error) => (error, false),
    }
}

fn retryable_timeout(message: String) -> SubstrateError {
    SubstrateError::Timeout {
        message,
        phase: None,
    }
}

async fn release_lease_logged(store: &K8sStore, sandbox_id: SandboxId, token: uuid::Uuid) {
    if let Err(error) = store.release_user_restore_lease(sandbox_id, token).await {
        tracing::warn!(%sandbox_id, %error, "failed to release restore lease after pre-pod failure");
    }
}

async fn run_bounded_cleanup(sandbox_id: SandboxId, fut: impl std::future::Future<Output = ()>) {
    if tokio::time::timeout(RESTORE_DROP_CLEANUP_TIMEOUT, fut)
        .await
        .is_err()
    {
        tracing::warn!(
            %sandbox_id,
            timeout_secs = RESTORE_DROP_CLEANUP_TIMEOUT.as_secs(),
            "timed out reverting or releasing restore lease after pre-pod failure"
        );
    }
}

pub(super) async fn park_or_release_after_restore_drop_failure(
    store: &K8sStore,
    sandbox_id: SandboxId,
    restore_claim: Option<RestoreClaim>,
    restore_lease_token: uuid::Uuid,
) {
    run_bounded_cleanup(sandbox_id, async {
        // Revert to `suspended` only for a fresh claim from `suspended`: parking a
        // redrive of an already-`restoring` row would reset `lifecycle_changed_at`
        // and defeat `restoring_episode_deadline`.
        if matches!(restore_claim, Some(RestoreClaim::FreshFromSuspended { .. })) {
            match store
                .park_unplaced_restore_as_suspended(sandbox_id, restore_lease_token)
                .await
            {
                Ok(true) => {
                    crate::metrics::sandbox::restore::claim_reverted(
                        RestoreClaimRevert::LifecycleOnly.metric_outcome(),
                    );
                    return;
                }
                Ok(false) => {}
                Err(error) => {
                    tracing::warn!(
                        %sandbox_id,
                        %error,
                        "failed to park unplaced restore as suspended after restore-time memory drop failure"
                    );
                }
            }
        }
        release_lease_logged(store, sandbox_id, restore_lease_token).await;
    })
    .await;
}

fn finish_unattributed(
    sandbox_id: SandboxId,
    activation: UpgradeActivation,
    policy_record: &pplx_space_runtime_environment_policy_store::RuntimeEnvironmentPolicyRecord,
    guard_unattributed_restore: bool,
    emit_unattributed: bool,
    emit_retired_guard: bool,
) -> Result<PlannedActivation, SubstrateError> {
    if guard_unattributed_restore {
        if emit_retired_guard {
            tracing::warn!(
                sandbox_id = %sandbox_id,
                activation = activation.as_str(),
                "no recorded execution attributes this sandbox to a catalog environment while \
                 checkpoint memory is retired; refusing restore"
            );
            crate::metrics::runtime_upgrade::activation_decision(
                activation.as_str(),
                "unattributed",
                "none",
            );
        }
        return Err(unattributed_memory_retired_error(sandbox_id, policy_record));
    }
    if emit_unattributed {
        let _ = unattributed::<()>(sandbox_id, activation);
    }
    Ok(PlannedActivation::AsRecorded)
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
