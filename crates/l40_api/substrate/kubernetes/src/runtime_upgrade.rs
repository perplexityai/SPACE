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

use std::sync::Arc;
use std::time::Duration;

use super::KubernetesSubstrate;
use super::execution::UserRestoreJoin;
use super::store::{K8sStore, RestoreClaim, RestoreClaimRevert, UserRestoreObservation};
use super::support::remaining_ready_window;
use pplx_space_runtime_environment_policy_store::RuntimeEnvironmentState;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_substrate::SubstrateError;
use pplx_space_substrate::runtime_upgrade::{
    EnvironmentMove, RestoreMemoryDrop, RestoreMemoryDropOutcome, RuntimePlan, UpgradeActivation,
    attribute, decide, has_memory_retired_environment, stranded_error,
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
    WakeUpgrade(pplx_space_sbx_mgr_client::proto::WakeRuntimeUpgrade),
}

impl KubernetesSubstrate {
    pub fn with_memory_drop(mut self, memory_drop: Option<Arc<dyn RestoreMemoryDrop>>) -> Self {
        self.memory_drop = memory_drop;
        self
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
        match self
            .decide_activation_runtime_with_wake_upgrade(
                sandbox_id,
                activation,
                restore_storage_uri,
                true,
            )
            .await?
        {
            ActivationRuntimePlan::NoWakeUpgrade => Ok(None),
            ActivationRuntimePlan::WakeUpgrade(upgrade) => Ok(Some(upgrade)),
            ActivationRuntimePlan::DropMemoryAndColdBoot(to_default) => {
                Err(retryable_timeout(format!(
                    "sandbox {sandbox_id} requires a restore-time memory drop from {} to {} \
                     before pod placement",
                    to_default.from, to_default.to
                )))
            }
        }
    }

    /// Decide the activation runtime plan before pod creation (`allow_wake_upgrade`
    /// is `false` for node-drain evacuations; `memory_retired` always runs).
    pub(super) async fn decide_activation_runtime_with_wake_upgrade(
        &self,
        sandbox_id: SandboxId,
        activation: UpgradeActivation,
        restore_storage_uri: Option<&str>,
        allow_wake_upgrade: bool,
    ) -> Result<ActivationRuntimePlan, SubstrateError> {
        let upgrade_at_activation =
            allow_wake_upgrade && self.k8s.runtime_upgrade_at_activation.is_enabled();
        if !upgrade_at_activation && activation == UpgradeActivation::Start {
            return Ok(ActivationRuntimePlan::NoWakeUpgrade);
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
            if upgrade_at_activation {
                record(sandbox_id, activation, RuntimePlan::AsRecorded);
            }
            return Ok(ActivationRuntimePlan::NoWakeUpgrade);
        }
        let retirement_possible = activation == UpgradeActivation::Restore
            && (has_memory_retired_environment(&policy_record)
                || policy
                    .environments
                    .values()
                    .any(|state| *state == RuntimeEnvironmentState::Deprecated));
        if !upgrade_at_activation && !retirement_possible {
            return Ok(ActivationRuntimePlan::NoWakeUpgrade);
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
                upgrade_at_activation,
            );
        };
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
                if upgrade_at_activation {
                    record(sandbox_id, activation, RuntimePlan::AsRecorded);
                }
                return Ok(ActivationRuntimePlan::NoWakeUpgrade);
            }
            if !upgrade_at_activation
                && state != Some(&RuntimeEnvironmentState::Deprecated)
                && !policy_record.memory_retired_environments.contains(&bound)
            {
                return Ok(ActivationRuntimePlan::NoWakeUpgrade);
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
                upgrade_at_activation,
            );
        };
        let from_catalog = catalog
            .iter()
            .find(|environment| environment.reference == from);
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
                        upgrade_at_activation,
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
            plan => (policy_record, from, plan),
        };
        let memory_retired = activation == UpgradeActivation::Restore
            && policy_record.memory_retired_environments.contains(&from);
        if !upgrade_at_activation && !memory_retired {
            return Ok(ActivationRuntimePlan::NoWakeUpgrade);
        }
        if matches!(plan, RuntimePlan::ColdBootUpgrade(_))
            && activation == UpgradeActivation::Restore
            && recorded.local_artifact_id.is_none()
        {
            // A resume's Wake upgrade boots the node's copy of the checkpoint
            // only if the node can tell it's this one, by its local artifact.
            return finish_unattributed(sandbox_id, activation, &policy_record, false, true);
        }
        record(sandbox_id, activation, plan);
        match plan {
            RuntimePlan::AsRecorded | RuntimePlan::RestoreOnDefault(_) => {
                Ok(ActivationRuntimePlan::NoWakeUpgrade)
            }
            RuntimePlan::DropMemoryAndColdBoot(to_default) => {
                Ok(ActivationRuntimePlan::DropMemoryAndColdBoot(to_default))
            }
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
                Ok(ActivationRuntimePlan::WakeUpgrade(upgrade))
            }
            RuntimePlan::Stranded(to_default) => Err(stranded_error(sandbox_id, to_default)),
        }
    }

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
                Ok(UserRestoreObservation::InFlight { lease_remaining }) => {
                    last_lease_deadline = Some(Instant::now() + lease_remaining);
                    match tokio::time::timeout_at(
                        reserve_deadline,
                        self.store.fetch_restore_ownership_snapshot_view(sandbox_id),
                    )
                    .await
                    {
                        Ok(Ok(snap)) if snap.memory_dropped => {
                            return Err(super::store::memory_dropped_restore_pending());
                        }
                        Ok(Ok(snap)) => {
                            sealed_wait = snap.memory_drop_sealed;
                            last_lease_deadline = (snap.marker.is_none()
                                && snap.ownership_remaining_secs > 0.0)
                                .then(|| {
                                    Instant::now()
                                        + Duration::from_secs_f64(snap.ownership_remaining_secs)
                                });
                        }
                        Ok(Err(err @ SubstrateError::NotFound { .. })) => return Err(err),
                        Ok(Err(_)) | Err(_) => {}
                    }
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
        if let Ok(Ok(obs)) = tokio::time::timeout(
            FINAL_RESTORE_OBSERVATION_MAX_RESERVE,
            self.store.observe_user_restore(sandbox_id),
        )
        .await
        {
            match obs {
                UserRestoreObservation::MemoryDropped => {
                    return super::store::memory_dropped_restore_pending();
                }
                UserRestoreObservation::InFlight {
                    lease_remaining: remaining,
                } => lease_remaining = Some(remaining),
                _ => {}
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
        let should_release = !should_revert
            && (wait_budget_elapsed
                || super::execution::wake_failure_should_release_restore_lease(err, wake_dispatch));
        let Some(restore_claim) = restore_claim.filter(|_| should_revert || should_release) else {
            return;
        };
        let substrate = self.clone();
        let task = self.task_tracker.spawn(async move {
            run_bounded_cleanup(sandbox_id, async {
                if should_revert {
                    substrate
                        .revert_failed_restore_claim(sandbox_id, restore_claim, assigned_attempt)
                        .await;
                } else if let Some(token) = restore_claim.restore_lease_token() {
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
    upgrade_at_activation: bool,
) -> Result<ActivationRuntimePlan, SubstrateError> {
    if guard_unattributed_restore {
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
        return Err(unattributed_memory_retired_error(sandbox_id, policy_record));
    }
    if upgrade_at_activation {
        let _ = unattributed(sandbox_id, activation);
    }
    Ok(ActivationRuntimePlan::NoWakeUpgrade)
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
