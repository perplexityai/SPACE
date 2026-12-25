//! `SubstrateAdapter` implementation for `KubernetesSubstrate`.

use super::super::pod_ops::{MaterializeError, UpgradePod};
use super::*;
use pplx_space_node_model::NodePoolName;
use pplx_space_node_registration_store::lookup as node_lookup;
use pplx_space_substrate::runtime_upgrade::UpgradeActivation;

impl SubstrateAdapter for KubernetesSubstrate {
    fn managed_by(&self) -> &'static str {
        "k8s"
    }

    fn capabilities(&self) -> SubstrateCapabilities {
        SubstrateCapabilities::KUBERNETES
    }

    fn check_node_pool_placement(&self, _node_pool: &NodePoolName) -> Result<(), SubstrateError> {
        Ok(())
    }

    fn check_environment_memory_retirement(&self) -> Result<(), SubstrateError> {
        Ok(())
    }

    async fn create_execution<'a>(
        &'a self,
        request: CreateExecutionRequest<'a>,
    ) -> Result<CreateExecutionOutcome, SubstrateError> {
        self.execute_create_execution(request).await
    }

    async fn complete_activation_lease(
        &self,
        sandbox_id: SandboxId,
        completion: Option<pplx_space_substrate::ActivationLeaseCompletion>,
    ) {
        if let Some(completion) = completion {
            self.store
                .release_finished_activation_attempt_best_effort(
                    sandbox_id,
                    completion.generation,
                    completion.attempt_id,
                )
                .await;
        }
    }

    async fn delete_execution(&self, sandbox_id: SandboxId) -> Result<(), SubstrateError> {
        // Unfenced: a delete is the caller asking for the sandbox to be gone
        // whatever pod currently backs it, so there is no observed identity to
        // pin to and the teardown can only report `Retired`.
        self.teardown_execution(
            sandbox_id,
            ExecutionTeardown::Delete,
            &RetireFence::Unobserved,
        )
        .await
        .map(|_| ())
    }

    /// Answered entirely from the sandbox-pod reflector — the same cache every
    /// hot read uses — so a caller can snapshot a whole candidate batch for
    /// the cost of a map lookup each. A pod missing from the cache is omitted
    /// rather than fetched: the caller wanted a cheap observation, and a
    /// per-candidate apiserver GET is exactly what it was avoiding.
    async fn observe_pod_identities(
        &self,
        pod_names: &[PodName],
    ) -> std::collections::HashMap<PodName, ObservedPodIdentity> {
        pod_names
            .iter()
            .filter_map(|pod_name| {
                let pod = self.lookup_sandbox_pod(pod_name.as_str())?;
                let pod_uid = pod.uid().and_then(|uid| PodUid::parse(uid).ok())?;
                let resource_version = pod
                    .resource_version()
                    .and_then(|version| PodResourceVersion::parse(version).ok());
                Some((
                    pod_name.clone(),
                    ObservedPodIdentity {
                        pod_uid,
                        resource_version,
                    },
                ))
            })
            .collect()
    }

    async fn retire_execution(
        &self,
        request: RetireExecutionRequest,
    ) -> Result<RetireExecutionOutcome, SubstrateError> {
        self.teardown_execution_via(
            request.sandbox_id,
            ExecutionTeardown::Retire,
            &request.fence,
            request.stop_route,
        )
        .await
    }

    async fn retire_fence_mismatch(
        &self,
        sandbox_id: SandboxId,
        fence: &RetireFence,
    ) -> Result<Option<PodFenceMismatch>, SubstrateError> {
        match fence {
            // Nothing was observed, so there is nothing that could have
            // changed underneath the caller.
            RetireFence::Unobserved => Ok(None),
            RetireFence::NoExecution => Ok(self
                .store
                .active_execution_status(sandbox_id)
                .await?
                .map(|_| PodFenceMismatch::ExecutionMissing)),
            RetireFence::Pod(pod_fence) => {
                match self
                    .check_pod_fence(
                        sandbox_id,
                        pod_fence,
                        FenceReadFreshness::MustBeAuthoritative,
                    )
                    .await?
                {
                    // Nothing to refuse either way: the retire will hold, or
                    // it has already happened.
                    PodFenceCheck::Holds(_) | PodFenceCheck::AlreadyRetired => Ok(None),
                    PodFenceCheck::Mismatch(mismatch) => Ok(Some(mismatch)),
                }
            }
        }
    }

    async fn delete_observed_execution(
        &self,
        sandbox_id: SandboxId,
        target: &NodeApiTarget<'_>,
    ) -> Result<(), SubstrateError> {
        let sandbox_uuid = sandbox_id;
        let mut tx = self
            .store
            .pool()
            .begin()
            .await
            .db_context("failed to start pool slot delete transaction")?;
        let slot = match WarmPoolStore::lock_open_slot_for_delete_by_reserved_sandbox_id(
            &mut tx,
            sandbox_uuid,
        )
        .await
        .db_context("failed to lock observed pool slot for delete")?
        {
            OpenPoolSlotDeleteLock::Locked(slot) => slot,
            OpenPoolSlotDeleteLock::NotFound => {
                return pplx_space_substrate::delete_observed_execution_via_node_api(
                    self, sandbox_id, target,
                )
                .await;
            }
            OpenPoolSlotDeleteLock::NotOpen { state } => {
                return Err(SubstrateError::Conflict {
                    message: format!(
                        "observed Kubernetes pool slot is {state}; delete the adopted sandbox instead"
                    ),
                });
            }
            OpenPoolSlotDeleteLock::Busy => {
                return Err(SubstrateError::Conflict {
                    message: "observed Kubernetes pool slot is busy; retry delete".to_string(),
                });
            }
        };

        let pods: Api<Pod> = Api::namespaced(self.k8s.client.clone(), &slot.pod_namespace);
        if let Err(err) = pods.delete(&slot.pod_name, &DeleteParams::default()).await
            && !is_not_found_error(&err)
        {
            return Err(SubstrateError::Failed {
                message: format!("failed to delete observed pool slot pod: {err}"),
            });
        }

        // Classified even though the pod above is already gone: unlike create,
        // this path is idempotent under retry — the re-run's `pods.delete`
        // answers NotFound, which the guard above tolerates, and the row delete
        // converges to the same absent state. The lock and the commit around it
        // are already classified, so leaving this one statement out is the hole
        // that reports an abort here as permanent while its neighbours in the
        // same transaction report it as retryable.
        let deleted = WarmPoolStore::delete_locked_open_slot(&mut tx, slot.id)
            .await
            .db_context("failed to delete observed pool slot row")?;
        if !deleted {
            return Err(SubstrateError::Conflict {
                message: "observed Kubernetes pool slot changed before delete".to_string(),
            });
        }
        tx.commit()
            .await
            .db_context("failed to commit observed pool slot delete")?;

        tracing::info!(
            sandbox_id = %sandbox_id,
            pool_slot_id = %slot.id,
            pod_name = %slot.pod_name,
            pod_namespace = %slot.pod_namespace,
            "deleted observed Kubernetes pool slot"
        );

        Ok(())
    }

    async fn start_execution(
        &self,
        metric_identity: crate::metrics::sandbox::api::SandboxApiMetricIdentity,
        sandbox_id: SandboxId,
        options: ActivationOptions,
        charge: pplx_space_substrate::RecoveryCharge,
    ) -> Result<ExecutionActivation, SubstrateError> {
        if !options.blocking {
            return Err(SubstrateError::Conflict {
                message: "kubernetes substrate requires blocking=true for start".to_string(),
            });
        }
        let sandbox = self.store.require_sandbox(sandbox_id).await?;
        if !is_recoverable_live_lifecycle(&sandbox.lifecycle) {
            return Err(SubstrateError::Conflict {
                message: format!(
                    "sandbox cannot be started while lifecycle is {}",
                    sandbox.lifecycle
                ),
            });
        }
        // `start` on a `suspended`/`restoring` sandbox IS a restore: it loads a
        // snapshot and may leave live node work behind. Route it through the
        // shared wake/restore machinery (`wake_execution_inner` via
        // `wake_execution_with_metric_identity`) so it claims `suspended ->
        // restoring` + a restore lease, bounds the wait below the channel
        // timeout, and reverts/releases under the unifying invariant. Without
        // this, a timed-out start would leave the row `suspended` with a live
        // restore pod — swept by neither the orphaned-sandbox nor the
        // transient-lifecycle sweeper — stranding the pod and making retries see
        // a dormant sandbox. Non-restore starts (e.g. `stopped`) keep the inline
        // path below; they never claim `restoring`, so there's no orphan to
        // guard against.
        if matches!(
            normalize_lifecycle(&sandbox.lifecycle).as_str(),
            "suspended" | "restoring"
        ) {
            return self
                .wake_execution_with_metric_identity(
                    &sandbox,
                    options.ready_timeout,
                    metric_identity,
                    charge,
                )
                .await;
        }
        // A stopped sandbox boots under the environment it last ran under
        // unless the policy moves it, in which case its pod boots it through
        // the runtime upgrade (`pod_runtime_upgrade.rs`). Decided before
        // admission is charged or a pod exists, so a stranded sandbox costs
        // nothing and places nothing.
        let runtime_upgrade = if normalize_lifecycle(&sandbox.lifecycle) == "stopped" {
            self.activation_runtime_upgrade(sandbox_id, UpgradeActivation::Start, None, None)
                .await?
        } else {
            None
        };
        // The controller may have deferred admission from a stale restore-
        // shaped snapshot. If the refreshed row now takes the cold-start path,
        // spend that deferred charge before creating an execution, after the
        // live cap's pre-check: `ensure_pod_exists` checks the cap again
        // where it creates the pod.
        self.precheck_live_cap_before_cold_charge(&charge, &sandbox)
            .await?;
        charge.charge_cold_activation().await?;
        // Only non-restore lifecycles (`stopped`, etc.) reach here — the
        // `suspended`/`restoring` cases delegated to the restore machinery
        // above — so this resolves to `None` (no snapshot to restore from).
        let restore_plan = if matches!(
            normalize_lifecycle(&sandbox.lifecycle).as_str(),
            "suspended" | "restoring"
        ) {
            Some(
                self.suspend_restore_plan(&sandbox, RestoreSnapshotChoice::SourceNodeOrFresh)
                    .await?,
            )
        } else {
            None
        };
        // Bound the entire blocking start phase — pod (re)creation, the
        // blocking `wake_sandbox` RPC, and command-ready polling — below the
        // node-RPC channel timeout, exactly like `wake_execution_inner`.
        // Without this the blocking wake (governed only by the 120s endpoint
        // timeout) could ride up to the channel cut and surface as the opaque
        // `Cancelled` cliff this change exists to prevent; the clamp makes a
        // slow start return a structured, retryable `Timeout` instead.
        // The command-ready poll clamps to `phase_deadline` so its
        // phase-tagged timeout fires before this budget's generic one; the
        // backstop sits one phase margin above the caller's requested wait
        // (capped at `CREATE_READY_BUDGET`), so the caller's effective
        // readiness wait is never shortened by the margin.
        let (wait_budget, phase_deadline) = self.budgets.ready_wait_bounds(options.ready_timeout);
        let requested_attempt_id = pplx_space_sandbox_model::SandboxActivationAttemptId::new();
        let activation_assignment = ActivationAttemptAssignment::new(
            requested_attempt_id,
            SandboxTransitionTargetState::Started,
            charge.attribution().key().clone(),
        );
        let wait = async {
            // Boxed: `ensure_pod_exists` is a large future, and inlining it in
            // this async block overflows the test thread's stack.
            let (activation_attempt_id, joined_attempt_id) = match Box::pin(
                self.ensure_pod_exists(
                    &sandbox,
                    None,
                    restore_plan
                        .as_ref()
                        .and_then(|plan| plan.source_node_name.as_deref()),
                    restore_plan
                        .as_ref()
                        .and_then(|plan| plan.storage_uri.as_deref()),
                    PodMaterializationOwnership::new(
                        None,
                        // Non-restore start path holds no restore lease.
                        None,
                        Some(activation_assignment.clone()),
                    )
                    .with_charge(&charge)
                    .upgrading_runtime(runtime_upgrade.clone()),
                ),
            )
            .await
            {
                Ok(()) => (activation_assignment.assigned_or_requested(), None),
                Err(MaterializeError {
                    error:
                        SubstrateError::ActivationInFlight {
                            same_target: true,
                            owner_attempt_id,
                            ..
                        },
                    ..
                }) => (requested_attempt_id, Some(owner_attempt_id)),
                Err(MaterializeError { error, upgrade_pod }) => {
                    // Materialization can acquire ownership before placement
                    // is available. No Wake was dispatched, so a retry must
                    // re-enter recovery instead of joining this abandoned lease.
                    // Unless a pod carrying the upgrade may exist: its shim
                    // may be running it, so the attempt keeps the execution
                    // until its lease ends, as for an unsettled upgrade.
                    if upgrade_pod == UpgradePod::Absent
                        && let Some((attempt_id, generation)) = activation_assignment.assigned()
                    {
                        self.store
                            .give_up_activation_attempt_best_effort(
                                sandbox_id, generation, attempt_id,
                            )
                            .await;
                    }
                    return Err(error);
                }
            };
            let restore_storage_uri = restore_plan
                .as_ref()
                .and_then(|plan| plan.storage_uri.as_deref());
            let fence = self
                .reconcile_and_settle_started_activation(
                    sandbox_id,
                    activation_attempt_id,
                    joined_attempt_id,
                    Some(runtime_upgrade),
                    restore_storage_uri,
                    phase_deadline,
                )
                .await?;
            let fence_ownership = fence.ownership();
            let owned_attempt = fence
                .owned_attempt_id()
                .map(|attempt_id| (attempt_id, fence.execution.generation));
            let active_execution = fence.execution;
            let wake_action = activation_wake_action(
                &active_execution,
                fence_ownership,
                SandboxLifecycle::Started,
            )?;
            SandboxEvent::new(
                sandbox_id,
                SandboxEventType::ExecutionEnsured,
                SandboxEventSource::Substrate,
            )
            .emit_with(sandbox_template_event_details(
                &sandbox,
                restore_storage_uri,
                SandboxEventDetails::default()
                    .operation("start")
                    .lifecycle_state(sandbox.lifecycle.as_str())
                    .bool_field(
                        SandboxEventBoolField::RestoreStorageUriPresent,
                        restore_storage_uri.is_some(),
                    ),
            ));
            let emit_wake_requested = || {
                SandboxEvent::new(
                    sandbox_id,
                    SandboxEventType::WakeRequested,
                    SandboxEventSource::Substrate,
                )
                .emit_with(sandbox_template_event_details(
                    &sandbox,
                    restore_storage_uri,
                    SandboxEventDetails::default()
                        .operation("start")
                        .bool_field(SandboxEventBoolField::HasNetnsPath, false)
                        .bool_field(
                            SandboxEventBoolField::RestoreStorageUriPresent,
                            restore_storage_uri.is_some(),
                        ),
                ));
            };
            let wake_result = self
                .execute_activation_wake_action(
                    sandbox_id,
                    wake_action,
                    phase_deadline,
                    // A pool adoption holds no restore lease.
                    None,
                    |route_identity, activation_policy| {
                        pplx_space_sbx_mgr_client::proto::WakeRequest {
                            implicit_wake_source: 0,
                            sandbox_id: sandbox_id.to_string(),
                            blocking: true,
                            start_context: Some(
                                pplx_space_sbx_mgr_client::proto::WakeStartContext {
                                    memory_declared: false,
                                    activation_auto_lifecycle: Some(activation_policy),
                                    expected_execution_generation: route_identity
                                        .execution_generation,
                                    operation_activation_attempt_id: active_execution
                                        .activation_attempt_id
                                        .map(|id| id.to_string()),
                                    vcpu: sandbox_vcpu_option(&sandbox),
                                    memory_mib: sandbox_memory_mib_option(&sandbox),
                                    netns_path: None,
                                    suspend_restore_storage_uri: restore_plan
                                        .as_ref()
                                        .and_then(|plan| plan.storage_uri.clone()),
                                    suspend_restore_source_node: restore_plan
                                        .as_ref()
                                        .and_then(|plan| plan.source_node_name.clone()),
                                    expected_local_artifact_id: None,
                                    route_identity: Some(wake_request_route_identity(
                                        route_identity,
                                    )),
                                },
                            ),
                            target_state: 0,
                            // Kubernetes boots the upgrade in the pod's shim, which already
                            // ran it; this Wake carries none.
                            runtime_upgrade: None,
                        }
                    },
                    emit_wake_requested,
                )
                .await;
            let (wake_outcome, route_identity) = match wake_result {
                Ok(outcome) => outcome,
                Err(failure) => {
                    if failure.operation_release_is_safe()
                        && let Some((attempt_id, generation)) = owned_attempt
                    {
                        self.store
                            .give_up_activation_attempt_best_effort(
                                sandbox_id, generation, attempt_id,
                            )
                            .await;
                    }
                    let dispatched = failure.was_dispatched();
                    let error = failure.into_error();
                    if dispatched {
                        SandboxEvent::new(
                            sandbox_id,
                            SandboxEventType::WakeFailed,
                            SandboxEventSource::Substrate,
                        )
                        .emit_with(sandbox_template_event_details(
                            &sandbox,
                            restore_storage_uri,
                            SandboxEventDetails::default()
                                .operation("start")
                                .error(error.to_string()),
                        ));
                    }
                    return Err(error);
                }
            };
            let emit_wake_completed = |readiness| {
                let details = SandboxEventDetails::default().operation("start");
                SandboxEvent::new(
                    sandbox_id,
                    SandboxEventType::WakeCompleted,
                    SandboxEventSource::Substrate,
                )
                .emit_with(sandbox_template_event_details(
                    &sandbox,
                    restore_storage_uri,
                    wake_outcome.record(details, readiness),
                ));
            };
            if wake_outcome.dispatch.was_dispatched() && wake_outcome.landed {
                emit_wake_completed(None);
            }
            let (binding, ready_shape) = self
                .poll_until_command_ready(
                    sandbox_id,
                    metric_identity,
                    options
                        .ready_timeout
                        .min(remaining_ready_window(phase_deadline)),
                    match route_identity.as_ref() {
                        Some(route_identity) => CommandReadyPod::SelectedRoute {
                            route_identity,
                            pod_ip: wake_outcome.pod_ip,
                        },
                        None => CommandReadyPod::ResolveLegacy,
                    },
                    None,
                )
                .await?;

            if wake_outcome.dispatch.was_dispatched() && !wake_outcome.landed {
                emit_wake_completed(ready_shape);
            }

            Ok((
                binding,
                owned_attempt,
                ready_shape.or(wake_outcome.applied_shape()),
            ))
        };
        let result = match tokio::time::timeout(wait_budget, wait).await {
            Ok(inner) => inner,
            Err(_elapsed) => Err(SubstrateError::Timeout {
                message: format!(
                    "sandbox start did not reach readiness within {}s; the node is still \
                     starting — retry the same sandbox to converge",
                    wait_budget.as_secs()
                ),
                phase: None,
            }),
        };
        if let Ok((_, Some((activation_attempt_id, generation)), _)) = &result {
            self.store
                .release_activation_attempt_best_effort(
                    sandbox_id,
                    *generation,
                    *activation_attempt_id,
                )
                .await;
        }
        result.map(|(binding, owned_attempt, shape)| {
            let mut activation = ExecutionActivation::owned(binding).with_effective_shape(shape);
            activation.lease_completion = owned_attempt.map(|(attempt_id, generation)| {
                pplx_space_substrate::ActivationLeaseCompletion {
                    generation,
                    attempt_id,
                }
            });
            activation
        })
    }

    async fn upgrade_stopped_runtime(
        &self,
        sandbox_id: SandboxId,
        timeout: Duration,
    ) -> Result<pplx_space_substrate::runtime_upgrade::StoppedRuntimeUpgrade, SubstrateError> {
        self.upgrade_stopped_runtime_on_kubernetes(sandbox_id, timeout)
            .await
    }

    async fn restore_execution(
        &self,
        metric_identity: crate::metrics::sandbox::api::SandboxApiMetricIdentity,
        sandbox_id: SandboxId,
        options: ActivationOptions,
        charge: pplx_space_substrate::RecoveryCharge,
    ) -> Result<pplx_space_substrate::RestoreExecutionOutcome, SubstrateError> {
        // User-API restore is always to `Started` — the HTTP wake/restore
        // contract returns a running sandbox. Only the drain pipeline's
        // `restore_evacuated_execution` opts into `Paused`.
        self.restore_execution_inner(
            metric_identity,
            sandbox_id,
            options,
            RestoreIntent::user(
                charge,
                WakeTarget::Explicit(pplx_space_sandbox_model::SandboxLifecycle::Started),
            ),
        )
        .await
    }

    async fn ensure_routable_execution(
        &self,
        sandbox_id: SandboxId,
        budget: Duration,
    ) -> Result<ExecutionRoutabilityCheck, SubstrateError> {
        Ok(
            match self.hydrate_restored_execution(sandbox_id, budget).await? {
                ExecutionHydrationOutcome::Hydrated => ExecutionRoutabilityCheck::Hydrated,
                ExecutionHydrationOutcome::AlreadyRoutable => {
                    ExecutionRoutabilityCheck::AlreadyRoutable
                }
                ExecutionHydrationOutcome::NotRoutable => ExecutionRoutabilityCheck::NotRoutable,
            },
        )
    }

    async fn suspend_execution(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<Option<PublishedLocalArtifact>, SubstrateError> {
        self.suspend_execution_tracked(sandbox_id).await
    }

    async fn wake_execution(
        &self,
        metric_identity: crate::metrics::sandbox::api::SandboxApiMetricIdentity,
        sandbox: &Sandbox,
        timeout: Duration,
        wake_activity: Option<ExecutionActivityKind>,
        charge: pplx_space_substrate::RecoveryCharge,
    ) -> Result<ExecutionActivation, SubstrateError> {
        self.wake_execution_with_metric_identity_and_activity(
            sandbox,
            timeout,
            metric_identity,
            charge,
            wake_activity,
        )
        .await
    }

    async fn runtime_client(
        &self,
        sandbox_id: SandboxId,
        charge: pplx_space_substrate::RecoveryCharge,
    ) -> Result<RuntimeClient, ControllerError> {
        let sandbox_before_resolution = self
            .store
            .require_sandbox(sandbox_id)
            .await
            .map_err(ControllerError::from)?;
        if let Some(pod) = self
            .resolve_pod_instance(sandbox_id)
            .await
            .map_err(ControllerError::from)?
        {
            if pod.sandbox_restoring {
                return self
                    .join_restore_before_dial(
                        sandbox_id,
                        crate::metrics::sandbox::api::SandboxApiMetricIdentity::native(
                            "runtime_client",
                        ),
                        Duration::from_secs(120),
                        charge,
                    )
                    .await;
            }
            if !pod.unsettled_stopped_upgrade
                && let Ok(client) = self.access_kept_worker_client(sandbox_id, &pod).await
            {
                return Ok(client);
            }
        }

        let sandbox = self
            .store
            .require_sandbox(sandbox_id)
            .await
            .map_err(ControllerError::from)?;
        if is_restoring_lifecycle(&sandbox.lifecycle) {
            return self
                .join_restore_before_dial(
                    sandbox_id,
                    crate::metrics::sandbox::api::SandboxApiMetricIdentity::native(
                        "runtime_client",
                    ),
                    Duration::from_secs(120),
                    charge,
                )
                .await;
        }
        if normalize_lifecycle(&sandbox_before_resolution.lifecycle) == "suspending"
            && is_suspended_lifecycle(&sandbox.lifecycle)
        {
            return self
                .wake_and_dial_once_started(
                    &sandbox,
                    Duration::from_secs(120),
                    crate::metrics::sandbox::api::SandboxApiMetricIdentity::native(
                        "runtime_client",
                    ),
                    charge,
                )
                .await;
        }
        if is_wake_recovery_lifecycle(&sandbox.lifecycle)
            && !is_dormant_lifecycle(&sandbox.lifecycle)
        {
            let binding = self
                .ensure_execution_ready_for_access(
                    &sandbox,
                    crate::metrics::sandbox::api::SandboxApiMetricIdentity::native(
                        "runtime_client",
                    ),
                    Duration::from_secs(120),
                    charge,
                )
                .await?;
            return Ok(connect_worker(binding.runtime_endpoint).await?);
        }

        Err(ControllerError::service_unavailable(
            "sandbox is not assigned to a node-api",
        ))
    }

    async fn reachable_runtime_client(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<Option<RuntimeClient>, ControllerError> {
        let Some(pod) = self
            .resolve_pod_instance(sandbox_id)
            .await
            .map_err(ControllerError::from)?
        else {
            return Ok(None);
        };
        if pod.sandbox_restoring || pod.unsettled_stopped_upgrade {
            // Never dial a restoring pod (see `join_restore_before_dial`) or a
            // stopped sandbox's unsettled runtime-upgrade pod. This path
            // neither recovers nor waits: its callers are best-effort or turn
            // "unreachable" into a retryable 503.
            return Ok(None);
        }

        match self.access_kept_worker_client(sandbox_id, &pod).await {
            Ok(client) => Ok(Some(client)),
            Err(_) => Ok(None),
        }
    }

    async fn kill_client(
        &self,
        sandbox_id: SandboxId,
        _charge: pplx_space_substrate::RecoveryCharge,
    ) -> Result<Option<RuntimeClient>, ControllerError> {
        // The read-only lookup first: it changes no pod and no row.
        match self.probe_runtime_client(sandbox_id).await {
            Ok(Some(client)) => return Ok(Some(client)),
            Ok(None) => {}
            Err(error) => tracing::warn!(%sandbox_id, %error, "a kill could not look up a worker"),
        }
        match self.read_launch_for_kill(sandbox_id).await? {
            super::kill::LaunchPod::Gone => Ok(None),
            // The row may only lack the pod's address, which this path records.
            super::kill::LaunchPod::Ready => {
                match self.reachable_runtime_client(sandbox_id).await {
                    Ok(Some(client)) => Ok(Some(client)),
                    Ok(None) => Err(super::kill::kill_not_finished("the runtime is still there")),
                    Err(error) => {
                        tracing::warn!(%sandbox_id, %error, "a kill could not reach a ready pod");
                        Err(super::kill::kill_not_finished("the runtime is still there"))
                    }
                }
            }
        }
    }

    async fn probe_runtime_client(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<Option<RuntimeClient>, ControllerError> {
        let Some(pod_ip) = self
            .resolve_reachable_pod_ip(sandbox_id)
            .await
            .map_err(ControllerError::from)?
        else {
            return Ok(None);
        };

        match self.worker_client_for_pod_ip(pod_ip).await {
            Ok(client) => Ok(Some(client)),
            Err(_) => Ok(None),
        }
    }

    async fn access_runtime_client(
        &self,
        metric_identity: crate::metrics::sandbox::api::SandboxApiMetricIdentity,
        sandbox: &Sandbox,
        activity: ExecutionActivityKind,
        timeout: Duration,
        charge: pplx_space_substrate::RecoveryCharge,
    ) -> Result<RuntimeClient, ControllerError> {
        if is_suspended_lifecycle(&sandbox.lifecycle) {
            Self::should_allow_access_recovery(sandbox, activity)?;
            return self
                .wake_and_dial_once_started(
                    sandbox,
                    timeout,
                    metric_identity,
                    // The access entrypoint already charged it.
                    charge.after_charge(),
                )
                .await;
        }

        if let Some(pod) = self
            .resolve_pod_instance(sandbox.id)
            .await
            .map_err(ControllerError::from)?
        {
            if pod.sandbox_restoring {
                return self
                    .join_restore_before_dial(sandbox.id, metric_identity, timeout, charge)
                    .await;
            }
            if !pod.unsettled_stopped_upgrade {
                let pod_ip = pod.ip;
                // A preserved slow create was reported `started` before its guest
                // command API was confirmed ready. Force a (bounded) command-ready
                // confirmation on first access so a data-plane op can't reach a
                // not-yet-ready guest, then clear the marker so subsequent accesses
                // take the plain fast path. On timeout the `SubstrateError::Timeout`
                // surfaces as the SDK-recoverable `sandbox_timeout`. Normal
                // (non-pending) sandboxes skip this entirely — no added latency.
                if sandbox.command_ready_pending {
                    let sandbox_id = sandbox.id;
                    self.poll_until_command_ready(
                        sandbox_id,
                        metric_identity,
                        timeout,
                        CommandReadyPod::PreResolved(pod_ip, None),
                        None,
                    )
                    .await
                    .map_err(ControllerError::from)?;
                    // Clearing the marker is the access side of a CAS against the
                    // command-ready reaper: if it didn't claim the row, the reaper
                    // may have flipped the sandbox to `failed` and started tearing
                    // the pod down between our readiness probe and here. Re-read the
                    // lifecycle; if it's no longer `started`, don't hand back a
                    // client to a doomed pod — surface a retryable error instead. A
                    // `false` with the row still `started` is a benign concurrent
                    // clear, so we proceed.
                    let claimed = self
                        .store
                        .clear_command_ready_pending(sandbox.id)
                        .await
                        .map_err(ControllerError::from)?;
                    if !claimed {
                        let current = self
                            .store
                            .require_sandbox(sandbox_id)
                            .await
                            .map_err(ControllerError::from)?;
                        if normalize_lifecycle(&current.lifecycle) != "started" {
                            return Err(ControllerError::from(SubstrateError::Conflict {
                                message: format!(
                                    "sandbox was concurrently reaped while never command-ready \
                                     (now {}); create a new sandbox",
                                    current.lifecycle
                                ),
                            }));
                        }
                    }
                }
                if let Ok(client) = self.access_kept_worker_client(sandbox.id, &pod).await {
                    return Ok(client);
                }
            }
        }

        let entrypoint_charged = matches!(
            normalize_lifecycle(&sandbox.lifecycle).as_str(),
            "created" | "stopped"
        );
        let sandbox = self
            .store
            .require_sandbox(sandbox.id)
            .await
            .map_err(ControllerError::from)?;
        Self::should_allow_access_recovery(&sandbox, activity)?;
        if is_suspended_lifecycle(&sandbox.lifecycle) {
            let charge = if entrypoint_charged {
                charge.after_charge()
            } else {
                charge
            };
            return self
                .wake_and_dial_once_started(&sandbox, timeout, metric_identity, charge)
                .await;
        }
        if is_restoring_lifecycle(&sandbox.lifecycle) {
            return self
                .join_restore_before_dial(sandbox.id, metric_identity, timeout, charge)
                .await;
        }
        let binding = self
            .ensure_execution_ready_for_access(&sandbox, metric_identity, timeout, charge)
            .await?;
        Ok(connect_worker(binding.runtime_endpoint).await?)
    }

    async fn builder_client(&self) -> Result<BuilderClient, ControllerError> {
        self.builder_node_client().await
    }

    async fn builder_client_for_node(
        &self,
        node_id: NodeId,
    ) -> Result<BuilderClient, ControllerError> {
        let node_name = node_lookup::builder_k8s_node_name(self.store.pool(), node_id)
            .await
            .map_err(|error| {
                db_contention_error(&format!("failed to load builder node {node_id}"), &error)
            })?
            .ok_or_else(|| {
                ControllerError::service_unavailable(format!(
                    "builder node {node_id} is not registered"
                ))
            })?;
        let target = NodeApiTarget {
            managed_by: SpaceNodeManagedBy::Kubernetes,
            role: SpaceNodeRole::Builder,
            direct_endpoint: None,
            substrate_node_id: Some(&node_name),
        };
        let address = self
            .resolve_node_api_endpoint(&target)
            .await
            .map_err(ControllerError::from)?;
        self.builder_node_client_at(&address).await
    }

    fn pool_eligible_for_request(
        &self,
        boot_mode: CreateBootMode,
        backend: &str,
        wait_until_ready: bool,
        disk_mib: Option<u32>,
        file_changes_enabled: bool,
        implicit_wake_enabled: bool,
    ) -> bool {
        pool::pool_eligible_for_request(
            boot_mode,
            backend,
            wait_until_ready,
            disk_mib,
            file_changes_enabled,
            implicit_wake_enabled,
        )
    }

    fn pool_supports_request_env(&self) -> bool {
        true
    }

    async fn claim_pooled_execution(
        &self,
        request: &PooledExecutionClaimRequest<'_>,
    ) -> Result<PooledExecutionClaimAttempt, ControllerError> {
        self.execute_claim_pooled_execution(request).await
    }

    async fn lookup_admitted_pooled_execution(
        &self,
        request: &PooledExecutionClaimRequest<'_>,
        admitted: AdmittedPoolClaim,
        sandbox_id: SandboxId,
    ) -> Result<AdmittedPoolClaimLookup, ControllerError> {
        self.execute_lookup_admitted_pooled_execution(request, admitted, sandbox_id)
            .await
    }

    async fn skip_admitted_pool_generation(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<(), ControllerError> {
        self.execute_skip_admitted_pool_generation(sandbox_id).await
    }

    async fn admitted_pool_cleanup_pending(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<bool, ControllerError> {
        self.execute_admitted_pool_cleanup_pending(sandbox_id).await
    }

    async fn claim_admission_pool_slot(
        &self,
        tx: &mut pplx_space_postgres_pool::Tx<'_>,
        template_release_id: Uuid,
    ) -> Result<Option<AdmissionPoolClaim>, ControllerError> {
        self.execute_claim_admission_pool_slot(tx, template_release_id)
            .await
    }

    async fn persist_pooled_execution_claim<C>(
        &self,
        tx: &mut C,
        request: &PooledExecutionClaimRequest<'_>,
        claim: &PooledExecutionClaim,
    ) -> Result<(), ControllerError>
    where
        for<'a> &'a mut C: pplx_space_postgres_pool::Executor<'a>,
    {
        self.execute_persist_pooled_execution_claim(tx, request, claim)
            .await
    }

    async fn rollback_pooled_execution_claim(
        &self,
        claim: &PooledExecutionClaim,
    ) -> Result<(), ControllerError> {
        self.execute_rollback_pooled_execution_claim(claim).await
    }

    async fn label_adopted_execution(
        &self,
        claim: &PooledExecutionClaim,
        client_id: Option<&pplx_space_accounts::ClientId>,
        on_transient: pplx_space_substrate::AdoptionLabelTransient,
    ) -> Result<pplx_space_substrate::AdoptionLabelOutcome, ControllerError> {
        self.execute_label_adopted_execution(claim, client_id, on_transient)
            .await
    }

    async fn cleanup_failed_pooled_prepare(
        &self,
        claim: &PooledExecutionClaim,
    ) -> Result<PooledPrepareFailureCleanup, ControllerError> {
        self.execute_cleanup_failed_pooled_prepare(claim).await
    }

    async fn prepare_pooled_execution(
        &self,
        metric_identity: crate::metrics::sandbox::api::SandboxApiMetricIdentity,
        request: &PooledExecutionClaimRequest<'_>,
        claim: &PooledExecutionClaim,
        policy: &AutoLifecyclePolicy,
        wait_until_ready: bool,
        timeout: Duration,
    ) -> Result<Option<pplx_space_substrate::AppliedSandboxResources>, ControllerError> {
        self.execute_prepare_pooled_execution(
            metric_identity,
            request,
            claim,
            policy,
            wait_until_ready,
            timeout,
        )
        .await
    }

    async fn list_pool_configs(&self) -> Result<Vec<ClusterPoolConfigResponse>, ControllerError> {
        pool::list_pool_configs(&self.store).await
    }

    async fn upsert_pool_config(
        &self,
        request: ClusterPoolConfigRequest,
    ) -> Result<ClusterPoolConfigResponse, ControllerError> {
        pool::upsert_pool_config(&self.store, request, self.boots_template_twins()).await
    }

    async fn disable_pool_config(
        &self,
        id: Uuid,
        scope: PoolConfigDisableScope,
    ) -> Result<ClusterPoolConfigResponse, ControllerError> {
        pool::disable_pool_config(&self.store, id, scope).await
    }

    async fn resolve_node_api_endpoint(
        &self,
        target: &NodeApiTarget<'_>,
    ) -> Result<String, SubstrateError> {
        let started_at = Instant::now();
        loop {
            match self.try_resolve_node_api_endpoint(target) {
                Ok(endpoint) => return Ok(endpoint),
                Err(err)
                    if matches!(err, SubstrateError::Unavailable { .. })
                        && started_at.elapsed() < NODE_API_ENDPOINT_RESOLVE_TIMEOUT =>
                {
                    sleep(NODE_API_ENDPOINT_RESOLVE_RETRY_INTERVAL).await;
                }
                Err(err) => return Err(err),
            }
        }
    }

    async fn select_ready_worker_node_api_target(
        &self,
    ) -> Result<OwnedNodeApiTarget, SubstrateError> {
        let candidates = self
            .list_inventory_nodes(Some(SpaceNodeRole::Worker.as_str()))
            .await?
            .unwrap_or_default()
            .into_iter()
            .filter(|node| {
                node.state
                    .as_deref()
                    .and_then(|state| state.parse::<NodeLifecycleState>().ok())
                    == Some(NodeLifecycleState::Ready)
            })
            .collect::<Vec<_>>();
        if candidates.is_empty() {
            return Err(SubstrateError::Unavailable {
                message: "no ready Kubernetes worker node-api pods".to_string(),
            });
        }
        let index = rand::rng().random_range(0..candidates.len());
        let candidate = candidates
            .get(index)
            .ok_or_else(|| SubstrateError::Failed {
                message: "ready Kubernetes worker selection produced an invalid index".to_string(),
            })?;
        Ok(OwnedNodeApiTarget {
            managed_by: candidate.managed_by,
            role: candidate.role,
            direct_endpoint: candidate.address.as_ref().map(ToString::to_string),
            substrate_node_id: candidate
                .substrate_node_id
                .clone()
                .or_else(|| candidate.name.clone()),
        })
    }

    async fn list_inventory_nodes(
        &self,
        role_filter: Option<&str>,
    ) -> Result<Option<Vec<NodeInventoryEntry>>, SubstrateError> {
        let pods = self.k8s.caches.node_api_pods.state();
        let mut candidates = Vec::with_capacity(pods.len());
        for pod in pods {
            let Some(app_name) = caches::pod_app_name(&pod) else {
                continue;
            };
            let Some(role) = caches::role_from_app_name(app_name) else {
                continue;
            };
            let role = SpaceNodeRole::parse(role).map_err(|err| SubstrateError::Failed {
                message: format!("node-api pod advertised invalid role {role:?}: {err}"),
            })?;
            if let Some(filter) = role_filter
                && filter != role.as_str()
            {
                continue;
            }
            let Some(node_name) = pod.spec.as_ref().and_then(|s| s.node_name.as_deref()) else {
                continue;
            };
            let Some(k8s_node) = self.k8s.caches.node_by_name(node_name) else {
                // Node hasn't been seen by the Node reflector yet; skip
                // rather than fabricate an ID. Will appear once the watch
                // catches up.
                continue;
            };
            let Some(uid_str) = k8s_node.metadata.uid.as_deref() else {
                continue;
            };
            let id = space_k8s_node_id(node_name, role.as_str());
            let Some(raw_address) = k8s_node_internal_ip(&k8s_node) else {
                tracing::warn!(
                    k8s_node_name = %node_name,
                    role = %role,
                    "skipping Kubernetes node inventory row without InternalIP"
                );
                continue;
            };
            let address = match raw_address.parse::<NodeAddress>() {
                Ok(address) => address,
                Err(err) => {
                    tracing::warn!(
                        k8s_node_name = %node_name,
                        role = %role,
                        raw_address = %raw_address,
                        %err,
                        "skipping Kubernetes node inventory row with invalid InternalIP"
                    );
                    continue;
                }
            };
            // The inventory listing derives state from node-api *pod*
            // readiness, which lags Kubernetes Node readiness during a
            // node-api rollout. It is not the lifecycle owner, so it persists
            // with `InsertOnly` — it seeds the state of a brand-new node row
            // but must never overwrite a live node's `kube_node_sync`-owned
            // state, or an unready pod on a Ready node would oscillate it back
            // to `registered`. The returned entry still reports the observed
            // pod-readiness state.
            let observed_state = NodeLifecycleState::from_ready(caches::pod_is_ready(&pod));
            let instance_id = k8s_node_instance_id(&k8s_node);
            match self
                .store
                .persist_k8s_node_inventory(K8sNodeRoleUpsert {
                    node_name,
                    node_uid: uid_str,
                    node_id: id,
                    role,
                    address: Some(raw_address.as_str()),
                    state: NodeStateWrite::InsertOnly(observed_state),
                    instance_id: instance_id.as_ref(),
                })
                .await
            {
                Ok(_) => {}
                Err(SubstrateError::NodeTombstoned { message }) => {
                    tracing::info!(
                        k8s_node_name = %node_name,
                        role = %role,
                        reason = %message,
                        "skipping tombstoned kube node from inventory listing"
                    );
                    continue;
                }
                Err(err) => return Err(err),
            }
            let created_at = pod
                .metadata
                .creation_timestamp
                .as_ref()
                .and_then(|t| OffsetDateTime::from_unix_timestamp_nanos(t.0.as_nanosecond()).ok())
                .unwrap_or_else(OffsetDateTime::now_utc);
            candidates.push(NodeInventoryEntry {
                id,
                name: Some(node_name.to_string()),
                address: Some(address),
                role,
                managed_by: SpaceNodeManagedBy::Kubernetes,
                state: Some(observed_state.as_str().to_string()),
                last_heartbeat: None,
                created_at,
                substrate_node_id: Some(node_name.to_string()),
            });
        }
        Ok(Some(dedupe_inventory_entries(candidates)))
    }

    async fn observe_or_fence_runtime_upgrade(
        &self,
        _request: pplx_space_substrate::ObserveRuntimeUpgradeRequest,
    ) -> Result<pplx_space_substrate::WorkerRuntimeUpgradeObservation, SubstrateError> {
        let msg =
            "runtime-upgrade worker observation/fencing not yet wired on kubernetes substrate";
        Err(SubstrateError::Unsupported {
            message: msg.into(),
        })
    }
}
