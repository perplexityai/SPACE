//! Cold/restore `create_execution` orchestration for `KubernetesSubstrate`.

use super::*;
use crate::pod_policy_ref::{PodBuildIdentity, PodNetworkPolicy, PodNetworkPolicyInputs};

#[derive(Clone, Copy, Debug)]
pub(crate) struct KueueTimeoutCleanupTarget<'a> {
    pub(crate) sandbox_id: SandboxId,
    pub(crate) pod_name: &'a str,
    pub(crate) generation: i64,
    pub(crate) activation_attempt_id: pplx_space_sandbox_model::SandboxActivationAttemptId,
    pub(crate) execution_updated_at: time::OffsetDateTime,
}

#[derive(Debug)]
pub(crate) enum KueueTimeoutResolution {
    /// The UID+`resourceVersion`-fenced delete returned 409/412
    /// `PreconditionFailed` because Kueue admitted or mutated the pod. The
    /// execution remains active so the create resumes readiness within its
    /// remaining budget while suppressing the stale `resourceVersion`.
    PreconditionConflict,
    /// The fenced delete failed with a transient error (e.g. HTTP 503). The
    /// execution remains active without suppressing `resourceVersion` so the
    /// caller can retry the fenced delete with backoff within its remaining
    /// budget.
    TransientDeleteFailure,
    /// Checking store cleanup authorization before issuing DELETE failed
    /// transiently. No delete was issued; the caller can retry with backoff
    /// within its remaining budget or resume waiting for readiness without
    /// treating the pod as having an unconfirmed delete.
    TransientAuthCheckFailure,
    /// Timeout cleanup completed with a terminal create error.
    Finished(SubstrateError),
}

const MAX_TRANSIENT_KUEUE_DELETE_RETRIES: u32 = 3;
const TRANSIENT_KUEUE_DELETE_BASE_BACKOFF: Duration = Duration::from_millis(100);
const TRANSIENT_KUEUE_DELETE_MAX_BACKOFF: Duration = Duration::from_secs(1);
/// Time reserved at the tail of `kueue_cleanup` for the final authoritative
/// absence GET (`K8S_BLOCKING_DELETE_FALLBACK_GET_TIMEOUT`, 2 s) plus a 1 s
/// allowance for `forget_created_pod_tracking` store retirement so a slow final
/// GET still finishes before the outer `kueue_cleanup` deadline.
const KUEUE_CLEANUP_FINALIZE_RESERVE: Duration = Duration::from_secs(3);

impl KubernetesSubstrate {
    pub(super) async fn execute_create_execution<'a>(
        &'a self,
        request: CreateExecutionRequest<'a>,
    ) -> Result<CreateExecutionOutcome, SubstrateError> {
        let gpu_requested = request
            .gpu
            .is_some_and(pplx_space_substrate::GpuExecutionSpec::is_enabled);
        let result = self.execute_create_execution_inner(request).await;
        if gpu_requested {
            let outcome = match &result {
                Ok(_) => crate::metrics::gpu::GpuAdmissionOutcome::Admitted,
                Err(SubstrateError::Unavailable { .. }) => {
                    crate::metrics::gpu::GpuAdmissionOutcome::CapacityUnavailable
                }
                Err(_) => crate::metrics::gpu::GpuAdmissionOutcome::Error,
            };
            crate::metrics::gpu::admission(outcome);
        }
        result
    }

    /// The environment a cold create's Pod boots: the fork source's disk
    /// artifact's, or else the requested template build's.
    async fn cold_pod_environment(
        &self,
        request: &CreateExecutionRequest<'_>,
    ) -> Result<Option<pplx_space_sandbox_pod::PodEnvironment>, SubstrateError> {
        match (&request.restore_from, request.template_ref.content_hash) {
            (Some(restore), _) => self.fork_pod_environment(restore.snapshot_id).await,
            (None, Some(content_hash)) => {
                self.template_pod_environment(request.template_ref.template.as_str(), content_hash)
                    .await
            }
            (None, None) => Ok(None),
        }
    }

    async fn execute_create_execution_inner<'a>(
        &'a self,
        request: CreateExecutionRequest<'a>,
    ) -> Result<CreateExecutionOutcome, SubstrateError> {
        let sandbox_id = request.sandbox_id;
        let sandbox_uuid = sandbox_id;

        // Cascade-amplifier backpressure: if recent cancel rate
        // exceeds the configured budget, reject new creates with 503 so we
        // don't pile more cleanup load onto a node-mgr that is already
        // saturated. Returning early here also short-circuits the DB write
        // in `ensure_active_execution_row`.
        if self.cancel_tracker.is_over_budget() {
            // Rejection is recorded as a tagged `sandbox.api.create.error`
            // with `reason:rejected_cancel_storm` — alerts can filter on
            // the tag without us also emitting a parallel counter.
            crate::metrics::sandbox::api::create_step_error(
                sandbox_uuid,
                request.metric_identity,
                "fc",
                Some(request.template_ref.template.as_str()),
                "execution_create",
                "rejected_cancel_storm",
                None,
            );
            tracing::warn!(
                sandbox_id = %sandbox_id,
                cancel_count = self.cancel_tracker.current_count(),
                budget = self.cancel_tracker.budget_per_sec(),
                "create_execution rejected: cancel-storm backpressure active"
            );
            return Err(SubstrateError::Unavailable {
                message: "create_execution rejected: cancel-storm backpressure active".to_string(),
            });
        }

        // Resolved before the capacity count, which counts only the nodes the
        // Pod's policy can run on.
        let setup = PerSandboxSetup::from_create_request(&request);
        let egress_forward_rules = setup.egress_forward_rules();

        match network_slot_capacity_preflight(
            &self.k8s.caches.nodes.state(),
            &self.pod_network_slots,
            &self.k8s.sandbox_pod_config,
            egress_forward_rules,
        ) {
            NetworkSlotCapacityPreflight::Available => {}
            NetworkSlotCapacityPreflight::Unknown => {
                tracing::warn!(
                    sandbox_id = %sandbox_id,
                    "create_execution proceeding with unknown Kubernetes network-slot capacity"
                );
            }
            NetworkSlotCapacityPreflight::Full => {
                crate::metrics::sandbox::api::create_step_error(
                    sandbox_uuid,
                    request.metric_identity,
                    "fc",
                    Some(request.template_ref.template.as_str()),
                    "execution_create",
                    NETWORK_SLOT_CAPACITY_UNAVAILABLE_REASON,
                    None,
                );
                tracing::warn!(
                    sandbox_id = %sandbox_id,
                    "create_execution rejected: cached Kubernetes network-slot capacity is full"
                );
                return Err(SubstrateError::Unavailable {
                    message:
                        "create_execution rejected: no Kubernetes network-slot capacity available"
                            .to_string(),
                });
            }
        }

        // Resolved from the `templates` row and the `node_groups` rows, for the
        // requesting org — on create the actor *is* the owner, and the cold pod
        // metadata stamps the same org onto the pod, which the builder
        // cross-checks against this placement. Both pod-request branches below
        // render it; neither may guess it, so a resolution failure fails the
        // create.
        //
        // Ahead of `begin_activation_execution_row`, and that ordering is the
        // point: this is the one create-path step that can fail on catalog
        // state rather than on Kubernetes, and resolving it first means the
        // failure happens while there is still nothing to unwind — no claim for
        // the guard below to give back. It also keeps the database read out of
        // the `execution_create` latency, which measures the Kubernetes create.
        // Of the exits after the claim, only the pod-create failure books an
        // `execution_create` step error; the guard's early-failure arm releases
        // the claim and books none.
        //
        // Everything it needs is in hand at function entry, so the hoist costs
        // nothing.
        let node_group_placement = self
            .node_group_placement
            .resolve(
                NodeGroupResolvePath::Create,
                PlacementSubject::Sandbox(request.actor.org_id),
                request.template_ref.template.as_str(),
            )
            .await?;

        // A Pod whose policy has egress forward rules needs a node its
        // affinity admits that publishes the label: in the node group above,
        // publishing the environment the Pod requires. Its environment is
        // resolved here for the check, and the Pod uses it.
        let forward_rules_environment = if egress_forward_rules {
            let environment = self.cold_pod_environment(&request).await?;
            if let Err(error) = self.egress_forward_rules_placement(
                sandbox_id,
                None,
                node_group_placement.placement(),
                environment.as_ref(),
            ) {
                record_egress_forward_rules_refusal(sandbox_id, &request, &error);
                return Err(error);
            }
            Some(environment)
        } else {
            None
        };

        let requested_attempt_id = pplx_space_sandbox_model::SandboxActivationAttemptId::new();
        let execution = match self
            .store
            .begin_activation_execution_row(
                sandbox_id,
                requested_attempt_id,
                SandboxTransitionTargetState::Started,
            )
            .await
        {
            Ok(execution) => execution,
            Err(SubstrateError::ActivationInFlight {
                same_target: true,
                owner_attempt_id,
                ..
            }) => {
                let fence = self
                    .store
                    .reconcile_activation_fence(
                        sandbox_id,
                        requested_attempt_id,
                        Some(owner_attempt_id),
                        SandboxTransitionTargetState::Started,
                    )
                    .await?;
                let execution = fence.execution;
                let target = PodProxyWaitTarget {
                    pod_name: &execution.pod_name,
                    pod_uid: execution.pod_uid.as_ref().map(PodUid::as_str),
                    generation: execution.generation,
                };
                let (_, phase_deadline) = self.budgets.ready_wait_bounds(self.budgets.create_ready);
                let (pod_ip, binding) = self
                    .wait_for_pod_proxy_reachable(
                        request.metric_identity,
                        sandbox_id,
                        target,
                        "create_join",
                        phase_deadline,
                    )
                    .await?;
                // A guest that does not answer within the create's wait leaves
                // the joined create returning the owner's reachable pod as
                // started, not command-ready, as a create that owns its pod
                // does. An error here would make the caller delete its sandbox
                // row, and with it the execution the owner is still starting.
                let (binding, effective_shape) = if request.wait_until_ready {
                    match self
                        .poll_until_command_ready(
                            sandbox_id,
                            request.metric_identity,
                            command_ready_bound(
                                self.k8s.create_command_ready_timeout,
                                request.command_ready_wait,
                            )
                            .min(remaining_ready_window(phase_deadline)),
                            CommandReadyPod::PreResolved(pod_ip, Some(target)),
                            Some(request.template_ref.template.as_str()),
                        )
                        .await
                    {
                        Ok((binding, shape)) => (Some(binding), shape),
                        Err(SubstrateError::Timeout { .. }) => (None, None),
                        Err(error) => return Err(error),
                    }
                } else {
                    (Some(binding), None)
                };
                let joined_pod = match self.lookup_sandbox_pod(&execution.pod_name) {
                    Some(pod) => Some(pod),
                    None => fetch_sandbox_pod_uncached(&self.k8s, &execution.pod_name)
                        .await
                        .map_err(|error| SubstrateError::Failed {
                            message: format!("failed to query joined create pod: {error}"),
                        })?,
                }
                .ok_or_else(|| SubstrateError::Unavailable {
                    message: "joined create reached readiness but its pod disappeared".to_string(),
                })?;
                let active_node_id = self
                    .remember_pod_node_placement(
                        sandbox_uuid,
                        &joined_pod,
                        PlacementRetryDisposition::RetryDuplicatesExecution,
                    )
                    .await?
                    .ok_or_else(|| SubstrateError::Unavailable {
                        message: "joined create pod has no registered node placement".to_string(),
                    })?;
                return Ok(CreateExecutionOutcome {
                    lease_completion: None,
                    // A joined create does not own `owner_attempt_id`; keep its
                    // own losing `requested_attempt_id` so rollback cannot tear
                    // down the owner's active execution.
                    rollback_attempt: Some((execution.generation, requested_attempt_id)),
                    sandbox_id,
                    command_ready: binding.is_some(),
                    binding,
                    initial_lifecycle: "started",
                    initial_placement: "on_node",
                    active_node_id: Some(active_node_id),
                    effective_shape,
                });
            }
            Err(error) => return Err(error),
        };
        // Unreachable: the claim above always assigns an attempt. Without one
        // there is no attempt to fence a release on, so this exit would leave
        // the claim to reconciliation, like the unguarded window below.
        let activation_attempt_id =
            execution
                .activation_attempt_id
                .ok_or_else(|| SubstrateError::Failed {
                    message: "activation execution has no attempt fence".to_string(),
                })?;
        let pod_name = execution.pod_name.clone();

        let mut cancel_guard = CancelGuard::new(
            sandbox_id,
            pod_name.clone(),
            execution.generation,
            activation_attempt_id,
            Arc::clone(&self.cancel_tracker),
            self.task_tracker.clone(),
        );
        // The execution and its activation attempt are claimed from here on.
        // Until the pod create is sent the guard releases that claim alone. The
        // caller deletes its fresh sandbox row on any error, which drops the
        // claim with it, so a leaked claim bites only when that delete fails or
        // the request is cancelled: the sandbox row then survives with an
        // activation that will never produce a pod, and a later data-plane
        // access, start or wake joins that leaked attempt.
        //
        // One window stays unguarded: `begin_activation_execution_row` commits
        // before it returns, so a cancellation after the server commits and
        // before its reply arrives leaves a committed claim and no guard. It is
        // one round trip wide and ends where every early exit ended before this
        // guard existed: the pod-less `creating` claim waits for the
        // orphaned-sandbox reconciler, which acts once the execution has been
        // unmodified for `CREATE_AGE_THRESHOLD_SECS`, or for the
        // transient-lifecycle sweeper's age-out.
        cancel_guard.arm_claim(self.store.clone());

        // Resolve the per-sandbox setup once through the shared routine, then
        // encode it into the pod spec. Warm-pool adoption resolves the same
        // setup from its claim request and applies it via gRPC; see
        // `per_sandbox_setup` for the compile-time guarantee that both paths
        // stay in sync.
        //
        // An inherited policy is seeded at 0, as adoption also sends it, so the
        // first reconcile at the sandbox's generation replaces the seed; see
        // `cold_pod_network_policy_generation`.
        let cold_network_policy_generation = cold_pod_network_policy_generation(
            request.network_policy_override.is_some(),
            request.network_policy_generation,
        );
        let runtime_kind =
            pplx_space_execution_spec::RuntimeKind::parse(request.template_ref.runtime).ok();
        let gvisor = (runtime_kind == Some(pplx_space_execution_spec::RuntimeKind::Gvisor))
            .then_some(&self.k8s.gvisor_pod_config);
        // Every fallible step between the claim and the pod create, so a
        // failure gives the claim back before the error is returned.
        let prepared = async {
            // The request's policy, as the setup below resolves it, with the
            // reference it names; a Pod that can't carry the reference its
            // forward rules need isn't built.
            let expected_network_policy_ref = PodNetworkPolicy::resolve(
                self.k8s.guarded_cluster_policy_writes,
                PodNetworkPolicyInputs {
                    sandbox_id: sandbox_uuid,
                    override_policy: request
                        .network_policy_override
                        .map(|policy| (policy, request.network_policy_generation)),
                    template: Some(request.template_ref.template.as_str()),
                    template_policy: Some((
                        request.template_network_policy,
                        request.template_network_policy_generation,
                    )),
                },
            )
            .expected_ref(
                sandbox_uuid,
                PodBuildIdentity {
                    execution_generation: execution.generation,
                    has_activation_attempt: execution.bootstrap_route_activation_id().is_some(),
                    gvisor: gvisor.is_some(),
                    runtime_upgrade: false,
                },
            )?
            .cloned();
            let mut setup = setup;
            setup.auto_lifecycle = self
                .store
                .auto_lifecycle_policy_after_claim(sandbox_id)
                .await?;
            let cold_metadata = setup.into_cold_pod_metadata(
                cold_network_policy_generation,
                expected_network_policy_ref,
            )?;
            let fork_restore = request
                .restore_from
                .as_ref()
                .map(|restore| {
                    restore
                        .storage_uri
                        .map(|storage_uri| (restore, storage_uri))
                        .ok_or_else(|| SubstrateError::Failed {
                            message: "fork disk restore requires an exact artifact storage URI"
                                .to_string(),
                        })
                })
                .transpose()?;
            let environment = match forward_rules_environment {
                Some(environment) => environment,
                None => self.cold_pod_environment(&request).await?,
            };
            Ok::<_, SubstrateError>((cold_metadata, fork_restore, environment))
        }
        .await;
        let (cold_metadata, fork_restore, environment) = match prepared {
            Ok(prepared) => prepared,
            Err(err) => {
                cancel_guard.release_claim().await;
                return Err(err);
            }
        };

        let pod_create_started_at = Instant::now();
        let common = SandboxPodCommon {
            pod_name: &pod_name,
            sandbox_id: sandbox_uuid,
            execution_generation: execution.generation,
            activation_attempt_id: execution.bootstrap_route_activation_id(),
            template: request.template_ref.template.as_str(),
            content_hash: request.template_ref.content_hash,
            env: request.env,
            traceparent: pplx_space_observability::trace_propagation::current_traceparent(),
            environment,
        };
        let gpu_pod_spec = build_gpu_pod_spec(&self.k8s, request.gpu);
        let runtime = cold_metadata.runtime_metadata(
            request.resources,
            request.memory_declared,
            runtime_kind,
            gvisor,
            gpu_pod_spec.as_ref(),
        );
        let restore_source_sandbox_id: String;
        let pod_request = match fork_restore {
            Some((restore, storage_uri)) => {
                restore_source_sandbox_id = restore.source_sandbox_id.to_string();
                SandboxPodRequest::Restore {
                    stopped_materialization: None,
                    artifact_kind: pplx_space_snapshot_model::ArtifactKind::Disk,
                    common,
                    runtime,
                    suspend_restore_storage_uri: Some(storage_uri),
                    suspend_restore_source_node: None,
                    fork_disk_restore: Some(Box::new(ForkDiskRestorePodContext {
                        source_sandbox_id: &restore_source_sandbox_id,
                        artifact_snapshot_id: restore.snapshot_id,
                        target_owner: request.actor.sandbox_owner.as_str(),
                    })),
                    direct_node_name: None,
                    preferred_node_name: None,
                    restore_node_shortlist: Vec::new(),
                    extra_tolerations: &[],
                    extra_required_affinity: None,
                    // A fork restore creates a *new* sandbox from a snapshot,
                    // so the set is the target org's for the target template —
                    // resolved above with the rest of the create path. It
                    // carries no source-node pin (`direct_node_name: None`),
                    // so kube-scheduler places it inside the set.
                    node_group_placement: node_group_placement.placement(),
                    cold_boot_target_environment: None,
                    runtime_upgrade: None,
                }
            }
            None => SandboxPodRequest::OnDemand {
                common,
                runtime,
                // Create-time isolation pool pin, straight from the request; the
                // PodSpec gets a nodeSelector + toleration. Not persisted.
                node_pool: request.node_pool,
                node_group_placement: node_group_placement.placement(),
            },
        };
        // The check above saw the node group and environment; this one sees
        // every node selector and required affinity term the Pod carries,
        // the node pool included.
        if egress_forward_rules {
            let pod = build_sandbox_pod(&sandbox_pod_config(&self.k8s), pod_request.clone());
            if let Err(error) = self.egress_forward_rules_pod_placement(sandbox_id, &pod) {
                record_egress_forward_rules_refusal(sandbox_id, &request, &error);
                cancel_guard.release_claim().await;
                return Err(error);
            }
        }
        // From here until the response, the apiserver may accept a pod this
        // call never learns, so the guard keeps the claim that names it.
        cancel_guard.begin_pod_create();
        let (pod, parsed_pod_uid) = match create_sandbox_pod(&self.k8s, pod_request)
            .instrument(tracing::info_span!(
                "substrate.k8s.create_pod",
                sandbox_id = %sandbox_id,
                pod_name = %pod_name,
                namespace = %self.k8s.sandbox_namespace,
                template = %request.template_ref.template,
            ))
            .await
        {
            Ok(pod) => {
                // Pod exists — arm the guard so cancellation triggers cleanup.
                let pod_uid = pod.uid().and_then(|uid| PodUid::parse(uid).ok());
                cancel_guard.arm(
                    self.k8s.clone(),
                    self.store.clone(),
                    pod_uid.clone(),
                    execution.updated_at,
                );
                (pod, pod_uid)
            }
            Err(err) => {
                crate::metrics::sandbox::api::create_step_error(
                    sandbox_uuid,
                    request.metric_identity,
                    "fc",
                    Some(request.template_ref.template.as_str()),
                    "execution_create",
                    "kubernetes_api",
                    None,
                );
                // Retires the claim on every pod-create error, including an
                // ambiguous one where the apiserver persisted the pod but the
                // response failed — the same unseen-pod class the guard keeps
                // claimed on a cancellation mid-create.
                if let Err(forget_err) = self
                    .store
                    .forget_pod_tracking_if_generation_and_attempt(
                        sandbox_uuid,
                        execution.generation,
                        activation_attempt_id,
                    )
                    .await
                {
                    tracing::warn!(
                        sandbox_id = %sandbox_id,
                        generation = execution.generation,
                        error = %forget_err,
                        "failed to forget Kubernetes pod tracking after pod create failure"
                    );
                }
                cancel_guard.defuse();
                return Err(SubstrateError::Failed {
                    message: format!("failed to create sandbox pod: {err}"),
                });
            }
        };

        crate::metrics::sandbox::api::create_step_latency(
            sandbox_uuid,
            crate::metrics::sandbox::api::CreateStep {
                identity: request.metric_identity,
                backend: "fc",
                template: Some(request.template_ref.template.as_str()),
                step: "execution_create",
                result: "success",
                started_at: pod_create_started_at.into(),
                phase: None,
            },
        );

        let pod_uid = pod.uid().map(str::to_owned);
        let target = PodProxyWaitTarget {
            pod_name: &pod_name,
            pod_uid: pod_uid.as_deref(),
            generation: execution.generation,
        };
        let pod_ip = assigned_pod_ip(&pod)?;
        let phase = normalize_pod_phase(pod.phase().map(str::to_owned), "pending");

        let pod_ip_string = pod_ip.map(|ip| ip.to_string());
        let (place_worker, mut active_node_id) = (assigned_pod_node_name(&pod).is_some(), None);
        let mut init_place_err = None;
        match self
            .remember_fenced_pod_metadata(
                sandbox_uuid,
                (execution.generation, execution.pod_fence()),
                (&pod, pod_ip_string.as_deref()),
                (
                    place_worker,
                    PlacementRetryDisposition::RetryDuplicatesExecution,
                ),
            )
            .await
        {
            Ok((Some((_, nid)), _)) => active_node_id = nid,
            Ok((None, _)) => tracing::warn!(
                sandbox_id = %sandbox_id,
                generation = execution.generation,
                "pod metadata write no-oped after pod create: the execution was \
                 retired or replaced mid-flight"
            ),
            Err(err) if place_worker => init_place_err = Some(err),
            Err(err) => tracing::warn!(
                sandbox_id = %sandbox_id,
                generation = execution.generation,
                error = %err,
                "failed to persist Kubernetes pod metadata after pod create"
            ),
        }

        let wait_until_ready = request.wait_until_ready;
        // Cap the combined readiness wait at the ALB-aware budget. The two
        // sub-waits below run sequentially and their per-phase timeouts can
        // sum past the upstream gateway ceiling; this outer bound guarantees
        // the create returns before the gateway would cut the connection.
        // The inner waits clamp to `phase_deadline` so their phase-tagged
        // timeouts fire first; the outer timeout is the backstop for the
        // stretches between them.
        let (create_budget, phase_deadline) =
            self.budgets.ready_wait_bounds(self.budgets.create_ready);
        let create_deadline = Instant::now() + create_budget;
        enum OwnedCreateSelectOutcome {
            Ready(
                Box<ExecutionBinding>,
                Option<NodeId>,
                Option<pplx_space_substrate::AppliedSandboxResources>,
            ),
            KueueCleanupFinished(SubstrateError),
        }
        let mut unconfirmed_kueue_delete = false;
        let mut refused_kueue_rvs = std::collections::HashSet::<String>::new();
        let mut kueue_gate_timer = crate::wait_ready::KueueGateTimer::default();
        let select_outcome = if let Some(err) = init_place_err {
            Err(err)
        } else {
            let data_plane_deadline = Instant::now()
                .checked_add(self.k8s.create_data_plane_ready_timeout)
                .map_or(phase_deadline, |d| d.min(phase_deadline));
            let mut transient_kueue_delete_retries: u32 = 0;
            let mut kueue_cleanup_deadline: Option<Instant> = None;
            let mut kueue_cleanup_exhausted = false;
            let proxy_outcome = loop {
                // Bound the readiness wait by `create_deadline` and each
                // synchronous Kueue cleanup attempt by `self.budgets.kueue_cleanup`.
                // Normal readiness is never capped by `kueue_cleanup_deadline`:
                // once Kueue cleanup times out or exhausts transient retries,
                // stop issuing further deletes (`kueue_cleanup_exhausted = true`)
                // and resume observing readiness up to `create_deadline` so an
                // admitted pod can still become Ready or be preserved on
                // `create_deadline` timeout, while any unconfirmed delete
                // preserves active execution tracking for the orphan reconciler.
                match tokio::time::timeout_at(
                    create_deadline,
                    self.wait_for_owned_create_pod_proxy_reachable(
                        request.metric_identity,
                        sandbox_id,
                        target,
                        "create",
                        data_plane_deadline,
                        (!kueue_cleanup_exhausted).then(|| {
                            crate::wait_ready::OwnedCreateKueueWait {
                                refused_rvs: (!refused_kueue_rvs.is_empty())
                                    .then_some(&refused_kueue_rvs),
                                gate_timer: &mut kueue_gate_timer,
                            }
                        }),
                    )
                    .instrument(tracing::info_span!(
                        "substrate.k8s.wait_pod_proxy_reachable",
                        sandbox_id = %sandbox_id,
                        pod_name = %pod_name,
                        namespace = %self.k8s.sandbox_namespace,
                    )),
                )
                .await
                {
                    Err(_elapsed) => {
                        break Err(create_ready_timeout_error(self.budgets.create_ready));
                    }
                    Ok(Err(err)) => {
                        break Err(err);
                    }
                    Ok(Ok(OwnedCreatePodProxyOutcome::Ready(pod_ip, binding))) => {
                        // The pod was admitted and reached Ready, so any earlier
                        // transient fenced DELETE did not delete it; restore normal
                        // cleanup ownership for post-ready startup and cancellation.
                        unconfirmed_kueue_delete = false;
                        cancel_guard.mark_cause(CancelCause::CallerDropped);
                        break Ok(Ok((pod_ip, *binding)));
                    }
                    Ok(Ok(OwnedCreatePodProxyOutcome::KueueAdmissionTimedOut(kueue_timeout))) => {
                        let cleanup_budget = self.budgets.kueue_cleanup;
                        let cleanup_deadline = *kueue_cleanup_deadline
                            .get_or_insert_with(|| Instant::now() + cleanup_budget);
                        let mut delete_dispatched = false;
                        let resolution = match tokio::time::timeout_at(
                            cleanup_deadline,
                            self.cleanup_kueue_admission_timed_out_create_with_hook(
                                KueueTimeoutCleanupTarget {
                                    sandbox_id,
                                    pod_name: &pod_name,
                                    generation: execution.generation,
                                    activation_attempt_id,
                                    execution_updated_at: execution.updated_at,
                                },
                                &kueue_timeout,
                                cleanup_deadline,
                                || {
                                    delete_dispatched = true;
                                    cancel_guard
                                        .mark_cause(CancelCause::KueueCleanupPreserveTracking);
                                },
                            ),
                        )
                        .await
                        {
                            Ok(resolution) => resolution,
                            Err(_elapsed) => {
                                if delete_dispatched {
                                    unconfirmed_kueue_delete = true;
                                }
                                kueue_cleanup_exhausted = true;
                                tracing::warn!(
                                    sandbox_id = %sandbox_id,
                                    pod_name = %pod_name,
                                    pod_uid = %kueue_timeout.pod_uid,
                                    resource_version = %kueue_timeout.resource_version,
                                    cleanup_budget_ms = cleanup_budget.as_millis() as u64,
                                    "Kueue admission timeout cleanup exceeded budget with unknown delete outcome; resuming readiness observation until create deadline"
                                );
                                if Instant::now() >= create_deadline {
                                    break Err(create_ready_timeout_error(
                                        self.budgets.create_ready,
                                    ));
                                }
                                continue;
                            }
                        };
                        match resolution {
                            KueueTimeoutResolution::PreconditionConflict => {
                                if !unconfirmed_kueue_delete {
                                    cancel_guard.mark_cause(CancelCause::CallerDropped);
                                }
                                transient_kueue_delete_retries = 0;
                                kueue_cleanup_deadline = None;
                                refused_kueue_rvs
                                    .insert(kueue_timeout.resource_version.as_str().to_owned());
                                if Instant::now() >= create_deadline {
                                    break Err(create_ready_timeout_error(
                                        self.budgets.create_ready,
                                    ));
                                }
                            }
                            KueueTimeoutResolution::TransientDeleteFailure
                            | KueueTimeoutResolution::TransientAuthCheckFailure => {
                                let delete_issued = matches!(
                                    resolution,
                                    KueueTimeoutResolution::TransientDeleteFailure
                                );
                                if delete_issued {
                                    unconfirmed_kueue_delete = true;
                                } else if !unconfirmed_kueue_delete {
                                    cancel_guard.mark_cause(CancelCause::CallerDropped);
                                }
                                if Instant::now() >= create_deadline {
                                    tracing::warn!(
                                        sandbox_id = %sandbox_id,
                                        pod_name = %pod_name,
                                        pod_uid = %kueue_timeout.pod_uid,
                                        resource_version = %kueue_timeout.resource_version,
                                        delete_issued,
                                        "create deadline elapsed after transient Kueue cleanup failure"
                                    );
                                    break Err(create_ready_timeout_error(
                                        self.budgets.create_ready,
                                    ));
                                }
                                if Instant::now() >= cleanup_deadline {
                                    kueue_cleanup_exhausted = true;
                                    tracing::warn!(
                                        sandbox_id = %sandbox_id,
                                        pod_name = %pod_name,
                                        pod_uid = %kueue_timeout.pod_uid,
                                        resource_version = %kueue_timeout.resource_version,
                                        cleanup_budget_ms = cleanup_budget.as_millis() as u64,
                                        delete_issued,
                                        "Kueue cleanup deadline elapsed after transient failure; resuming readiness observation until create deadline"
                                    );
                                    continue;
                                }
                                if transient_kueue_delete_retries
                                    >= MAX_TRANSIENT_KUEUE_DELETE_RETRIES
                                {
                                    kueue_cleanup_exhausted = true;
                                    tracing::warn!(
                                        sandbox_id = %sandbox_id,
                                        pod_name = %pod_name,
                                        pod_uid = %kueue_timeout.pod_uid,
                                        resource_version = %kueue_timeout.resource_version,
                                        retries = transient_kueue_delete_retries,
                                        delete_issued,
                                        "exhausted transient retries for Kueue admission timeout cleanup; resuming readiness observation until create deadline"
                                    );
                                    continue;
                                }
                                let backoff = TRANSIENT_KUEUE_DELETE_BASE_BACKOFF
                                    .saturating_mul(1u32 << transient_kueue_delete_retries)
                                    .min(TRANSIENT_KUEUE_DELETE_MAX_BACKOFF);
                                transient_kueue_delete_retries += 1;
                                let retry_deadline = create_deadline.min(cleanup_deadline);
                                let remaining =
                                    retry_deadline.saturating_duration_since(Instant::now());
                                if remaining.is_zero() {
                                    if Instant::now() >= create_deadline {
                                        break Err(create_ready_timeout_error(
                                            self.budgets.create_ready,
                                        ));
                                    }
                                    kueue_cleanup_exhausted = true;
                                    continue;
                                }
                                tokio::time::sleep(backoff.min(remaining)).await;
                                if Instant::now() >= create_deadline {
                                    break Err(create_ready_timeout_error(
                                        self.budgets.create_ready,
                                    ));
                                }
                                if Instant::now() >= cleanup_deadline {
                                    kueue_cleanup_exhausted = true;
                                }
                            }
                            KueueTimeoutResolution::Finished(err) => break Ok(Err(err)),
                        }
                    }
                }
            };
            match proxy_outcome {
                Err(err) => Err(err),
                Ok(Err(err)) => Ok(OwnedCreateSelectOutcome::KueueCleanupFinished(err)),
                Ok(Ok((pod_ip, binding))) => match tokio::time::timeout_at(create_deadline, async {
                    let (binding, shape) = if wait_until_ready {
                        // Command-ready keeps its own (shorter) bound inside the
                        // outer ALB budget — intentionally distinct from it. The
                        // pod proxy is already reachable here, so the guest agent
                        // normally comes up in seconds; the cap stops a single
                        // create from pinning on a wedged guest. When it does
                        // fire, the outer match preserves the (scheduled,
                        // running) pod and returns the sandbox as
                        // `started`/`command_ready=false` — the client's first
                        // data-plane op then gets the SDK-recoverable
                        // `sandbox_timeout` (the guest is briefly unreachable)
                        // and converges on retry. So a guest that needs longer
                        // than this cap still heals; we don't hold the create
                        // call open for the full budget waiting on it.
                        self.poll_until_command_ready(
                            sandbox_id,
                            request.metric_identity,
                            command_ready_bound(
                                self.k8s.create_command_ready_timeout,
                                request.command_ready_wait,
                            )
                            .min(remaining_ready_window(phase_deadline)),
                            CommandReadyPod::PreResolved(pod_ip, Some(target)),
                            Some(request.template_ref.template.as_str()),
                        )
                        .await?
                    } else {
                        (binding, None)
                    };
                    // Verify and persist the created pod's UID-matched node placement inside
                    // `create_deadline` before deciding between readiness success and cleanup:
                    // if the pod vanished, its UID was superseded, or the read/write stalls
                    // past the create deadline, enter the timeout/cleanup arm instead of
                    // overrunning the budget or returning an unplaced/foreign pod as ready.
                    let fail = |message: String| SubstrateError::Failed { message };
                    let ctx = "failed to query created sandbox pod placement";
                    let ok_live = |p: &std::sync::Arc<SandboxPodView>| {
                        !p.is_deleting() && !p.is_terminal() && p.uid() == pod_uid.as_deref()
                    };
                    let post = match self
                        .read_sandbox_pod_settled_bounded(&pod_name, pod_uid.as_deref(), ctx)
                        .await
                    {
                        Ok(Some(p)) if assigned_pod_node_name(&p).is_some() => Ok(Some(p)),
                        Ok(Some(_)) => self
                            .read_sandbox_pod_uncached_bounded(&pod_name)
                            .await
                            .map_err(|e| fail(format!("{ctx}: {e}"))),
                        other => other.map_err(|e| fail(e.to_string())),
                    }
                    .map(|p| p.filter(ok_live))?;
                    let Some(p) = post else {
                        return Err(fail(format!("pod {pod_name} vanished/changed")));
                    };
                    let g = execution.generation;
                    let ex = pod_uid.as_deref().map(|u| {
                        crate::store::ExpectedExecutionPod(g, execution.pod_fence(), Some(u))
                    });
                    let disp = PlacementRetryDisposition::RetryDuplicatesExecution;
                    let nid = match self
                        .remember_fenced_pod_node_placement(sandbox_uuid, &p, ex, disp)
                        .await?
                    {
                        Some(nid) => Some(nid),
                        None if assigned_pod_node_name(&p).is_none() => {
                            if !self
                                .live_pod_tracked(sandbox_uuid, pod_uid.as_deref())
                                .await?
                            {
                                return Err(fail(format!("pod {pod_name} vanished/changed")));
                            }
                            None
                        }
                        None => return Err(fail(format!("unconfirmed node for {pod_name}"))),
                    };
                    Ok(OwnedCreateSelectOutcome::Ready(
                        Box::new(binding),
                        nid,
                        shape,
                    ))
                })
                .await
                {
                    Ok(Ok(outcome)) => Ok(outcome),
                    Ok(Err(err)) => Err(err),
                    Err(_elapsed) => Err(create_ready_timeout_error(self.budgets.create_ready)),
                },
            }
        };
        let (binding, effective_shape) = match select_outcome {
            Ok(OwnedCreateSelectOutcome::Ready(binding, placed_nid, shape)) => {
                if let Some(nid) = placed_nid {
                    active_node_id = Some(nid);
                }
                (*binding, shape)
            }
            Ok(OwnedCreateSelectOutcome::KueueCleanupFinished(err)) => {
                cancel_guard.defuse();
                return Err(err);
            }
            Err(err) => {
                // Slow-but-healthy create: the pod is still coming up. Only
                // preservable if it's far enough along that a client retry can
                // reach it (execution past `creating`, with a persisted IP) —
                // then leave the pod running (no delete, no `forget_pod_tracking`)
                // and report the sandbox as `started` on its node, NOT
                // `creating` (which the transient-lifecycle sweeper would age
                // out and delete). `command_ready: false` lets the caller emit
                // `create_pending` and skip the binding it never got. If the
                // pod isn't preservable (no IP/state still `creating`, terminal,
                // or unscheduled), fall through to teardown.
                // Bound the preserve decision itself: it runs inside the
                // post-budget response margin and can fall through to an
                // unbounded apiserver GET on a cache miss. A slow decision
                // degrades to teardown (`Err(Elapsed)` / `Ok(None)` both fall
                // through) rather than overrunning the margin and re-tripping
                // the latency cliff.
                let mut observed_admitted_live_pod = false;
                if create_wait_should_preserve_node_work(&err)
                    && let Ok(Some(node_id)) =
                        tokio::time::timeout(self.budgets.preserve_decision, async {
                            // Check the execution row first so an already-recorded
                            // pod IP preserves immediately without risking a stalled
                            // uncached apiserver GET consuming `preserve_decision`.
                            if let Some(node_id) =
                                self.preservable_create_node(sandbox_uuid, &pod_name).await
                            {
                                return Some(node_id);
                            }
                            if !(unconfirmed_kueue_delete || !refused_kueue_rvs.is_empty()) {
                                return None;
                            }
                            let expected_uid = pod_uid.as_deref()?;
                            // Capture the active execution row and its `updated_at`
                            // fence before fetching the live pod so a concurrent
                            // writer recording a newer pod IP advances the fence and
                            // causes our older write to be rejected.
                            let current_row = self
                                .store
                                .active_execution_status(sandbox_uuid)
                                .await
                                .ok()
                                .flatten()?;
                            if current_row.generation != execution.generation
                                || current_row.pod_name != pod_name
                                || current_row.activation_attempt_id != Some(activation_attempt_id)
                            {
                                return None;
                            }
                            let recovery_fence =
                                match current_row.pod_uid.as_ref().map(PodUid::as_str) {
                                    Some(uid) if uid == expected_uid => current_row.pod_fence(),
                                    None => execution.pod_fence(),
                                    Some(_) => return None,
                                };
                            // A 409/412 conflict or unconfirmed fenced Kueue DELETE
                            // means Kueue may have admitted the pod while DELETE was
                            // in flight, before the reflector or execution row
                            // observed its IP (or after an earlier metadata write
                            // failed). Read the live pod authoritatively, falling
                            // back to the worker-reported address when kubelet has
                            // not published `status.podIP` yet, and persist its UID
                            // and IP through the fenced pod-metadata path before
                            // re-checking preserve.
                            let pod = fetch_sandbox_pod_uncached(&self.k8s, &pod_name)
                                .await
                                .ok()??;
                            if pod.uid() != Some(expected_uid)
                                || crate::wait_ready::is_terminal_or_deleting(&pod)
                                || pod.has_kueue_scheduling_gate()
                            {
                                return None;
                            }
                            // Authoritative uncached read proved the same-UID pod
                            // was admitted without a deletionTimestamp, so any
                            // earlier RV-fenced Kueue DELETE did not delete it.
                            observed_admitted_live_pod = true;
                            let node_name = assigned_pod_node_name(&pod)?;
                            let target = PodProxyWaitTarget {
                                pod_name: &pod_name,
                                pod_uid: Some(expected_uid),
                                generation: execution.generation,
                            };
                            let pod_ip = resolve_kueue_recovery_pod_ip(
                                &pod,
                                || {
                                    self.probe_node_reported_pod_ip(
                                        sandbox_uuid,
                                        node_name,
                                        execution.generation,
                                        expected_uid,
                                    )
                                },
                                |candidate_ip| {
                                    self.probe_pod_proxy(
                                        sandbox_uuid,
                                        candidate_ip,
                                        PodIpSource::NodeReported,
                                        &target,
                                        Instant::now() + START_WAIT_CONNECT_TIMEOUT,
                                    )
                                },
                            )
                            .await?
                            .to_string();
                            let pod_client = pod.client_id();
                            match self
                                .store
                                .persist_fenced_pod_metadata(
                                    sandbox_uuid,
                                    (execution.generation, recovery_fence),
                                    (
                                        Some(expected_uid),
                                        Some(pod_ip.as_str()),
                                        Some(node_name),
                                        pod_client.as_ref(),
                                    ),
                                    (None, PlacementRetryDisposition::RetryConverges),
                                )
                                .await
                            {
                                Ok(Some((crate::store::ActiveExecutionState::Running, _))) => {
                                    self.preservable_create_node_with_pod(
                                        sandbox_uuid,
                                        &pod_name,
                                        Some(pod),
                                    )
                                    .await
                                }
                                Ok(Some(_)) | Ok(None) | Err(_) => None,
                            }
                        })
                        .await
                {
                    tracing::warn!(
                        sandbox_id = %sandbox_id,
                        pod_name = %pod_name,
                        "sandbox create exhausted the ALB-aware readiness budget but the pod is \
                         scheduled and running; returning it as started-on-node so the node \
                         converges and the client's data-plane retry reaches it"
                    );
                    cancel_guard.defuse();
                    return Ok(CreateExecutionOutcome {
                        lease_completion: None,
                        rollback_attempt: Some((execution.generation, activation_attempt_id)),
                        sandbox_id,
                        binding: None,
                        initial_lifecycle: "started",
                        initial_placement: "on_node",
                        active_node_id: Some(node_id),
                        effective_shape: None,
                        command_ready: false,
                    });
                }
                if unconfirmed_kueue_delete
                    && !observed_admitted_live_pod
                    && !create_wait_should_preserve_node_work(&err)
                    && let Some(expected_uid) = pod_uid.as_deref()
                    && let Ok(Ok(Some(pod))) = tokio::time::timeout(
                        self.budgets.preserve_decision,
                        fetch_sandbox_pod_uncached(&self.k8s, &pod_name),
                    )
                    .await
                    && pod.uid() == Some(expected_uid)
                    && !crate::wait_ready::is_terminal_or_deleting(&pod)
                    && !pod.has_kueue_scheduling_gate()
                {
                    observed_admitted_live_pod = true;
                }
                if unconfirmed_kueue_delete && observed_admitted_live_pod {
                    // Authoritative uncached read showed Kueue admitted the
                    // same-UID pod without a deletionTimestamp, so the earlier
                    // RV-fenced DELETE did not delete it; restore normal
                    // UID-fenced creator teardown so the failed create cannot
                    // strand a live GPU pod.
                    unconfirmed_kueue_delete = false;
                    cancel_guard.mark_cause(CancelCause::CallerDropped);
                }
                if unconfirmed_kueue_delete {
                    // An earlier fenced Kueue DELETE failed transiently or
                    // timed out, and the pod was not preservable above. Do NOT
                    // issue an unbounded or RV-unfenced UID-only DELETE here:
                    // the pod may have been admitted concurrently, or the API
                    // server may still be stalling DELETEs. Preserve active
                    // execution tracking as the durable cleanup anchor:
                    // `orphaned_sandboxes` reaps it if the pod is missing or
                    // unready, and `transient_lifecycle_sweeper` reaps aged
                    // `creating` rows (including live `Present` pods) once the
                    // activation lease expires.
                    tracing::warn!(
                        sandbox_id = %sandbox_id,
                        pod_name = %pod_name,
                        generation = execution.generation,
                        "unconfirmed Kueue timeout delete outcome after create failure; \
                         preserving active execution tracking for reconcilers"
                    );
                    cancel_guard.defuse();
                    return Err(err.demoted_after_side_effect());
                }
                // Cascade-amplifier short-circuit: when the failure looks
                // like node-mgr is unreachable *and* the pod is
                // authoritatively absent (cache + apiserver GET both say
                // it's gone), defer cleanup to the orphaned-sandbox
                // reconciler. `read_sandbox_pod` falls back to a real GET
                // on cache misses, so a reflector-lag false-miss can't
                // strand the row in `creating` — the reconciler's
                // `OrphanKind::Normal` path skips Present pods, and we
                // only want to defer when there's nothing for it to miss.
                // Otherwise fall through to the synchronous delete and
                // let the downstream cascade controls (sbx-mgr cleanup
                // cap, node-mgr per-method limiter) absorb the load.
                //
                // The outer ALB-budget timeout synthesizes a generic
                // `Timeout` that carries no node-mgr signal, so during a
                // node-mgr brownout `is_nodemgr_unreachable` would miss it and
                // re-enter the synchronous delete that feeds the brownout.
                // Treat a budget timeout with an authoritatively-absent pod the
                // same way: defer to the reconciler — there's nothing to delete
                // anyway, and it keeps the cascade protection intact.
                let err_defers_cleanup =
                    is_nodemgr_unreachable(&err) || matches!(err, SubstrateError::Timeout { .. });
                let pod_authoritatively_missing = err_defers_cleanup
                    && matches!(self.read_sandbox_pod(&pod_name).await, Ok(None));
                if pod_authoritatively_missing {
                    cancel_guard.mark_cause(CancelCause::NodeMgrUnreachable);
                    return Err(err);
                }
                let bail = |g: CancelGuard, e: SubstrateError| {
                    g.defuse();
                    Err(e.demoted_after_side_effect())
                };
                let Some(uid) = parsed_pod_uid.as_ref() else {
                    tracing::warn!(
                        sandbox_id = %sandbox_id,
                        pod_name = %pod_name,
                        "cannot issue UID-fenced delete during creation cleanup: pod had no UID; leaving tracking for reconciliation"
                    );
                    return bail(cancel_guard, err);
                };
                let g = execution.generation;
                use crate::store::PodTrackingCleanup as C;
                let execution_changed = match self
                    .store
                    .forget_created_pod_tracking(
                        sandbox_uuid,
                        g,
                        activation_attempt_id,
                        uid,
                        execution.updated_at,
                    )
                    .await
                {
                    Ok(cleanup @ (C::Retired | C::ExecutionChanged)) => {
                        matches!(cleanup, C::ExecutionChanged)
                    }
                    Ok(C::Deferred(_)) => return bail(cancel_guard, err),
                    Ok(C::Unmatched) => {
                        let r = self
                            .store
                            .execution_generation_retired(sandbox_uuid, g, &pod_name)
                            .await;
                        if !r.unwrap_or(false) {
                            return bail(cancel_guard, err);
                        }
                        false
                    }
                    Err(e) => {
                        tracing::warn!(%sandbox_id, generation = g, error = %e, "failed to retire pod tracking before creation cleanup");
                        return bail(cancel_guard, err);
                    }
                };
                // Cleanup runs after the budget already expired, but it is NOT
                // response-margin-critical: the binding upstream cut is the
                // node-RPC channel timeout (which doesn't bound this kube
                // DELETE), and the ALB idle timeout is far higher (see
                // `ALB_IDLE_TIMEOUT_SECS`). So let the delete complete — an
                // unbounded delete is what actually removes the pod, whereas
                // abandoning it on a timeout would forget tracking + delete the
                // row and leave the pod running with nothing to GC it.
                // `Ok` here means the apiserver *accepted* a graceful delete
                // (`DeleteParams::default()`), not that the pod is gone: it
                // sets `deletionTimestamp` and the VM runs through its grace
                // period, staying Terminating indefinitely if the node is
                // unreachable — which is one of the conditions that reach this
                // arm. So this is "cleanup was handed off", which is the most
                // this call can establish; the orphan reconciler owns the rest.
                // The distinction matters because it is the demotion's input.
                let pod_cleanup_accepted = match delete_sandbox_pod_if_uid(
                    &self.k8s, &pod_name, uid,
                )
                .await
                {
                    Ok(()) => true,
                    Err(delete_err)
                        if classify_fenced_pod_delete_error(&delete_err)
                            == Some(crate::FencedPodDeleteOutcome::NotFound) =>
                    {
                        true
                    }
                    Err(delete_err)
                        if classify_fenced_pod_delete_error(&delete_err)
                            == Some(crate::FencedPodDeleteOutcome::PreconditionFailed) =>
                    {
                        tracing::warn!(
                            sandbox_id = %sandbox_id,
                            pod_name = %pod_name,
                            error = %delete_err,
                            "created pod UID precondition failed during creation cleanup — successor pod already occupies name"
                        );
                        false
                    }
                    Err(delete_err) => {
                        tracing::error!(
                            sandbox_id = %sandbox_id,
                            pod_name = %pod_name,
                            error = %delete_err,
                            "failed to delete sandbox pod during creation cleanup — pod may be orphaned"
                        );
                        false
                    }
                };
                cancel_guard.defuse();
                // The pod delete is best-effort and only logs. When it was not
                // even accepted, nothing is removing this pod, so `err` must
                // not tell the caller to retry: `create` mints a fresh
                // `SandboxId`, so the retry buys a second sandbox and leaves
                // this one orphaned with no cleanup pending. Likewise, when
                // `forget_created_pod_tracking` observed `ExecutionChanged`, a
                // successor already owns the active execution row so the
                // caller won't delete the sandbox row. An accepted delete after
                // retiring this attempt's execution puts the pod on a path to
                // removal and lets the caller delete the unclaimed sandbox row,
                // keeping a contention abort retryable in the common case.
                if pod_cleanup_accepted && !execution_changed {
                    return Err(err);
                }
                return Err(err.demoted_after_side_effect());
            }
        };

        let initial_placement = "on_node";
        let initial_lifecycle = match phase.as_str() {
            "failed" => "failed",
            _ => "started",
        };

        cancel_guard.defuse();
        Ok(CreateExecutionOutcome {
            lease_completion: Some(pplx_space_substrate::ActivationLeaseCompletion {
                generation: execution.generation,
                attempt_id: activation_attempt_id,
            }),
            rollback_attempt: None,
            sandbox_id,
            binding: Some(binding),
            initial_lifecycle,
            initial_placement,
            active_node_id,
            effective_shape,
            command_ready: true,
        })
    }

    /// Handle an elapsed Kueue admission timeout for a GPU-requesting pod while
    /// preserving durable cleanup ownership across every race and failure mode.
    ///
    /// Ordering is load-bearing:
    /// - Keep the execution row active while issuing the UID +
    ///   `resourceVersion`-fenced Kubernetes `DELETE`:
    ///   - On `PreconditionFailed` (409), Kueue admitted (or mutated) the pod,
    ///     so the execution stays active and `ResumeReadiness` lets the create
    ///     re-evaluate admission without orphaning a live GPU pod.
    ///   - On a transient delete error, the execution also stays active and
    ///     returns `ResumeReadiness` so the create remains alive within its
    ///     remaining readiness budget (observing admission or falling through
    ///     to normal deadline teardown if the control plane recovers).
    /// - Only after the fenced delete confirms `Deleted` or `NotFound` do we
    ///   retire the execution record in the store, and only a confirmed
    ///   retirement (`!execution_changed`) returns
    ///   [`SubstrateError::GpuCapacityUnavailable`]. If retirement fails or
    ///   sees `ExecutionChanged`, return `Failed` (leaving any unretired
    ///   `creating` row for the orphan reconciler to finalize once the store
    ///   recovers).
    #[cfg(test)]
    pub(crate) async fn cleanup_kueue_admission_timed_out_create(
        &self,
        target: KueueTimeoutCleanupTarget<'_>,
        kueue_timeout: &KueueAdmissionTimeout,
        cleanup_deadline: Instant,
    ) -> KueueTimeoutResolution {
        self.cleanup_kueue_admission_timed_out_create_with_hook(
            target,
            kueue_timeout,
            cleanup_deadline,
            || {},
        )
        .await
    }

    async fn cleanup_kueue_admission_timed_out_create_with_hook(
        &self,
        target: KueueTimeoutCleanupTarget<'_>,
        kueue_timeout: &KueueAdmissionTimeout,
        cleanup_deadline: Instant,
        on_before_delete: impl FnOnce(),
    ) -> KueueTimeoutResolution {
        let KueueTimeoutCleanupTarget {
            sandbox_id,
            pod_name,
            generation,
            activation_attempt_id,
            execution_updated_at,
        } = target;
        let Ok(parsed_name) = pod_name.parse::<PodName>() else {
            return KueueTimeoutResolution::Finished(SubstrateError::Failed {
                message: format!(
                    "invalid sandbox pod name during Kueue timeout cleanup: {pod_name}"
                ),
            });
        };

        // Start the lease clock before querying Postgres so query latency is
        // counted against the remaining activation lease, and verify that this
        // attempt is still authorized to tear down the execution BEFORE sending
        // the Kubernetes DELETE.
        let auth_started_at = Instant::now();
        let lease_remaining = match self
            .store
            .created_pod_cleanup_authorized(
                sandbox_id,
                generation,
                activation_attempt_id,
                &kueue_timeout.pod_uid,
                execution_updated_at,
            )
            .await
        {
            Ok(Some(lease_remaining)) => lease_remaining,
            Ok(None) => {
                tracing::warn!(
                    sandbox_id = %sandbox_id,
                    pod_name,
                    generation,
                    "store refused cleanup authorization before Kueue admission timeout DELETE; \
                     leaving pod and execution untouched"
                );
                return KueueTimeoutResolution::Finished(SubstrateError::Failed {
                    message: format!(
                        "sandbox pod {pod_name} remained Kueue scheduling-gated after {:?}, \
                         but execution cleanup was no longer authorized",
                        kueue_timeout.timeout
                    ),
                });
            }
            Err(auth_err) => {
                tracing::warn!(
                    sandbox_id = %sandbox_id,
                    pod_name,
                    generation,
                    error = %auth_err,
                    "failed to verify cleanup authorization before Kueue admission timeout DELETE; \
                     leaving pod and execution untouched"
                );
                return KueueTimeoutResolution::TransientAuthCheckFailure;
            }
        };

        let cleanup_deadline = cleanup_deadline.min(auth_started_at + lease_remaining);
        if Instant::now() >= cleanup_deadline {
            tracing::warn!(
                sandbox_id = %sandbox_id,
                pod_name,
                generation,
                "cleanup deadline or activation lease elapsed before Kueue admission timeout DELETE; \
                 leaving pod and execution untouched"
            );
            return KueueTimeoutResolution::Finished(SubstrateError::Failed {
                message: format!(
                    "sandbox pod {pod_name} remained Kueue scheduling-gated after {:?}, \
                     but cleanup authorization deadline elapsed before DELETE",
                    kueue_timeout.timeout
                ),
            });
        }

        let (initial_state, stale_uid_before_delete) =
            self.initial_pod_delete_state(pod_name, Some(kueue_timeout.pod_uid.as_str()));

        on_before_delete();

        let delete_outcome = match tokio::time::timeout_at(
            cleanup_deadline,
            crate::pod_ops::retry_kube_throttling("kueue_admission_timeout_delete", || {
                delete_sandbox_pod_fenced(
                    &self.k8s,
                    &parsed_name,
                    &kueue_timeout.pod_uid,
                    Some(&kueue_timeout.resource_version),
                )
            }),
        )
        .await
        {
            Ok(Ok(
                outcome @ (FencedPodDeleteOutcome::Deleted | FencedPodDeleteOutcome::NotFound),
            )) => outcome,
            Ok(Ok(FencedPodDeleteOutcome::PreconditionFailed)) => {
                tracing::info!(
                    sandbox_id = %sandbox_id,
                    pod_name,
                    pod_uid = %kueue_timeout.pod_uid,
                    resource_version = %kueue_timeout.resource_version,
                    timeout_ms = kueue_timeout.timeout.as_millis() as u64,
                    "Kueue admission timeout delete rejected by precondition; preserving execution and resuming readiness"
                );
                return KueueTimeoutResolution::PreconditionConflict;
            }
            Ok(Err(delete_err)) => {
                tracing::warn!(
                    sandbox_id = %sandbox_id,
                    pod_name,
                    pod_uid = %kueue_timeout.pod_uid,
                    resource_version = %kueue_timeout.resource_version,
                    error = %delete_err,
                    timeout_ms = kueue_timeout.timeout.as_millis() as u64,
                    "failed to delete Kueue scheduling-gated GPU pod; preserving execution for retry"
                );
                return KueueTimeoutResolution::TransientDeleteFailure;
            }
            Err(_elapsed) => {
                tracing::warn!(
                    sandbox_id = %sandbox_id,
                    pod_name,
                    pod_uid = %kueue_timeout.pod_uid,
                    resource_version = %kueue_timeout.resource_version,
                    timeout_ms = kueue_timeout.timeout.as_millis() as u64,
                    "Kueue admission timeout delete exceeded cleanup/lease deadline; preserving execution"
                );
                return KueueTimeoutResolution::TransientDeleteFailure;
            }
        };

        if matches!(delete_outcome, FencedPodDeleteOutcome::Deleted) {
            // Keep watching the reflector until only `KUEUE_CLEANUP_FINALIZE_RESERVE`
            // remains so the final authoritative GET and tracking retirement
            // always retain their full reserve regardless of how long the
            // accepted DELETE took.
            let remaining_cleanup = cleanup_deadline.saturating_duration_since(Instant::now());
            let absence_deadline =
                Instant::now() + remaining_cleanup.saturating_sub(KUEUE_CLEANUP_FINALIZE_RESERVE);
            if !self
                .confirm_accepted_pod_delete_absent(
                    pod_name,
                    Some(kueue_timeout.pod_uid.as_str()),
                    stale_uid_before_delete,
                    absence_deadline,
                    initial_state,
                )
                .await
            {
                tracing::warn!(
                    sandbox_id = %sandbox_id,
                    pod_name,
                    pod_uid = %kueue_timeout.pod_uid,
                    resource_version = %kueue_timeout.resource_version,
                    timeout_ms = kueue_timeout.timeout.as_millis() as u64,
                    "fenced Kueue admission timeout DELETE was accepted but pod UID absence was not confirmed before cleanup budget; preserving active execution for reconciler"
                );
                return KueueTimeoutResolution::Finished(SubstrateError::Failed {
                    message: format!(
                        "sandbox pod {pod_name} delete was accepted after {:?} Kueue scheduling-gate \
                         timeout, but pod absence was not confirmed within {:?}; preserving active execution",
                        kueue_timeout.timeout, self.budgets.kueue_cleanup
                    ),
                });
            }
        }

        use crate::store::PodTrackingCleanup as C;
        let execution_changed = match self
            .store
            .forget_created_pod_tracking(
                sandbox_id,
                generation,
                activation_attempt_id,
                &kueue_timeout.pod_uid,
                execution_updated_at,
            )
            .await
        {
            Ok(cleanup @ (C::Retired | C::ExecutionChanged)) => {
                matches!(cleanup, C::ExecutionChanged)
            }
            Ok(C::Deferred(_)) => {
                tracing::warn!(
                    sandbox_id = %sandbox_id,
                    pod_name,
                    generation,
                    "Kueue admission timeout pod deleted, but execution retirement was deferred"
                );
                return KueueTimeoutResolution::Finished(SubstrateError::Failed {
                    message: format!(
                        "sandbox pod {pod_name} remained Kueue scheduling-gated after {:?}, \
                         but execution retirement was deferred",
                        kueue_timeout.timeout
                    ),
                });
            }
            Ok(C::Unmatched) => {
                let retired = self
                    .store
                    .execution_generation_retired(sandbox_id, generation, pod_name)
                    .await;
                if !retired.unwrap_or(false) {
                    tracing::warn!(
                        sandbox_id = %sandbox_id,
                        pod_name,
                        generation,
                        "Kueue admission timeout pod deleted, but execution retirement could not be confirmed"
                    );
                    return KueueTimeoutResolution::Finished(SubstrateError::Failed {
                        message: format!(
                            "sandbox pod {pod_name} remained Kueue scheduling-gated after {:?}, \
                             but execution retirement could not be confirmed",
                            kueue_timeout.timeout
                        ),
                    });
                }
                false
            }
            Err(err) => {
                tracing::warn!(
                    sandbox_id = %sandbox_id,
                    pod_name,
                    generation,
                    error = %err,
                    "Kueue admission timeout pod deleted, but retiring execution tracking failed"
                );
                return KueueTimeoutResolution::Finished(SubstrateError::Failed {
                    message: format!(
                        "sandbox pod {pod_name} remained Kueue scheduling-gated after {:?}, \
                         and retiring execution tracking failed: {err}",
                        kueue_timeout.timeout
                    ),
                });
            }
        };

        if execution_changed {
            tracing::warn!(
                sandbox_id = %sandbox_id,
                pod_name,
                pod_uid = %kueue_timeout.pod_uid,
                resource_version = %kueue_timeout.resource_version,
                "Kueue admission timeout delete succeeded after execution ownership changed"
            );
            return KueueTimeoutResolution::Finished(SubstrateError::Failed {
                message: format!(
                    "sandbox pod {pod_name} execution changed during Kueue admission timeout cleanup"
                ),
            });
        }

        tracing::info!(
            sandbox_id = %sandbox_id,
            pod_name,
            pod_uid = %kueue_timeout.pod_uid,
            resource_version = %kueue_timeout.resource_version,
            ?delete_outcome,
            timeout_ms = kueue_timeout.timeout.as_millis() as u64,
            "deleted Kueue scheduling-gated GPU pod and retired execution after admission timeout"
        );
        KueueTimeoutResolution::Finished(SubstrateError::GpuCapacityUnavailable {
            message: format!(
                "GPU capacity unavailable: sandbox pod {pod_name} remained Kueue scheduling-gated after {:?}",
                kueue_timeout.timeout
            ),
        })
    }
}

/// Books a create refused because no node the Pod can run on publishes the
/// egress forward-rules label.
fn record_egress_forward_rules_refusal(
    sandbox_id: SandboxId,
    request: &CreateExecutionRequest<'_>,
    error: &SubstrateError,
) {
    crate::metrics::sandbox::api::create_step_error(
        sandbox_id,
        request.metric_identity,
        "fc",
        Some(request.template_ref.template.as_str()),
        "execution_create",
        EGRESS_FORWARD_RULES_NODE_UNAVAILABLE_REASON,
        None,
    );
    tracing::warn!(
        sandbox_id = %sandbox_id,
        %error,
        "create_execution rejected: no node publishes the egress-forward-rules label"
    );
}

/// `create_execution`'s error when its outer readiness budget expires.
///
/// Neutral message: whether the work is preserved (pod left running, retry the
/// same sandbox) or torn down (pod never scheduled) is decided by the preserve
/// check after it, so don't promise either here. `Duration`'s `Debug` renders
/// a whole-second budget such as the production default as `135s`, and keeps
/// a test's sub-second budget legible.
pub(super) fn create_ready_timeout_error(create_ready: Duration) -> SubstrateError {
    SubstrateError::Timeout {
        message: format!("sandbox create did not reach readiness within {create_ready:?}"),
        phase: None,
    }
}

pub(super) fn build_gpu_pod_spec(
    k8s: &crate::KubernetesState,
    gpu: Option<&pplx_space_substrate::GpuExecutionSpec>,
) -> Option<pplx_space_sandbox_pod::SandboxGpuPodSpec> {
    let gpu = gpu.filter(|spec| spec.is_enabled())?;
    let mut pod_spec = pplx_space_sandbox_pod::SandboxGpuPodSpec::new(gpu.gpu_count);
    if let Some(queue_name) = gpu
        .queue_name
        .as_deref()
        .or(k8s.default_gpu_queue_name.as_deref())
    {
        pod_spec = pod_spec.with_kueue_queue_name(queue_name);
    }
    if let Some(priority_class) = gpu
        .priority_class_name
        .as_deref()
        .or(k8s.default_gpu_priority_class_name.as_deref())
    {
        pod_spec = pod_spec.with_kueue_priority_class(priority_class);
    }
    if let Some(deadline_secs) = gpu
        .active_deadline_seconds
        .or(k8s.default_gpu_active_deadline_seconds)
    {
        pod_spec = pod_spec.with_active_deadline_seconds(deadline_secs);
    }
    Some(pod_spec)
}

/// Resolve the pod IP for post-conflict Kueue timeout recovery: prefer
/// kubelet's published `status.podIP`, and fall back to the worker-reported
/// address lookup only when `status.podIP` is absent. A worker-reported
/// address must be confirmed via `probe_proxy` before returning so recovery
/// never persists an unverified IP or advances the execution to `Running`.
async fn resolve_kueue_recovery_pod_ip<F, Fut, P, PFut>(
    pod: &SandboxPodView,
    probe_worker: F,
    probe_proxy: P,
) -> Option<PodIp>
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = Option<PodIp>>,
    P: FnOnce(PodIp) -> PFut,
    PFut: std::future::Future<Output = bool>,
{
    match assigned_pod_ip(pod) {
        Ok(Some(ip)) => Some(ip),
        Ok(None) => {
            let ip = probe_worker().await?;
            probe_proxy(ip).await.then_some(ip)
        }
        Err(_) => None,
    }
}

#[cfg(test)]
mod tests;
