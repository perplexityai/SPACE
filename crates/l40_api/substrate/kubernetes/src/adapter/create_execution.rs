//! Cold/restore `create_execution` orchestration for `KubernetesSubstrate`.

use super::*;

impl KubernetesSubstrate {
    pub(super) async fn execute_create_execution<'a>(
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

        match network_slot_capacity_preflight(
            &self.k8s.caches.nodes.state(),
            &self.pod_network_slots,
            &self.k8s.sandbox_pod_config,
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
                let (_, phase_deadline) = self.budgets.ready_wait_bounds(self.budgets.create_ready);
                let (pod_ip, binding) = self
                    .wait_for_pod_proxy_reachable(
                        request.metric_identity,
                        sandbox_id,
                        PodProxyWaitTarget {
                            pod_name: &execution.pod_name,
                            pod_uid: execution.pod_uid.as_ref().map(PodUid::as_str),
                            generation: execution.generation,
                        },
                        "create_join",
                        phase_deadline,
                    )
                    .await?;
                // A guest that does not answer within the create's wait leaves
                // the joined create returning the owner's reachable pod as
                // started, not command-ready, as a create that owns its pod
                // does. An error here would make the caller delete its sandbox
                // row, and with it the execution the owner is still starting.
                let binding = if request.wait_until_ready {
                    match self
                        .poll_until_command_ready(
                            sandbox_id,
                            request.metric_identity,
                            command_ready_bound(
                                self.k8s.create_command_ready_timeout,
                                request.command_ready_wait,
                            )
                            .min(remaining_ready_window(phase_deadline)),
                            CommandReadyPod::PreResolved(pod_ip),
                            Some(request.template_ref.template.as_str()),
                        )
                        .await
                    {
                        Ok(binding) => Some(binding),
                        Err(SubstrateError::Timeout { .. }) => None,
                        Err(error) => return Err(error),
                    }
                } else {
                    Some(binding)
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
        cancel_guard.set_restore_lease_token(request.restore_lease_token);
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
        // Every fallible step between the claim and the pod create, so a
        // failure gives the claim back before the error is returned.
        let prepared = async {
            let mut setup = PerSandboxSetup::from_create_request(&request);
            setup.auto_lifecycle = self
                .store
                .auto_lifecycle_policy_after_claim(sandbox_id)
                .await?;
            let cold_metadata = setup.into_cold_pod_metadata(cold_network_policy_generation)?;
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
            // The pod boots the fork source's disk artifact, or else the
            // requested template build.
            let environment = match (&request.restore_from, request.template_ref.content_hash) {
                (Some(restore), _) => self.fork_pod_environment(restore.snapshot_id).await?,
                (None, Some(content_hash)) => {
                    self.template_pod_environment(
                        request.template_ref.template.as_str(),
                        content_hash,
                    )
                    .await?
                }
                (None, None) => None,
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
        let runtime = cold_metadata.runtime_metadata(request.resources);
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
                // Only retire the execution claim when Kubernetes definitively
                // rejected creation before persisting the pod (4xx other than 408).
                // On ambiguous transport/5xx/408 errors, preserve the claim and
                // disarm attempt completion so `delete_failed_create_if_unclaimed`
                // cannot drop the sandbox row while an unseen pod may schedule.
                let store_lock_timeout =
                    bounded_store_lock_timeout(self.budgets.post_cleanup_store_write);
                if crate::create_rejected_by_api_server(&err) {
                    cancel_guard.clear_pod_create_in_flight();
                    match tokio::time::timeout(
                        self.budgets.post_cleanup_store_write,
                        self.store.forget_pod_tracking_if_generation_and_attempt(
                            sandbox_uuid,
                            execution.generation,
                            activation_attempt_id,
                            store_lock_timeout,
                        ),
                    )
                    .await
                    {
                        Ok(Ok(_)) => {
                            cancel_guard.defuse();
                        }
                        Ok(Err(forget_err)) => {
                            tracing::warn!(%sandbox_id, generation = execution.generation, error = %forget_err, "failed to forget Kubernetes pod tracking after rejected pod create — handing off to cancel guard");
                        }
                        Err(_) => {
                            tracing::warn!(%sandbox_id, generation = execution.generation, budget_ms = self.budgets.post_cleanup_store_write.as_millis(), "timed out forgetting Kubernetes pod tracking after rejected pod create — handing off to cancel guard");
                        }
                    }
                    return Err(SubstrateError::Failed {
                        message: format!("failed to create sandbox pod: {err}"),
                    });
                } else if store_lock_timeout.is_some() {
                    let disarm_deadline =
                        tokio::time::Instant::now() + self.budgets.post_cleanup_store_write;
                    let disarmed = matches!(
                        tokio::time::timeout_at(
                            disarm_deadline,
                            self.store.disarm_created_pod_attempt(
                                sandbox_uuid,
                                execution.generation,
                                activation_attempt_id,
                                (None, execution.updated_at),
                                disarm_deadline,
                            ),
                        )
                        .await,
                        Ok(Ok(true))
                    );
                    if disarmed {
                        cancel_guard.defuse();
                    } else {
                        let fallback_deadline =
                            tokio::time::Instant::now() + self.budgets.post_cleanup_store_write;
                        let confirmed = matches!(
                            tokio::time::timeout_at(
                                fallback_deadline,
                                self.store.mark_failed_create_sandbox_deleting_for_cleanup(
                                    sandbox_uuid,
                                    execution.generation,
                                    activation_attempt_id,
                                    request.restore_lease_token,
                                    fallback_deadline,
                                ),
                            )
                            .await,
                            Ok(Ok(crate::store::CleanupDeletingMarkOutcome::MarkedDeleting
                                | crate::store::CleanupDeletingMarkOutcome::AttemptNoLongerEligible
                                | crate::store::CleanupDeletingMarkOutcome::SandboxMissing))
                        );
                        if confirmed {
                            cancel_guard.defuse();
                        } else {
                            tracing::warn!(%sandbox_id, generation = execution.generation, "ambiguous pod create fallback unconfirmed — handing off to cancel guard");
                        }
                    }
                    return Err(SubstrateError::Failed {
                        message: format!("failed to create sandbox pod: {err}"),
                    });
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
        let select_outcome = match tokio::time::timeout(create_budget, async {
            if let Some(err) = init_place_err {
                return Err(err);
            }
            let (pod_ip, binding) = self
                .wait_for_pod_proxy_reachable(
                    request.metric_identity,
                    sandbox_id,
                    PodProxyWaitTarget {
                        pod_name: &pod_name,
                        pod_uid: pod_uid.as_deref(),
                        generation: execution.generation,
                    },
                    "create",
                    phase_deadline,
                )
                .instrument(tracing::info_span!(
                    "substrate.k8s.wait_pod_proxy_reachable",
                    sandbox_id = %sandbox_id,
                    pod_name = %pod_name,
                    namespace = %self.k8s.sandbox_namespace,
                ))
                .await?;
            let binding = if wait_until_ready {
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
                    CommandReadyPod::PreResolved(pod_ip),
                    Some(request.template_ref.template.as_str()),
                )
                .await?
            } else {
                binding
            };
            // Verify and persist the created pod's UID-matched node placement inside
            // `create_budget` before deciding between readiness success and cleanup:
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
            let ex = pod_uid
                .as_deref()
                .map(|u| crate::store::ExpectedExecutionPod(g, execution.pod_fence(), Some(u)));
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
            Ok((binding, nid))
        })
        .await
        {
            Ok(outcome) => outcome,
            Err(_elapsed) => Err(create_ready_timeout_error(self.budgets.create_ready)),
        };
        let binding = match select_outcome {
            Ok((binding, placed_nid)) => {
                if let Some(nid) = placed_nid {
                    active_node_id = Some(nid);
                }
                binding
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
                // Bound the pre-DELETE preserve and absence checks under one
                // shared `preserve_decision` deadline inside the post-budget
                // response margin: `preservable_create_node` and
                // `read_sandbox_pod` can each fall through to an apiserver GET
                // on a cache miss, so sharing one deadline keeps pre-cleanup
                // checks plus `post_cleanup_store_write` plus
                // `failed_create_cleanup` strictly inside
                // `NODE_RPC_TIMEOUT − CREATE_READY_BUDGET`.
                let preserve_deadline = Instant::now() + self.budgets.preserve_decision;
                if create_wait_should_preserve_node_work(&err)
                    && let Ok(Some(node_id)) = tokio::time::timeout_at(
                        preserve_deadline,
                        self.preservable_create_node(sandbox_uuid, &pod_name),
                    )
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
                        command_ready: false,
                    });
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
                    && Instant::now() < preserve_deadline
                    && matches!(
                        tokio::time::timeout_at(
                            preserve_deadline,
                            self.read_sandbox_pod(&pod_name)
                        )
                        .await,
                        Ok(Ok(None))
                    );
                if pod_authoritatively_missing {
                    cancel_guard.mark_cause(CancelCause::NodeMgrUnreachable);
                    return Err(err);
                }
                let bail = |g: CancelGuard, e: SubstrateError| {
                    g.defuse();
                    Err(demote_unconfirmed_failed_create_error(e))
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
                enum PreDeletePlan {
                    RetireAfterDelete(tokio::time::Instant),
                    ExecutionChanged,
                    AlreadyRetired,
                }
                // Verify ownership before issuing DELETE, WITHOUT retiring
                // `sandbox_k8s_executions` yet: the active execution row is the
                // durable cleanup owner that keeps `delete_failed_create_if_unclaimed`
                // from erasing the `sandboxes` row if the pod DELETE times out
                // or fails. Bound the Postgres lock wait inside the transaction
                // (`lower_local_lock_timeout`) so a contended execution-row lock
                // aborts server-side and releases the `sandboxes` row lock before
                // the controller's cleanup runs.
                let pre_check_started = Instant::now();
                let pre_check_budget = self.budgets.post_cleanup_store_write;
                let Some(pre_check_lock_timeout) = bounded_store_lock_timeout(pre_check_budget)
                else {
                    return bail(cancel_guard, err);
                };
                use crate::store::CreatedPodCleanupOwnership as Own;
                let pre_delete_plan = match tokio::time::timeout(pre_check_budget, async {
                    match self
                        .store
                        .check_created_pod_cleanup_ownership(
                            (sandbox_uuid, g, activation_attempt_id),
                            (uid, execution.updated_at),
                            (
                                pre_check_lock_timeout,
                                self.budgets.failed_create_cleanup + pre_check_budget,
                            ),
                        )
                        .await
                    {
                        Ok(Own::Owned(dl)) => Ok(Some(PreDeletePlan::RetireAfterDelete(dl))),
                        Ok(Own::ExecutionChanged) => Ok(Some(PreDeletePlan::ExecutionChanged)),
                        Ok(Own::Unmatched) => {
                            let r = self
                                .store
                                .execution_generation_retired(sandbox_uuid, g, &pod_name)
                                .await;
                            if r.unwrap_or(false) {
                                Ok(Some(PreDeletePlan::AlreadyRetired))
                            } else {
                                Ok(None)
                            }
                        }
                        Err(e) => Err(e),
                    }
                })
                .await
                {
                    Ok(Ok(Some(plan))) => plan,
                    pre_check @ (Ok(Ok(None)) | Ok(Err(_)) | Err(_)) => {
                        if !matches!(pre_check, Ok(Ok(None))) {
                            let disarm_dl = tokio::time::Instant::now() + pre_check_budget;
                            let disarmed = matches!(
                                tokio::time::timeout_at(
                                    disarm_dl,
                                    self.store.disarm_created_pod_attempt(
                                        sandbox_uuid,
                                        g,
                                        activation_attempt_id,
                                        (pod_uid.as_deref(), execution.updated_at),
                                        disarm_dl,
                                    ),
                                )
                                .await,
                                Ok(Ok(true))
                            );
                            if disarmed {
                                tracing::warn!(%sandbox_id, generation = g, "disarmed execution without sandbox lock — handing off pod delete to cancel guard");
                                return Err(demote_unconfirmed_failed_create_error(err));
                            }
                        }
                        let fallback_deadline = tokio::time::Instant::now() + pre_check_budget;
                        let confirmed = matches!(
                            tokio::time::timeout_at(
                                fallback_deadline,
                                self.store.mark_failed_create_sandbox_deleting_for_cleanup(
                                    sandbox_uuid,
                                    g,
                                    activation_attempt_id,
                                    request.restore_lease_token,
                                    fallback_deadline,
                                ),
                            )
                            .await,
                            Ok(Ok(crate::store::CleanupDeletingMarkOutcome::MarkedDeleting
                                | crate::store::CleanupDeletingMarkOutcome::AttemptNoLongerEligible
                                | crate::store::CleanupDeletingMarkOutcome::SandboxMissing))
                        );
                        if confirmed {
                            return bail(cancel_guard, err);
                        }
                        tracing::warn!(%sandbox_id, generation = g, "failed-create deleting fallback unconfirmed — handing off to cancel guard");
                        return Err(demote_unconfirmed_failed_create_error(err));
                    }
                };
                let pre_check_elapsed = pre_check_started.elapsed();
                // Bound the UID-fenced pod `DELETE` (including throttling
                // retries) to `self.budgets.failed_create_cleanup` inside the
                // post-budget response margin (`PRESERVE_DECISION_BUDGET +
                // POST_CLEANUP_STORE_WRITE_BUDGET + FAILED_CREATE_CLEANUP_BUDGET
                // < NODE_RPC_TIMEOUT − CREATE_READY_BUDGET`). `Ok` or `NotFound`
                // means Kubernetes accepted deletion or confirmed absence; only
                // then do we retire the active execution row below.
                enum PodDeleteOutcome {
                    AcceptedOrAbsent,
                    PreconditionFailed,
                    Unconfirmed,
                }
                let now = tokio::time::Instant::now();
                let del_dl = match pre_delete_plan {
                    PreDeletePlan::RetireAfterDelete(dl) if now >= dl => None,
                    PreDeletePlan::RetireAfterDelete(dl) => {
                        Some(dl.min(now + self.budgets.failed_create_cleanup))
                    }
                    _ => Some(now + self.budgets.failed_create_cleanup),
                };
                let pod_delete_outcome = if let Some(dl) = del_dl {
                    match tokio::time::timeout_at(
                        dl,
                        pod_ops::retry_kube_throttling("delete_pod_after_failed_create", || {
                            delete_sandbox_pod_if_uid(&self.k8s, &pod_name, uid)
                        }),
                    )
                    .await
                    {
                        Ok(Ok(())) => PodDeleteOutcome::AcceptedOrAbsent,
                        Ok(Err(delete_err))
                            if classify_fenced_pod_delete_error(&delete_err)
                                == Some(crate::FencedPodDeleteOutcome::NotFound) =>
                        {
                            PodDeleteOutcome::AcceptedOrAbsent
                        }
                        Ok(Err(delete_err))
                            if classify_fenced_pod_delete_error(&delete_err)
                                == Some(crate::FencedPodDeleteOutcome::PreconditionFailed) =>
                        {
                            match crate::support::confirm_delete_conflict_uid(
                                &self.k8s, &pod_name, uid, dl,
                            )
                            .await
                            {
                                crate::support::DeleteConflictCheck::Absent => {
                                    PodDeleteOutcome::AcceptedOrAbsent
                                }
                                crate::support::DeleteConflictCheck::Replaced => {
                                    tracing::warn!(%sandbox_id, %pod_name, error = %delete_err, "created pod UID precondition confirmed replaced after 409");
                                    PodDeleteOutcome::PreconditionFailed
                                }
                                crate::support::DeleteConflictCheck::StillPresentOrInconclusive => {
                                    tracing::warn!(%sandbox_id, %pod_name, error = %delete_err, "DELETE 409 did not confirm pod absence or UID replacement — retaining active execution");
                                    PodDeleteOutcome::Unconfirmed
                                }
                            }
                        }
                        Ok(Err(delete_err)) => {
                            tracing::error!(
                                sandbox_id = %sandbox_id,
                                pod_name = %pod_name,
                                error = %delete_err,
                                "failed to delete sandbox pod during creation cleanup — retaining active execution for reconciliation"
                            );
                            PodDeleteOutcome::Unconfirmed
                        }
                        Err(_) => {
                            tracing::warn!(%sandbox_id, %pod_name, budget_ms = self.budgets.failed_create_cleanup.as_millis(), "timed out deleting pod during creation cleanup");
                            PodDeleteOutcome::Unconfirmed
                        }
                    }
                } else {
                    PodDeleteOutcome::Unconfirmed
                };
                if matches!(pod_delete_outcome, PodDeleteOutcome::Unconfirmed) {
                    if matches!(pre_delete_plan, PreDeletePlan::RetireAfterDelete(_)) {
                        // Leave `cancel_guard` armed to retry UID-fenced DELETE in the background;
                        // counting this handoff in `cancel_tracker` intentionally bounds cleanup load.
                        return Err(demote_unconfirmed_failed_create_error(err));
                    }
                    return bail(cancel_guard, err);
                }
                let preserve_retryable_err =
                    matches!(pod_delete_outcome, PodDeleteOutcome::AcceptedOrAbsent);
                match pre_delete_plan {
                    PreDeletePlan::AlreadyRetired => {
                        if preserve_retryable_err {
                            cancel_guard.defuse();
                            return Err(err);
                        }
                        return bail(cancel_guard, err);
                    }
                    PreDeletePlan::ExecutionChanged => {
                        return bail(cancel_guard, err);
                    }
                    PreDeletePlan::RetireAfterDelete(_) => {
                        let retire_budget = self
                            .budgets
                            .post_cleanup_store_write
                            .saturating_sub(pre_check_elapsed);
                        let Some(retire_lock_timeout) = bounded_store_lock_timeout(retire_budget)
                        else {
                            tracing::warn!(
                                %sandbox_id,
                                generation = g,
                                budget_ms = self.budgets.post_cleanup_store_write.as_millis(),
                                "post-cleanup store write budget exhausted before retiring pod tracking"
                            );
                            return bail(cancel_guard, err);
                        };
                        use crate::store::PodTrackingCleanup as C;
                        let retired = match tokio::time::timeout(retire_budget, async {
                            match self
                                .store
                                .forget_created_pod_tracking(
                                    sandbox_uuid,
                                    g,
                                    activation_attempt_id,
                                    uid,
                                    execution.updated_at,
                                    Some(retire_lock_timeout),
                                )
                                .await
                            {
                                Ok(C::Retired) => Ok(true),
                                Ok(C::ExecutionChanged | C::Deferred(_)) => Ok(false),
                                Ok(C::Unmatched) => {
                                    let r = self
                                        .store
                                        .execution_generation_retired(sandbox_uuid, g, &pod_name)
                                        .await;
                                    Ok(r.unwrap_or(false))
                                }
                                Err(e) => Err(e),
                            }
                        })
                        .await
                        {
                            Ok(Ok(retired)) => retired,
                            Ok(Err(e)) => {
                                tracing::warn!(%sandbox_id, generation = g, error = %e, "failed to retire pod tracking after accepted creation cleanup delete");
                                false
                            }
                            Err(_) => {
                                tracing::warn!(
                                    %sandbox_id,
                                    generation = g,
                                    budget_ms = retire_budget.as_millis(),
                                    "timed out retiring pod tracking after accepted creation cleanup delete"
                                );
                                false
                            }
                        };
                        if retired && preserve_retryable_err {
                            cancel_guard.defuse();
                            return Err(err);
                        }
                        return bail(cancel_guard, err);
                    }
                }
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
            command_ready: true,
        })
    }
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

/// Derive a server-side Postgres `lock_timeout` strictly shorter than `budget`
/// so a contended `FOR UPDATE` aborts on the server with `55P03` and rolls back
/// (releasing any earlier `sandboxes` row lock) before the Rust-side timeout
/// drops the future.
fn bounded_store_lock_timeout(budget: Duration) -> Option<Duration> {
    let budget_ms = u64::try_from(budget.as_millis()).unwrap_or(u64::MAX);
    let scaled_ms = (budget_ms.saturating_mul(3) / 4).min(budget_ms.saturating_sub(1));
    (scaled_ms >= 1).then(|| Duration::from_millis(scaled_ms))
}

/// Collapse every retryable readiness or substrate error to non-retryable
/// [`SubstrateError::Failed`] when failed-create pod cleanup was not confirmed
/// (pod DELETE timed out/failed, or execution tracking could not be retired).
/// Mirrors `on_demand_create_terminal_error` so callers never receive a 503
/// retry that allocates a second `SandboxId` while the first pod can still
/// schedule or run.
fn demote_unconfirmed_failed_create_error(error: SubstrateError) -> SubstrateError {
    match error {
        SubstrateError::Unavailable { message }
        | SubstrateError::KubeApiUnavailable { message }
        | SubstrateError::SandboxNoPod { message }
        | SubstrateError::Unschedulable { message }
        | SubstrateError::NodeSealed { message, .. }
        | SubstrateError::Timeout { message, .. }
        | SubstrateError::RestoreUploadSettling { message }
        | SubstrateError::RestoreSourcePending { message }
        | SubstrateError::RestoreInFlight { message, .. }
        | SubstrateError::SuspendInFlight { message }
        | SubstrateError::NodeDeleteNotAdmitted { message }
        | SubstrateError::ActivationInFlight { message, .. }
        | SubstrateError::AdmissionRejected { message, .. }
        | SubstrateError::Cancelled { message }
        | SubstrateError::LockContention { message } => SubstrateError::Failed {
            message: message
                .strip_suffix("; retry")
                .unwrap_or(&message)
                .to_string(),
        },
        deterministic @ (SubstrateError::Conflict { .. }
        | SubstrateError::FailedPrecondition { .. }
        | SubstrateError::Failed { .. }
        | SubstrateError::NotFound { .. }
        | SubstrateError::InvalidRequest { .. }
        | SubstrateError::RestoreContextUnavailable { .. }
        | SubstrateError::RetainedFilesystemOnlyCopy { .. }
        | SubstrateError::Unsupported { .. }
        | SubstrateError::NodeTombstoned { .. }
        | SubstrateError::EvacuationClaimLost { .. }) => deterministic.demoted_after_side_effect(),
    }
}

#[cfg(test)]
#[path = "create_execution/cleanup_tests.rs"]
mod cleanup_tests;
