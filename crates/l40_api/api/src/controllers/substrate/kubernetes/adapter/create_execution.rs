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
                // A joined create doesn't own the pod and never runs
                // `cleanup_failed_create_pod`; demote `Unavailable`,
                // `Unschedulable`, `NodeSealed`, `ActivationInFlight`, and DB
                // `LockContention` so `create_sandbox` never surfaces a
                // retryable `503` while the owner's pod remains live (`Timeout`
                // stays untouched for `PodNeverReady` at the substrate layer).
                let demote_joined_create_error = |error: SubstrateError| match error {
                    SubstrateError::Unavailable { message }
                    | SubstrateError::Unschedulable { message }
                    | SubstrateError::NodeSealed { message }
                    | SubstrateError::ActivationInFlight { message, .. } => {
                        SubstrateError::Failed { message }
                    }
                    other => other.demoted_after_side_effect(),
                };
                let fence = self
                    .store
                    .reconcile_activation_fence(
                        sandbox_id,
                        requested_attempt_id,
                        Some(owner_attempt_id),
                        SandboxTransitionTargetState::Started,
                    )
                    .await
                    .map_err(demote_joined_create_error)?;
                let execution = fence.execution;
                let (joined_budget, phase_deadline) =
                    self.budgets.ready_wait_bounds(self.budgets.create_ready);
                let outer_deadline = Instant::now() + joined_budget;
                let binding = tokio::time::timeout_at(outer_deadline, async {
                    let (pod_ip, binding) = self
                        .wait_for_pod_proxy_reachable(
                            request.metric_identity,
                            sandbox_id,
                            PodProxyWaitTarget {
                                pod_name: &execution.pod_name,
                                pod_uid: execution.pod_uid.as_ref().map(PodUid::as_str),
                                generation: execution.generation,
                            },
                            PodProxyWaitPhase::CreateJoin,
                            phase_deadline,
                        )
                        .await
                        .map_err(demote_joined_create_error)?;
                    // A guest that does not answer within the create's wait leaves
                    // the joined create returning the owner's reachable pod as
                    // started, not command-ready, as a create that owns its pod
                    // does. An error here would make the caller delete its sandbox
                    // row, and with it the execution the owner is still starting.
                    if request.wait_until_ready {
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
                            Ok(binding) => Ok(Some(binding)),
                            Err(SubstrateError::Timeout { .. }) => Ok(None),
                            Err(error) => Err(demote_joined_create_error(error)),
                        }
                    } else {
                        Ok(Some(binding))
                    }
                })
                .await
                .map_err(|_| create_ready_timeout_error(joined_budget))??;
                let (expected_pod_uid, expected_unrecorded_updated_at) = match execution
                    .pod_uid
                    .clone()
                {
                    Some(uid) => (Some(uid), None),
                    None => {
                        let current = tokio::time::timeout_at(
                                outer_deadline,
                                self.store.active_execution_status(sandbox_id),
                            )
                            .await
                            .map_err(|_| create_ready_timeout_error(joined_budget))?
                            .map_err(demote_joined_create_error)?
                            .ok_or_else(|| SubstrateError::Failed {
                                message: "joined create lost its active execution before recording node placement"
                                    .to_string(),
                            })?;
                        if current.generation != execution.generation {
                            return Err(SubstrateError::Failed {
                                    message: "joined create execution generation changed before recording node placement"
                                        .to_string(),
                                });
                        }
                        let unrecorded_ts = current.pod_uid.is_none().then_some(current.updated_at);
                        (current.pod_uid, unrecorded_ts)
                    }
                };
                let expected_pod_uid_str = expected_pod_uid.as_ref().map(PodUid::as_str);
                let joined_pod = match self
                    .pod_reflector_watch_healthy()
                    .then(|| self.lookup_sandbox_pod(&execution.pod_name))
                    .flatten()
                {
                    Some(pod)
                        if assigned_pod_node_name(&pod).is_some()
                            && expected_pod_uid_str.is_none_or(|uid| pod.uid() == Some(uid)) =>
                    {
                        Some(pod)
                    }
                    _ => match self
                        .fetch_sandbox_pod_until_deadline(
                            &execution.pod_name,
                            outer_deadline,
                            "failed to query joined create pod",
                        )
                        .await
                        .map_err(demote_joined_create_error)?
                    {
                        pod_ops::PodGet::Observed(pod) => pod.filter(|pod| {
                            expected_pod_uid_str.is_none_or(|uid| pod.uid() == Some(uid))
                        }),
                        pod_ops::PodGet::DeadlineElapsed => {
                            return Err(create_ready_timeout_error(joined_budget));
                        }
                    },
                }
                .ok_or_else(|| SubstrateError::Failed {
                    message:
                        "joined create reached readiness but its pod disappeared or was replaced"
                            .to_string(),
                })?;
                let joined_expected_pod_uid = expected_pod_uid_str.or_else(|| joined_pod.uid());
                let active_node_id = match self
                    .remember_pod_node_placement_if_generation_compatible_pod_uid_until_deadline(
                        sandbox_uuid,
                        execution.generation,
                        joined_expected_pod_uid,
                        expected_unrecorded_updated_at,
                        &joined_pod,
                        Some(outer_deadline),
                        PlacementRetryDisposition::RetryDuplicatesExecution,
                    )
                    .await
                {
                    Ok(pod_ops::NodePlacementObservation::Observed(Some((node_id, true)))) => {
                        node_id
                    }
                    Ok(pod_ops::NodePlacementObservation::Observed(Some((_, false)))) => {
                        return Err(SubstrateError::Failed {
                            message: "joined create lost its execution fence before recording node placement"
                                .to_string(),
                        });
                    }
                    Ok(pod_ops::NodePlacementObservation::DeadlineElapsed) => {
                        return Err(create_ready_timeout_error(joined_budget));
                    }
                    Ok(pod_ops::NodePlacementObservation::Observed(None)) => {
                        return Err(SubstrateError::Failed {
                            message: "joined create pod has no registered node placement"
                                .to_string(),
                        });
                    }
                    Err(err) => {
                        return Err(demote_joined_create_error(err.into_substrate_error()));
                    }
                };
                return Ok(CreateExecutionOutcome {
                    lease_completion: None,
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
        let (pod, created_pod_uid) = match create_sandbox_pod(&self.k8s, pod_request)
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
                cancel_guard.arm(self.k8s.clone(), self.store.clone(), pod_uid.clone());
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

        // Cap post-`POST` placement and readiness waits at the ALB-aware
        // budget. Start the clock before post-create metadata/node-GET work so
        // a cold `GET /api/v1/nodes/{name}` shares `phase_deadline` instead of
        // stacking a separate `readiness_pod_get` window ahead of `create_ready`.
        let (create_budget, phase_deadline) =
            self.budgets.ready_wait_bounds(self.budgets.create_ready);
        let outer_deadline = Instant::now() + create_budget;

        let pod_uid = pod.uid().map(str::to_owned);
        let pod_ip = match assigned_pod_ip(&pod) {
            Ok(ip) => ip,
            Err(err) => {
                return Err(self
                    .cleanup_failed_create_pod(
                        sandbox_id,
                        &pod_name,
                        created_pod_uid.as_ref(),
                        execution.generation,
                        activation_attempt_id,
                        cancel_guard,
                        err,
                    )
                    .await);
            }
        };
        let phase = normalize_pod_phase(pod.phase().map(str::to_owned), "pending");

        let pod_ip_string = pod_ip.map(|ip| ip.to_string());
        let metadata_fenced = match tokio::time::timeout_at(
            outer_deadline,
            self.store.persist_pod_metadata(
                sandbox_uuid,
                execution.generation,
                pod_uid.as_deref(),
                pod_ip_string.as_deref(),
                pod.client_id().as_ref(),
            ),
        )
        .await
        {
            Ok(Ok(Some(store::ActiveExecutionState::Suspended)) | Ok(None)) => {
                return Err(self
                    .cleanup_failed_create_pod(
                        sandbox_id,
                        &pod_name,
                        created_pod_uid.as_ref(),
                        execution.generation,
                        activation_attempt_id,
                        cancel_guard,
                        SubstrateError::Failed {
                            message:
                                "created sandbox pod lost its execution fence before recording pod metadata"
                                    .to_string(),
                        },
                    )
                    .await);
            }
            Ok(Ok(Some(_))) => true,
            Ok(Err(err)) => {
                tracing::warn!(
                    sandbox_id = %sandbox_id,
                    generation = execution.generation,
                    error = %err,
                    "failed to persist Kubernetes pod metadata after pod create"
                );
                false
            }
            Err(_) => {
                tracing::warn!(
                    sandbox_id = %sandbox_id,
                    generation = execution.generation,
                    "persisting Kubernetes pod metadata after pod create hit create deadline"
                );
                return Err(self
                    .cleanup_failed_create_pod(
                        sandbox_id,
                        &pod_name,
                        created_pod_uid.as_ref(),
                        execution.generation,
                        activation_attempt_id,
                        cancel_guard,
                        create_ready_timeout_error(create_budget),
                    )
                    .await);
            }
        };

        let mut active_node_id = if metadata_fenced {
            let unrecorded_ts = if pod_uid.is_none() {
                self.store
                    .active_execution_status(sandbox_uuid)
                    .await
                    .ok()
                    .flatten()
                    .filter(|r| r.generation == execution.generation && r.pod_uid.is_none())
                    .map(|r| r.updated_at)
            } else {
                None
            };
            match self
                .remember_pod_node_placement_if_generation_compatible_pod_uid_until_deadline(
                    sandbox_uuid,
                    execution.generation,
                    pod_uid.as_deref(),
                    unrecorded_ts,
                    &pod,
                    Some(phase_deadline),
                    PlacementRetryDisposition::RetryDuplicatesExecution,
                )
                .await
            {
                Ok(pod_ops::NodePlacementObservation::Observed(Some((node_id, true)))) => {
                    Some(node_id)
                }
                Ok(pod_ops::NodePlacementObservation::Observed(Some((_, false)))) => {
                    return Err(self
                        .cleanup_failed_create_pod(
                            sandbox_id,
                            &pod_name,
                            created_pod_uid.as_ref(),
                            execution.generation,
                            activation_attempt_id,
                            cancel_guard,
                            SubstrateError::Failed {
                                message:
                                    "created sandbox pod lost its execution fence before recording node placement"
                                        .to_string(),
                            },
                        )
                        .await);
                }
                Ok(
                    pod_ops::NodePlacementObservation::Observed(None)
                    | pod_ops::NodePlacementObservation::DeadlineElapsed,
                ) => None,
                Err(err) => {
                    return Err(self
                        .cleanup_failed_create_pod(
                            sandbox_id,
                            &pod_name,
                            created_pod_uid.as_ref(),
                            execution.generation,
                            activation_attempt_id,
                            cancel_guard,
                            err.into_substrate_error(),
                        )
                        .await);
                }
            }
        } else {
            None
        };

        let wait_until_ready = request.wait_until_ready;
        let select_outcome = match tokio::time::timeout_at(outer_deadline, async {
            let (pod_ip, binding) = self
                .wait_for_pod_proxy_reachable(
                    request.metric_identity,
                    sandbox_id,
                    PodProxyWaitTarget {
                        pod_name: &pod_name,
                        pod_uid: pod_uid.as_deref(),
                        generation: execution.generation,
                    },
                    PodProxyWaitPhase::Create,
                    phase_deadline,
                )
                .instrument(tracing::info_span!(
                    "substrate.k8s.wait_pod_proxy_reachable",
                    sandbox_id = %sandbox_id,
                    pod_name = %pod_name,
                    namespace = %self.k8s.sandbox_namespace,
                ))
                .await?;
            if wait_until_ready {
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
                .await
            } else {
                Ok(binding)
            }
        })
        .await
        {
            Ok(outcome) => outcome,
            Err(_elapsed) => Err(create_ready_timeout_error(create_budget)),
        };
        let binding = match select_outcome {
            Ok(binding) => binding,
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
                // Share one `preserve_decision` deadline across both the
                // preserve check and the pre-`DELETE` absence check below so
                // total post-readiness work stays bounded by
                // `PRESERVE_DECISION_BUDGET + FAILED_CREATE_CLEANUP_BUDGET +
                // POST_CLEANUP_STORE_WRITE_BUDGET` inside the post-budget
                // response margin.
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
                    if tokio::time::timeout(
                        self.budgets.post_cleanup_store_write,
                        self.store.release_activation_attempt_best_effort(
                            sandbox_id,
                            execution.generation,
                            activation_attempt_id,
                        ),
                    )
                    .await
                    .is_err()
                    {
                        tracing::warn!(
                            sandbox_id = %sandbox_id,
                            generation = execution.generation,
                            %activation_attempt_id,
                            budget_ms = self.budgets.post_cleanup_store_write.as_millis(),
                            "timed out releasing activation attempt after preserving started-on-node pod; lease expiry will allow recovery"
                        );
                    }
                    return Ok(CreateExecutionOutcome {
                        lease_completion: None,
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
                            self.read_sandbox_pod(&pod_name),
                        )
                        .await,
                        Ok(Ok(None))
                    );
                if pod_authoritatively_missing {
                    cancel_guard.mark_cause(CancelCause::NodeMgrUnreachable);
                    return Err(err);
                }
                // Bound the UID-fenced pod `DELETE` (including throttling
                // retries) to `self.budgets.failed_create_cleanup` and the
                // subsequent Postgres execution/lease updates to
                // `self.budgets.post_cleanup_store_write` inside the post-budget
                // response margin (`NODE_RPC_TIMEOUT − CREATE_READY_BUDGET −
                // PRESERVE_DECISION_BUDGET`). If either deadline expires before
                // cleanup retirement is confirmed, `cleanup_failed_create_pod`
                // treats cleanup as unconfirmed, keeps execution tracking
                // (`active = TRUE`), and demotes retryable errors so
                // `create_sandbox` does not delete the `sandboxes` row under a
                // potentially live pod.
                return Err(self
                    .cleanup_failed_create_pod(
                        sandbox_id,
                        &pod_name,
                        created_pod_uid.as_ref(),
                        execution.generation,
                        activation_attempt_id,
                        cancel_guard,
                        err,
                    )
                    .await);
            }
        };

        let initial_placement = "on_node";
        let initial_lifecycle = match phase.as_str() {
            "failed" => "failed",
            _ => "started",
        };

        // The reflector watch and the per-pod watch used by
        // `wait_for_pod_proxy_reachable` are independent streams, so the
        // reflector cache may briefly lag the scheduler-binding MODIFIED
        // event. We are at the post-readiness step, so the pod must have
        // been bound to a node by now; if the cache still shows it as
        // unscheduled, that is definitive evidence of a stale cache and
        // we must fall back to an authoritative GET. Without this check,
        // a stale cache hit would leave `active_node_id` as `None` and the
        // caller's `UPDATE sandboxes SET active_node_id = $3` would clear
        // the placement that the watch already persisted to the DB.
        let post_create_pod = match self
            .pod_reflector_watch_healthy()
            .then(|| self.lookup_sandbox_pod(&pod_name))
            .flatten()
        {
            Some(pod)
                if assigned_pod_node_name(&pod).is_some()
                    && pod_uid.as_deref().is_none_or(|uid| pod.uid() == Some(uid)) =>
            {
                Some(pod)
            }
            _ => match self
                .fetch_sandbox_pod_until_deadline(
                    &pod_name,
                    outer_deadline,
                    "failed to query created sandbox pod placement",
                )
                .await
            {
                Ok(pod_ops::PodGet::Observed(Some(pod)))
                    if pod_uid.as_deref().is_some_and(|uid| pod.uid() != Some(uid)) =>
                {
                    cancel_guard.defuse();
                    self.store
                        .release_activation_attempt_best_effort(
                            sandbox_id,
                            execution.generation,
                            activation_attempt_id,
                        )
                        .await;
                    return Err(SubstrateError::Failed {
                        message: "created sandbox pod was replaced before recording node placement"
                            .to_string(),
                    });
                }
                Ok(pod_ops::PodGet::Observed(Some(pod))) => Some(pod),
                Ok(pod_ops::PodGet::Observed(None)) => {
                    return Err(self
                        .cleanup_failed_create_pod(
                            sandbox_id,
                            &pod_name,
                            created_pod_uid.as_ref(),
                            execution.generation,
                            activation_attempt_id,
                            cancel_guard,
                            SubstrateError::Failed {
                                message:
                                    "created sandbox pod disappeared before recording node placement"
                                        .to_string(),
                            },
                        )
                        .await);
                }
                Ok(pod_ops::PodGet::DeadlineElapsed) => {
                    return Err(self
                        .cleanup_failed_create_pod(
                            sandbox_id,
                            &pod_name,
                            created_pod_uid.as_ref(),
                            execution.generation,
                            activation_attempt_id,
                            cancel_guard,
                            create_ready_timeout_error(create_budget),
                        )
                        .await);
                }
                Err(err) => {
                    return Err(self
                        .cleanup_failed_create_pod(
                            sandbox_id,
                            &pod_name,
                            created_pod_uid.as_ref(),
                            execution.generation,
                            activation_attempt_id,
                            cancel_guard,
                            err,
                        )
                        .await);
                }
            },
        };
        if let Some(pod) = post_create_pod {
            if !metadata_fenced {
                match tokio::time::timeout_at(
                    outer_deadline,
                    self.store.persist_watched_pod_metadata(
                        sandbox_uuid,
                        execution.generation,
                        pod_uid.as_deref(),
                        None,
                        pod_uid.as_deref(),
                        pod.pod_ip(),
                        pod.client_id().as_ref(),
                    ),
                )
                .await
                {
                    Ok(Ok(
                        store::ConditionalPodMetadataWrite::NoActiveGeneration
                        | store::ConditionalPodMetadataWrite::ObservedMetadataChanged
                        | store::ConditionalPodMetadataWrite::Suspended,
                    )) => {
                        return Err(self
                            .cleanup_failed_create_pod(
                                sandbox_id,
                                &pod_name,
                                created_pod_uid.as_ref(),
                                execution.generation,
                                activation_attempt_id,
                                cancel_guard,
                                SubstrateError::Failed {
                                    message:
                                        "created sandbox pod lost its execution fence before recording node placement"
                                            .to_string(),
                                },
                            )
                            .await);
                    }
                    Ok(Ok(
                        store::ConditionalPodMetadataWrite::Written(_)
                        | store::ConditionalPodMetadataWrite::Unchanged(_),
                    )) => {}
                    Ok(Err(err)) => {
                        tracing::warn!(
                            sandbox_id = %sandbox_id,
                            generation = execution.generation,
                            error = %err,
                            "failed to backfill Kubernetes pod metadata before post-readiness node placement"
                        );
                        return Err(self
                            .cleanup_failed_create_pod(
                                sandbox_id,
                                &pod_name,
                                created_pod_uid.as_ref(),
                                execution.generation,
                                activation_attempt_id,
                                cancel_guard,
                                SubstrateError::Failed {
                                    message: format!(
                                        "failed to persist Kubernetes pod metadata before completing create: {err}"
                                    ),
                                },
                            )
                            .await);
                    }
                    Err(_) => {
                        tracing::warn!(
                            sandbox_id = %sandbox_id,
                            generation = execution.generation,
                            "post-readiness Kubernetes pod metadata backfill hit create deadline"
                        );
                        return Err(self
                            .cleanup_failed_create_pod(
                                sandbox_id,
                                &pod_name,
                                created_pod_uid.as_ref(),
                                execution.generation,
                                activation_attempt_id,
                                cancel_guard,
                                create_ready_timeout_error(create_budget),
                            )
                            .await);
                    }
                }
            }
            let post_unrecorded_ts = if pod_uid.is_none() {
                self.store
                    .active_execution_status(sandbox_uuid)
                    .await
                    .ok()
                    .flatten()
                    .filter(|r| r.generation == execution.generation && r.pod_uid.is_none())
                    .map(|r| r.updated_at)
            } else {
                None
            };
            match self
                .remember_pod_node_placement_if_generation_compatible_pod_uid_until_deadline(
                    sandbox_uuid,
                    execution.generation,
                    pod_uid.as_deref(),
                    post_unrecorded_ts,
                    &pod,
                    Some(outer_deadline),
                    PlacementRetryDisposition::RetryDuplicatesExecution,
                )
                .await
            {
                Ok(pod_ops::NodePlacementObservation::Observed(Some((node_id, true)))) => {
                    active_node_id = Some(node_id);
                }
                Ok(pod_ops::NodePlacementObservation::Observed(Some((_, false)))) => {
                    return Err(self
                        .cleanup_failed_create_pod(
                            sandbox_id,
                            &pod_name,
                            created_pod_uid.as_ref(),
                            execution.generation,
                            activation_attempt_id,
                            cancel_guard,
                            SubstrateError::Failed {
                                message: "created sandbox pod lost its execution fence before recording node placement"
                                    .to_string(),
                            },
                        )
                        .await);
                }
                Ok(pod_ops::NodePlacementObservation::DeadlineElapsed) => {
                    return Err(self
                        .cleanup_failed_create_pod(
                            sandbox_id,
                            &pod_name,
                            created_pod_uid.as_ref(),
                            execution.generation,
                            activation_attempt_id,
                            cancel_guard,
                            create_ready_timeout_error(create_budget),
                        )
                        .await);
                }
                Ok(pod_ops::NodePlacementObservation::Observed(None)) => {}
                Err(err) => {
                    return Err(self
                        .cleanup_failed_create_pod(
                            sandbox_id,
                            &pod_name,
                            created_pod_uid.as_ref(),
                            execution.generation,
                            activation_attempt_id,
                            cancel_guard,
                            err.into_substrate_error(),
                        )
                        .await);
                }
            }
        }

        cancel_guard.defuse();
        self.store
            .release_activation_attempt_best_effort(
                sandbox_id,
                execution.generation,
                activation_attempt_id,
            )
            .await;
        Ok(CreateExecutionOutcome {
            lease_completion: Some(super::super::super::ActivationLeaseCompletion {
                generation: execution.generation,
                attempt_id: activation_attempt_id,
            }),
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
