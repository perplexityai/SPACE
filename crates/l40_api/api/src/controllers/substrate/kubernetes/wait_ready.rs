use super::store::PlacementRetryDisposition;
use super::support::*;
use super::*;
use pplx_space_api_route::wait_ready_lifecycle_request;

#[derive(Clone, Copy)]
pub(super) enum CommandReadyPod<'a> {
    PreResolved(PodIp),
    /// Preserve the pre-route legacy behavior: resolve the active execution on
    /// each retry without claiming that guest readiness proves route identity.
    ResolveLegacy,
    SelectedRoute {
        route_identity: &'a pplx_space_sbx_mgr_client::proto::SpaceApiRouteIdentity,
        pod_ip: Option<PodIp>,
    },
}

enum PodIpWatchOutcome {
    Assigned((PodIp, PodIpSource), &'static str),
    Ended,
    WatchFailed(SubstrateError),
}

impl KubernetesSubstrate {
    pub(super) async fn worker_client_for_pod_ip(
        &self,
        pod_ip: PodIp,
    ) -> Result<RuntimeClient, ControllerError> {
        let endpoint = Self::endpoint_for_pod_ip(pod_ip, self.k8s.sandbox_proxy_port)
            .map_err(ControllerError::from)?;
        connect_worker(endpoint).await
    }

    /// [`Self::worker_client_for_pod_ip`] on the channel kept for `pod`'s
    /// instance while its connection is open; see
    /// [`super::pod_worker_channels`]. A failed dial fails the same way.
    pub(super) async fn kept_worker_client(
        &self,
        pod: &ResolvedPodInstance,
    ) -> Result<RuntimeClient, ControllerError> {
        let port = self.k8s.sandbox_proxy_port;
        let key = super::pod_worker_channels::PodWorkerKey {
            addr: pod.ip.socket_addr(port),
            pod_uid: pod.pod_uid.clone(),
            generation: pod.generation,
        };
        let pod_ip = pod.ip;
        self.pod_worker_channels
            .client(key, async move {
                let endpoint =
                    Self::endpoint_for_pod_ip(pod_ip, port).map_err(ControllerError::from)?;
                crate::controllers::substrate::connect_worker_watched(endpoint).await
            })
            .await
    }

    /// The kept worker client a runtime or access path hands out for
    /// `sandbox_id`'s resolved `pod`. A Native data-plane request (see
    /// [`crate::controllers::substrate::native_access`]) gets
    /// [`Self::native_kept_worker_client`]; every other caller gets
    /// [`Self::kept_worker_client`], unchanged.
    pub(super) async fn access_kept_worker_client(
        &self,
        sandbox_id: SandboxId,
        pod: &ResolvedPodInstance,
    ) -> Result<RuntimeClient, ControllerError> {
        if crate::controllers::substrate::native_access::active() {
            return self.native_kept_worker_client(sandbox_id, pod).await;
        }
        self.kept_worker_client(pod).await
    }

    /// [`Self::kept_worker_client`] for a Native data-plane request, which
    /// fails over from a pod that does not answer instead of waiting out the
    /// full connect budget on its address.
    ///
    /// A miss first dials once within [`POD_WORKER_FIRST_DIAL_TIMEOUT`]. If
    /// that fails, the sandbox's pod is resolved again: the same instance is
    /// dialed with the full connect budget, as every other caller dials it; a
    /// replacement is dialed at its own address; and no pod returns the first
    /// dial's error, so the caller's recovery path takes over at once. The
    /// client also reports how it used its connection if the request holds it
    /// long; see [`super::super::KeptCallReport`].
    pub(super) async fn native_kept_worker_client(
        &self,
        sandbox_id: SandboxId,
        pod: &ResolvedPodInstance,
    ) -> Result<RuntimeClient, ControllerError> {
        let first = self
            .kept_worker_client_reported(pod, Some(POD_WORKER_FIRST_DIAL_TIMEOUT))
            .await;
        let Err(first_error) = first else {
            return first;
        };
        let current = match self.resolve_pod_instance(sandbox_id).await {
            Ok(Some(current)) => current,
            Ok(None) => {
                pplx_space_grpc_metrics::client_channel_cache("worker-node-api", "pod_gone");
                return Err(first_error);
            }
            Err(_) => return Err(first_error),
        };
        if current.sandbox_restoring {
            // A replacement mid-restore isn't dialed for a user request (see
            // `join_restore_before_dial`); the caller's recovery joins it.
            return Err(first_error);
        }
        if !current.same_instance(pod) {
            pplx_space_grpc_metrics::client_channel_cache("worker-node-api", "pod_moved");
        }
        self.kept_worker_client_reported(&current, None).await
    }

    /// The kept client for `pod`, its miss dialed with the default policy
    /// or, given `first_dial`, once within it; reported as
    /// [`super::super::KeptCallReport`] describes.
    async fn kept_worker_client_reported(
        &self,
        pod: &ResolvedPodInstance,
        first_dial: Option<Duration>,
    ) -> Result<RuntimeClient, ControllerError> {
        let port = self.k8s.sandbox_proxy_port;
        let key = super::pod_worker_channels::PodWorkerKey {
            addr: pod.ip.socket_addr(port),
            pod_uid: pod.pod_uid.clone(),
            generation: pod.generation,
        };
        let pod_ip = pod.ip;
        let (client, handout) = self
            .pod_worker_channels
            .client_with_handout(key, async move {
                let endpoint =
                    Self::endpoint_for_pod_ip(pod_ip, port).map_err(ControllerError::from)?;
                let Some(bound) = first_dial else {
                    return crate::controllers::substrate::connect_worker_watched(endpoint).await;
                };
                // Bounding the attempt from outside, rather than through the
                // endpoint's connect timeout, leaves the kept channel's own
                // redials at the bound every other caller's channel has.
                tokio::time::timeout(
                    bound,
                    crate::controllers::substrate::connect_worker_watched_with(
                        endpoint,
                        pplx_space_common_grpc::GrpcRetryPolicy::none(),
                    ),
                )
                .await
                .unwrap_or_else(|_| {
                    Err(ControllerError::service_unavailable(format!(
                        "node-api not reachable: no connection within {bound:?}"
                    )))
                })
            })
            .await?;
        Ok(client.with_report(handout.kept, handout.connection_age, handout.idle))
    }

    pub(super) fn should_allow_access_recovery(
        sandbox: &Sandbox,
        activity: ExecutionActivityKind,
    ) -> Result<(), ControllerError> {
        if is_dormant_lifecycle(&sandbox.lifecycle)
            && !activity.allows_implicit_wake(&sandbox.auto_lifecycle)
        {
            return Err(
                match sandbox
                    .lifecycle
                    .parse::<pplx_space_sandbox_model::SandboxLifecycle>()
                {
                    Ok(lifecycle) => ControllerError::sandbox_not_running(
                        crate::controllers::SandboxNotRunning {
                            sandbox_id: sandbox.id,
                            lifecycle,
                        },
                        "sandbox is not running",
                    ),
                    Err(_) => ControllerError::new(
                        axum::http::StatusCode::CONFLICT,
                        "sandbox is not running",
                    ),
                },
            );
        }

        if !is_wake_recovery_lifecycle(&sandbox.lifecycle) {
            return Err(ControllerError::service_unavailable(format!(
                "sandbox cannot be recovered while lifecycle is {}",
                sandbox.lifecycle
            )));
        }

        Ok(())
    }

    /// Watch the pod until Kubernetes publishes its IP, sending each view of
    /// it to `observed` once its placement is recorded. A pod other than the
    /// one `target` names is ignored.
    async fn watch_until_pod_ip_assigned(
        &self,
        sandbox_id: SandboxId,
        target: &PodProxyWaitTarget<'_>,
        deadline: Instant,
        observed: &tokio::sync::watch::Sender<Option<SandboxPodView>>,
    ) -> Result<PodIpWatchOutcome, SubstrateError> {
        let PodProxyWaitTarget {
            pod_name,
            generation,
            ..
        } = *target;
        let sandbox_uuid = sandbox_id;
        // Always inspect `sandbox_k8s_executions.pod_uid` even when the caller
        // passed `target.pod_uid = Some(...)`: create-time `persist_pod_metadata`
        // is best-effort (`let _ =`), so a transient DB error leaves `pod_uid`
        // `NULL` in Postgres despite `target.pod_uid` being populated in memory.
        // Capturing `updated_at` whenever the DB row's `pod_uid` is `NULL` lets
        // both `persist_watched_pod_metadata` and `remember_pod_node` fence
        // against a concurrent `reset_to_creating` reuse without rejecting
        // first-UID adoption after a transient create-time persist failure.
        let mut unrecorded_updated_at = self
            .store
            .active_execution_status(sandbox_uuid)
            .await?
            .filter(|r| r.generation == generation && r.pod_uid.is_none())
            .map(|r| r.updated_at);
        let now = Instant::now();
        if now >= deadline {
            return Ok(PodIpWatchOutcome::Ended);
        }
        let pods: Api<Pod> = Api::namespaced(self.k8s.client.clone(), &self.k8s.sandbox_namespace);
        let watch_params = WatchParams::default()
            .fields(&format!("metadata.name={pod_name}"))
            .timeout(POD_IP_WATCH_TIMEOUT_SECS);
        let first_event_deadline = deadline.min(now + self.budgets.readiness_pod_get);
        let stream = match timeout_at(first_event_deadline, pods.watch(&watch_params, "0")).await {
            Ok(Ok(stream)) => stream,
            Ok(Err(err)) => {
                return Ok(PodIpWatchOutcome::WatchFailed(SubstrateError::Failed {
                    message: format!("failed to watch K8s pod: {err}"),
                }));
            }
            Err(_) if Instant::now() >= deadline => return Ok(PodIpWatchOutcome::Ended),
            Err(_) => {
                return Ok(PodIpWatchOutcome::WatchFailed(SubstrateError::Failed {
                    message: format!(
                        "timed out opening K8s pod watch after {:?}",
                        self.budgets.readiness_pod_get
                    ),
                }));
            }
        };
        pin_mut!(stream);
        let mut saw_target_pod = false;

        loop {
            if Instant::now() >= deadline {
                return Ok(PodIpWatchOutcome::Ended);
            }
            // A healthy watch at `resourceVersion="0"` delivers the existing
            // target pod's initial `ADDED` snapshot immediately. Bound only
            // the wait until that first target pod event arrives so a stalled
            // watch falls back to `SettledOnly` polling without cutting off a
            // healthy watch while a `Pending` pod waits for scheduling or boot.
            let event = if saw_target_pod {
                match stream.try_next().await {
                    Ok(Some(event)) => event,
                    Ok(None) => return Ok(PodIpWatchOutcome::Ended),
                    Err(err) => {
                        return Ok(PodIpWatchOutcome::WatchFailed(SubstrateError::Failed {
                            message: format!("failed to watch K8s pod event: {err}"),
                        }));
                    }
                }
            } else {
                match timeout_at(first_event_deadline, stream.try_next()).await {
                    Ok(Ok(Some(event))) => event,
                    Ok(Ok(None)) => return Ok(PodIpWatchOutcome::Ended),
                    Ok(Err(err)) => {
                        return Ok(PodIpWatchOutcome::WatchFailed(SubstrateError::Failed {
                            message: format!("failed to watch K8s pod event: {err}"),
                        }));
                    }
                    Err(_) if Instant::now() >= deadline => return Ok(PodIpWatchOutcome::Ended),
                    Err(_) => {
                        return Ok(PodIpWatchOutcome::WatchFailed(SubstrateError::Failed {
                            message: format!(
                                "timed out waiting for initial K8s pod watch event after {:?}",
                                self.budgets.readiness_pod_get
                            ),
                        }));
                    }
                }
            };

            let pod = match event {
                WatchEvent::Added(pod) | WatchEvent::Modified(pod) => SandboxPodView::from(pod),
                WatchEvent::Deleted(_) => return Ok(PodIpWatchOutcome::Ended),
                WatchEvent::Bookmark(_) => continue,
                WatchEvent::Error(status) => {
                    let message = if status.message.is_empty() {
                        "unknown error".to_string()
                    } else {
                        status.message
                    };
                    return Ok(PodIpWatchOutcome::WatchFailed(SubstrateError::Failed {
                        message: format!("K8s pod watch error: {message}"),
                    }));
                }
            };

            if !target.names(&pod) {
                continue;
            }
            saw_target_pod = true;
            if let Some(message) = unbound_unschedulable_message(&pod) {
                return Ok(PodIpWatchOutcome::WatchFailed(
                    SubstrateError::Unschedulable {
                        message: format!("sandbox pod is unschedulable: {message}"),
                    },
                ));
            }

            let pod_uid = pod.uid().map(str::to_owned);
            let expected_placement_pod_uid = target.pod_uid.or(pod_uid.as_deref());
            let pod_ip = assigned_pod_ip(&pod)?;
            let Some(pod_ip) = pod_ip else {
                match self
                    .remember_pod_node_placement_if_generation_compatible_pod_uid_with_node_lookup_deadline(
                        sandbox_uuid,
                        generation,
                        expected_placement_pod_uid,
                        unrecorded_updated_at,
                        &pod,
                        Some(deadline),
                        PlacementRetryDisposition::RetryDuplicatesExecution,
                    )
                    .await
                {
                    Ok(pod_ops::CompatibleNodePlacementObservation::Observed(Some((
                        _,
                        None,
                    )))) => {
                        return Err(SubstrateError::Failed {
                            message:
                                "sandbox execution was retired or replaced while watching for pod IP"
                                    .to_string(),
                        });
                    }
                    Ok(pod_ops::CompatibleNodePlacementObservation::Observed(Some((
                        _,
                        Some(new_ts),
                    )))) => {
                        if unrecorded_updated_at.is_some() {
                            unrecorded_updated_at = Some(new_ts);
                        }
                    }
                    Ok(_) => {}
                    Err(
                        support::PodNodePlacementError::NodeUnreachable(err)
                        | support::PodNodePlacementError::Substrate(
                            err @ (SubstrateError::Unavailable { .. }
                            | SubstrateError::Timeout { .. }),
                        ),
                    ) => {
                        observed.send_replace(Some(pod.clone()));
                        return Ok(PodIpWatchOutcome::WatchFailed(err));
                    }
                    Err(err) => return Err(err.into_substrate_error()),
                }
                observed.send_replace(Some(pod.clone()));
                continue;
            };

            let pod_ip_string = pod_ip.to_string();
            let metadata_fenced = match self
                .store
                .persist_watched_pod_metadata(
                    sandbox_uuid,
                    generation,
                    target.pod_uid,
                    Some(unrecorded_updated_at),
                    pod_uid.as_deref(),
                    Some(pod_ip_string.as_str()),
                    pod.client_id().as_ref(),
                )
                .await
            {
                Ok(
                    store::ConditionalPodMetadataWrite::NoActiveGeneration
                    | store::ConditionalPodMetadataWrite::ObservedMetadataChanged
                    | store::ConditionalPodMetadataWrite::Suspended,
                ) => {
                    tracing::warn!(
                        sandbox_id = %sandbox_id,
                        generation,
                        "pod metadata write rejected after pod IP assignment: the execution \
                         was retired or replaced mid-flight"
                    );
                    return Err(SubstrateError::Failed {
                        message:
                            "sandbox execution was retired or replaced while watching for pod IP"
                                .to_string(),
                    });
                }
                Ok(
                    store::ConditionalPodMetadataWrite::Written(_)
                    | store::ConditionalPodMetadataWrite::Unchanged(_),
                ) => true,
                Err(err) => {
                    tracing::warn!(
                        sandbox_id = %sandbox_id,
                        generation,
                        error = %err,
                        "failed to persist Kubernetes pod metadata after pod IP assignment"
                    );
                    false
                }
            };
            if metadata_fenced {
                let post_ip_unrecorded_ts = self
                    .store
                    .active_execution_status(sandbox_uuid)
                    .await?
                    .filter(|r| r.generation == generation && r.pod_uid.is_none())
                    .map(|r| r.updated_at);
                match self
                    .remember_pod_node_placement_if_generation_compatible_pod_uid_with_node_lookup_deadline(
                        sandbox_uuid,
                        generation,
                        expected_placement_pod_uid,
                        post_ip_unrecorded_ts,
                        &pod,
                        Some(deadline),
                        PlacementRetryDisposition::RetryDuplicatesExecution,
                    )
                    .await
                {
                    Ok(pod_ops::CompatibleNodePlacementObservation::Observed(Some((
                        _,
                        None,
                    )))) => {
                        return Err(SubstrateError::Failed {
                            message:
                                "sandbox execution was retired or replaced while watching for pod IP"
                                    .to_string(),
                        });
                    }
                    Ok(_) => {}
                    Err(
                        support::PodNodePlacementError::NodeUnreachable(err)
                        | support::PodNodePlacementError::Substrate(
                            err @ (SubstrateError::Unavailable { .. }
                            | SubstrateError::Timeout { .. }),
                        ),
                    ) => {
                        tracing::warn!(
                            sandbox_id = %sandbox_id,
                            generation,
                            error = %err,
                            "deferring node placement recording after pod IP assignment on transient error"
                        );
                    }
                    Err(err) => return Err(err.into_substrate_error()),
                }
            }
            observed.send_replace(Some(pod));

            return Ok(PodIpWatchOutcome::Assigned(
                (pod_ip, PodIpSource::Published),
                "watch",
            ));
        }
    }

    /// The pod IP the pod's node reports for it, once `observed` places the
    /// pod. The node manager reads it from the pod's network namespace when
    /// it allocates the sandbox's network, so the node knows it before
    /// kubelet's status sync publishes the same address. Only an address
    /// reported for this execution generation and the observed pod's UID is
    /// taken, as a candidate the readiness probe must confirm before anything
    /// records it. Only a wait that knows its pod's UID can confirm one.
    async fn node_reported_pod_ip(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        expected_pod_uid: Option<&str>,
        mut observed: tokio::sync::watch::Receiver<Option<SandboxPodView>>,
    ) -> Option<PodIp> {
        let expected_pod_uid = expected_pod_uid?;
        let pod = observed
            .wait_for(|pod| {
                pod.as_ref().is_some_and(|pod| {
                    pod.uid() == Some(expected_pod_uid) && assigned_pod_node_name(pod).is_some()
                })
            })
            .await
            .ok()?
            .clone()?;
        let node_name = assigned_pod_node_name(&pod)?;
        let pod_uid = pod.uid()?;
        let target = NodeApiTarget {
            managed_by: pplx_space_node_model::NodeManagedBy::Kubernetes,
            role: SpaceNodeRole::Worker,
            direct_endpoint: None,
            substrate_node_id: Some(node_name),
        };
        let started_at = Instant::now();
        let mut worker = None;
        loop {
            if worker.is_none()
                && let Ok(endpoint) = self.try_resolve_node_api_endpoint(&target)
            {
                worker = Self::worker_client_at(&endpoint, POD_WORKER_CONNECT_TIMEOUT).await;
            }
            if let Some(client) = worker.as_mut() {
                let state = timeout(
                    POD_WORKER_CONNECT_TIMEOUT,
                    client.sandbox_state(pplx_space_sbx_mgr_client::proto::StateRequest {
                        sandbox_ids: vec![sandbox_id.to_string()],
                    }),
                )
                .await;
                match state {
                    Ok(Ok(response)) => {
                        if let Some(pod_ip) = node_reported_address(
                            response.into_inner().sandboxes,
                            sandbox_id,
                            generation,
                            pod_uid,
                        ) {
                            return Some(pod_ip);
                        }
                    }
                    Ok(Err(_)) | Err(_) => worker = None,
                }
            }
            tokio::time::sleep(start_wait_poll_interval(started_at)).await;
        }
    }

    async fn poll_until_pod_ip_assigned(
        &self,
        sandbox_id: SandboxId,
        target: &PodProxyWaitTarget<'_>,
        deadline: Instant,
    ) -> Result<Option<(PodIp, PodIpSource)>, SubstrateError> {
        let started_at = Instant::now();
        while Instant::now() < deadline {
            if let Some(resolved) = self
                .resolve_pod_ip_for_readiness_poll(sandbox_id, target, deadline)
                .await?
            {
                return Ok(Some(resolved));
            }
            tokio::time::sleep_until(
                deadline.min(Instant::now() + start_wait_poll_interval(started_at)),
            )
            .await;
        }
        Ok(None)
    }

    pub(super) async fn wait_for_pod_ip_assignment(
        &self,
        metric_identity: crate::metrics::sandbox::api::SandboxApiMetricIdentity,
        sandbox_id: SandboxId,
        target: &PodProxyWaitTarget<'_>,
        deadline: Instant,
        phase: PodProxyWaitPhase,
        refusal: Option<&(super::pod_sandbox_rejections::RejectionWait, bool)>,
    ) -> Result<Option<(PodIp, PodIpSource)>, SubstrateError> {
        let PodProxyWaitTarget {
            pod_name,
            pod_uid,
            generation,
        } = *target;
        let started_at = Instant::now();
        let recorded_refusal = || refusal.and_then(|(wait, fail_fast)| wait.recorded(*fail_fast));
        let has_cached_pod_ip = || {
            self.lookup_sandbox_pod(pod_name).is_some_and(|pod| {
                target.names(&pod) && assigned_pod_ip(&pod).ok().flatten().is_some()
            })
        };
        if let Some((wait, _)) = refusal
            && let Some(invalid) = wait.recorded(false)
            && !has_cached_pod_ip()
        {
            return Err(invalid);
        }
        let initial_ip = if let Some(rejection) = recorded_refusal() {
            tokio::select! {
                biased;
                outcome = timeout_at(
                    deadline,
                    self.resolve_pod_ip_for_readiness(sandbox_id, target, deadline),
                ) => match outcome {
                    Ok(Ok(Some(resolved))) => Some(resolved),
                    Ok(Ok(None)) | Ok(Err(_)) | Err(_) => {
                        return Err(recorded_refusal().unwrap_or(rejection));
                    }
                },
                invalid = async {
                    match refusal {
                        Some((wait, _)) => {
                            let invalid = wait.refused(false).await;
                            if has_cached_pod_ip() {
                                std::future::pending().await
                            } else {
                                invalid
                            }
                        }
                        None => std::future::pending().await,
                    }
                } => return Err(invalid),
            }
        } else {
            let resolve = self.resolve_pod_ip_for_readiness(sandbox_id, target, deadline);
            tokio::pin!(resolve);
            let first = tokio::select! {
                biased;
                outcome = &mut resolve => match outcome {
                    Ok(resolved) => Ok(resolved),
                    Err(err) => return Err(recorded_refusal().unwrap_or(err)),
                },
                rejection = async {
                    match refusal {
                        Some((wait, fail_fast)) => wait.refused(*fail_fast).await,
                        None => std::future::pending().await,
                    }
                } => Err(rejection),
            };
            match first {
                Ok(resolved) => resolved,
                Err(rejection) if !has_cached_pod_ip() => return Err(rejection),
                Err(rejection) => match timeout_at(deadline, &mut resolve).await {
                    Ok(Ok(Some(resolved))) => Some(resolved),
                    Ok(Ok(None)) | Ok(Err(_)) | Err(_) => {
                        return Err(recorded_refusal().unwrap_or(rejection));
                    }
                },
            }
        };
        if let Some(resolved) = initial_ip {
            record_pod_ip_ready(metric_identity, sandbox_id, started_at, "cached");
            return Ok(Some(resolved));
        }
        if let Some(rejection) = recorded_refusal() {
            return Err(rejection);
        }
        if Instant::now() >= deadline {
            return Ok(None);
        }

        let raced = async {
            // The pod's node usually reports the address before Kubernetes does;
            // whichever answers first binds the execution.
            let (observed, observed_by_node) = tokio::sync::watch::channel(None);
            // Both waits are large futures; keep them off the caller's stack.
            let watched = Box::pin(
                self.watch_until_pod_ip_assigned(sandbox_id, target, deadline, &observed)
                    .instrument(tracing::info_span!(
                        "substrate.k8s.watch_pod_ip",
                        sandbox_id = %sandbox_id,
                        pod_name = %pod_name,
                        namespace = %self.k8s.sandbox_namespace,
                    )),
            );
            let node_reported = Box::pin(
                self.node_reported_pod_ip(sandbox_id, generation, pod_uid, observed_by_node)
                    .instrument(tracing::info_span!(
                        "substrate.k8s.node_pod_ip",
                        sandbox_id = %sandbox_id,
                    )),
            );
            // Kubernetes' answer: the watch, then polling if the watch ends or fails.
            let kubernetes = Box::pin(async {
                match watched.await {
                    Ok(PodIpWatchOutcome::Assigned(pod_ip, source)) => Ok(Some((pod_ip, source))),
                    Ok(PodIpWatchOutcome::Ended) => {
                        let pod_ip = self
                            .poll_until_pod_ip_assigned(sandbox_id, target, deadline)
                            .instrument(tracing::info_span!(
                                "substrate.k8s.poll_pod_ip",
                                sandbox_id = %sandbox_id,
                                pod_name = %pod_name,
                                namespace = %self.k8s.sandbox_namespace,
                            ))
                            .await?;
                        Ok(pod_ip.map(|pod_ip| (pod_ip, "poll")))
                    }
                    Ok(PodIpWatchOutcome::WatchFailed(err)) => {
                        crate::metrics::sandbox::api::create_step_error(
                            sandbox_id,
                            metric_identity,
                            "fc",
                            None,
                            "execution_watch",
                            "watch_error",
                            Some(phase.as_str()),
                        );
                        tracing::warn!(
                            sandbox_id = %sandbox_id,
                            error = %err,
                            "pod IP watch failed; falling back to polling"
                        );
                        let pod_ip = self
                            .poll_until_pod_ip_assigned(sandbox_id, target, deadline)
                            .instrument(tracing::info_span!(
                                "substrate.k8s.poll_pod_ip",
                                sandbox_id = %sandbox_id,
                                pod_name = %pod_name,
                                namespace = %self.k8s.sandbox_namespace,
                                fallback_reason = "watch_error",
                            ))
                            .await?;
                        Ok(pod_ip.map(|pod_ip| (pod_ip, "poll_after_watch_error")))
                    }
                    Err(err) => Err(err),
                }
            });
            tokio::select! {
                kubernetes = kubernetes => kubernetes,
                Some(pod_ip) = node_reported => {
                    Ok(Some(((pod_ip, PodIpSource::NodeReported), "node")))
                }
            }
        };
        let resolved = tokio::select! {
            biased;
            outcome = timeout_at(deadline, raced) => match outcome {
                Ok(Ok(resolved)) => resolved,
                Err(_) => None,
                Ok(Err(err)) => return Err(recorded_refusal().unwrap_or(err)),
            },
            rejection = async {
                match refusal {
                    Some((refusal, fail_fast)) => refusal.refused(*fail_fast).await,
                    None => std::future::pending().await,
                }
            } => return Err(rejection),
        };
        if let Some((resolved, label)) = resolved {
            record_pod_ip_ready(metric_identity, sandbox_id, started_at, label);
            return Ok(Some(resolved));
        }
        if let Some(rejection) = recorded_refusal() {
            return Err(rejection);
        }
        Ok(None)
    }

    pub(super) async fn wait_for_pod_proxy_reachable(
        &self,
        metric_identity: crate::metrics::sandbox::api::SandboxApiMetricIdentity,
        sandbox_id: SandboxId,
        target: PodProxyWaitTarget<'_>,
        phase: PodProxyWaitPhase,
        // Phase deadline of the enclosing budget-bounded wait (see
        // `ready_phase_deadline`). The configured data-plane timeout is
        // clamped to it so this wait's phase-tagged timeout fires before
        // the outer budget swallows it into a generic phase-less one.
        phase_deadline: Instant,
    ) -> Result<(PodIp, ExecutionBinding), SubstrateError> {
        let started_at = Instant::now();
        let mut connect_attempts = 0u64;
        let deadline =
            (Instant::now() + self.k8s.create_data_plane_ready_timeout).min(phase_deadline);
        let sandbox_id_string = sandbox_id.to_string();

        // A pod whose sandbox the node refuses never gets an IP: kubelet
        // retries it until the wait's deadline. Register before checking the
        // pod's IP so a cached IP (or an uncached IP resolved before a memory
        // refusal fails the wait) wins over a refusal without missing one
        // recorded concurrently. Only cold-create callers subscribe; wake
        // keeps `target.pod_uid` as its identity fence without letting a
        // retained create refusal abort IP resolution for an existing pod.
        let refusal = phase
            .subscribes_create_refusal()
            .then(|| {
                target.pod_uid.map(|pod_uid| {
                    let fail_fast = pplx_space_env_vars::env_flag_var(
                        "SPACE_CREATE_FAIL_FAST_ON_NODE_REJECTION",
                        false,
                    );
                    (self.pod_sandbox_rejections.register(pod_uid), fail_fast)
                })
            })
            .flatten();
        let pod_ip = self
            .wait_for_pod_ip_assignment(
                metric_identity,
                sandbox_id,
                &target,
                deadline,
                phase,
                refusal.as_ref(),
            )
            .instrument(tracing::info_span!(
                "substrate.k8s.wait_pod_ip",
                sandbox_id = %sandbox_id,
                pod_name = %target.pod_name,
                namespace = %self.k8s.sandbox_namespace,
            ))
            .await?;
        drop(refusal);
        let Some((mut pod_ip, mut source)) = pod_ip else {
            record_pod_proxy_wait_timeout(metric_identity, sandbox_id, started_at);
            // Pod never reached scheduled / IP-assigned in the window. No
            // node-mgr probe ran on this path, so the message names only
            // the phase that stalled; the create path's defer-cleanup
            // decision keys off the `Timeout` variant itself, not a
            // node-mgr label.
            let phase = WaitReadyTimeoutPhase::PodNeverReady;
            return Err(SubstrateError::Timeout {
                message: format!(
                    "timed out waiting for sandbox pod to become ready (phase: {phase})"
                ),
                phase: Some(phase),
            });
        };

        loop {
            connect_attempts += 1;
            let connect_started_at = Instant::now();
            let serves = self
                .probe_pod_proxy(sandbox_id, pod_ip, source, &target, deadline)
                .instrument(tracing::info_span!(
                    "substrate.k8s.connect_pod_proxy",
                    sandbox_id = %sandbox_id,
                    pod_ip = %pod_ip,
                    port = self.k8s.sandbox_proxy_port,
                    attempt = connect_attempts,
                ))
                .await
                && timeout_at(
                    deadline,
                    self.record_confirmed(sandbox_id, pod_ip, source, &target),
                )
                .await
                .unwrap_or(Ok(false))?;
            if serves {
                record_pod_proxy_wait_ready(
                    metric_identity,
                    sandbox_id,
                    started_at,
                    connect_started_at,
                );
                return Ok((
                    pod_ip,
                    ExecutionBinding {
                        execution_object_id: target
                            .pod_uid
                            .map(ToOwned::to_owned)
                            .unwrap_or_else(|| sandbox_id_string.clone()),
                        runtime_endpoint: Self::endpoint_for_pod_ip(
                            pod_ip,
                            self.k8s.sandbox_proxy_port,
                        )?,
                        execution_generation: execution_generation_to_u64(target.generation)?,
                    },
                ));
            }

            if Instant::now() >= deadline {
                record_pod_proxy_wait_timeout(metric_identity, sandbox_id, started_at);
                // Pod IP was assigned but no probe through it reached a node
                // serving this execution. Name the phase that stalled and let
                // the `Timeout` variant drive the defer-cleanup decision.
                let phase = WaitReadyTimeoutPhase::ProxyUnreachable;
                return Err(SubstrateError::Timeout {
                    message: format!(
                        "timed out waiting for sandbox pod proxy to become reachable \
                         (phase: {phase})"
                    ),
                    phase: Some(phase),
                });
            }

            // An address that does not serve the target is re-resolved. The
            // recorded address for the target's UID is kept until kubelet
            // publishes another, so after a runtime sandbox is recreated under
            // the same UID the wait binds its new address at kubelet's pace,
            // as without a node report.
            if let Some(current) = self
                .resolve_pod_ip_for_readiness(sandbox_id, &target, deadline)
                .await?
            {
                (pod_ip, source) = current;
            }
            sleep(start_wait_poll_interval(started_at)).await;
        }
    }

    /// Whether the node behind `pod_ip` answers that it serves `target`'s
    /// execution at that address, as [`serves_target`] compares it for
    /// `source`. The address forwards to its node's node-api, so a stale or
    /// reused address reaches a node that does not, or that reports another
    /// address for the execution's current network allocation.
    pub(super) async fn probe_pod_proxy(
        &self,
        sandbox_id: SandboxId,
        pod_ip: PodIp,
        source: PodIpSource,
        target: &PodProxyWaitTarget<'_>,
        deadline: Instant,
    ) -> bool {
        let timeout = START_WAIT_CONNECT_TIMEOUT.min(remaining_ready_window(deadline));
        let Some(mut client) =
            Self::pod_worker_client(pod_ip, self.k8s.sandbox_proxy_port, timeout).await
        else {
            return false;
        };
        node_sandboxes(&mut client, sandbox_id, timeout)
            .await
            .is_some_and(|sandboxes| serves_target(sandboxes, sandbox_id, target, pod_ip, source))
    }

    /// `pod_ip` when it is safe to act on as `target`'s runtime address: a
    /// kubelet-published address as it is, a node-reported one only once the
    /// node behind it affirms the execution (see [`Self::runtime_at`]).
    pub(super) async fn verified_runtime_pod_ip(
        &self,
        sandbox_id: SandboxId,
        (pod_ip, source): (PodIp, PodIpSource),
        target: &PodProxyWaitTarget<'_>,
    ) -> Result<Option<PodIp>, SubstrateError> {
        if source == PodIpSource::Published {
            return Ok(Some(pod_ip));
        }
        let mut client = Self::pod_worker_client(
            pod_ip,
            self.k8s.sandbox_proxy_port,
            START_WAIT_CONNECT_TIMEOUT,
        )
        .await
        .ok_or_else(|| SubstrateError::Failed {
            message: format!(
                "no node answered at the node-reported address {pod_ip} of sandbox {sandbox_id}"
            ),
        })?;
        Self::runtime_at(&mut client, sandbox_id, pod_ip, target).await
    }

    /// `pod_ip` when the worker behind `client` reports `target`'s execution,
    /// `None` when it reports the sandbox elsewhere or not at all (see
    /// [`runtime_answer`]). A worker that does not answer, or does not report
    /// enough to tell, is an error, so a teardown keeps the execution tracked
    /// for retry.
    pub(super) async fn runtime_at(
        client: &mut crate::controllers::substrate::RuntimeClient,
        sandbox_id: SandboxId,
        pod_ip: PodIp,
        target: &PodProxyWaitTarget<'_>,
    ) -> Result<Option<PodIp>, SubstrateError> {
        let answer = node_sandboxes(client, sandbox_id, START_WAIT_CONNECT_TIMEOUT)
            .await
            .map(|sandboxes| runtime_answer(sandboxes, sandbox_id, target, pod_ip));
        match answer {
            Some(RuntimeAnswer::Serves) => Ok(Some(pod_ip)),
            Some(RuntimeAnswer::Elsewhere) => Ok(None),
            Some(RuntimeAnswer::Unconfirmed) | None => Err(SubstrateError::Failed {
                message: format!(
                    "the worker at {pod_ip} did not confirm sandbox {sandbox_id}'s runtime"
                ),
            }),
        }
    }

    /// Whether the execution row records `pod_ip` for `target`, recording a
    /// node-reported address its node has just confirmed. A row a suspend,
    /// retire or newer pod has moved on does not take it.
    async fn record_confirmed(
        &self,
        sandbox_id: SandboxId,
        pod_ip: PodIp,
        source: PodIpSource,
        target: &PodProxyWaitTarget<'_>,
    ) -> Result<bool, SubstrateError> {
        match (source, target.pod_uid) {
            (PodIpSource::Published, _) => Ok(true),
            (PodIpSource::NodeReported, Some(pod_uid)) => {
                self.store
                    .record_confirmed_pod_ip(sandbox_id, target.generation, pod_uid, pod_ip)
                    .await
            }
            (PodIpSource::NodeReported, None) => Ok(false),
        }
    }

    pub(super) async fn poll_until_command_ready(
        &self,
        sandbox_id: SandboxId,
        metric_identity: crate::metrics::sandbox::api::SandboxApiMetricIdentity,
        ready_timeout: Duration,
        pod: CommandReadyPod<'_>,
        // Sandbox template, threaded through only so the
        // `sandbox.api.create.command_ready_timeout` counter can carry a
        // template tag when the create deadline fires. Ignored for non-create
        // operations.
        template: Option<&str>,
    ) -> Result<ExecutionBinding, SubstrateError> {
        let started_at = Instant::now();
        let deadline = started_at + ready_timeout;
        let mut poll_backoff = CommandReadyPollBackoff::new(started_at, deadline);
        let mut node_api_connected_at = None;
        // Tracks whether a pod IP ever resolved, so a deadline that fires
        // with no IP is attributed to `pod_never_ready` rather than to a
        // proxy/guest phase the wait never reached.
        let mut resolved_ip_seen = false;
        // Tracks whether any guest-ready probe returned `Code::Unavailable`.
        // Cascade-amplifier signal: a deadline that fires after a probe
        // genuinely returned gRPC `Unavailable` is the node-mgr-brownout
        // symptom, and the timeout message names node-mgr so callers can
        // classify the failure and route cleanup to the reconciler instead
        // of spawning more cleanup load. TCP connect failures and per-probe
        // deadline misses do NOT set this — they have other dominant causes
        // (e.g. a wedged sbx-mgr) and naming node-mgr for them sends the
        // on-call chasing the wrong service.
        let mut saw_unavailable_probe = false;
        let (
            selected_route_identity,
            mut selected_route_pod_ip,
            pre_resolved_pod_ip,
            resolve_legacy,
        ) = match pod {
            CommandReadyPod::PreResolved(pod_ip) => (None, None, Some(pod_ip), false),
            CommandReadyPod::ResolveLegacy => (None, None, None, true),
            CommandReadyPod::SelectedRoute {
                route_identity,
                pod_ip,
            } => (Some(route_identity), pod_ip, None, false),
        };
        let mut connection: Option<(PodIp, RuntimeClient)> = None;
        let mut selected_pod_resolution_error = None;

        loop {
            if let Some(route_identity) = selected_route_identity
                && selected_route_pod_ip.is_none()
            {
                match self.selected_wake_pod_ip(sandbox_id, route_identity).await {
                    Ok(pod_ip) => {
                        selected_route_pod_ip = pod_ip;
                        selected_pod_resolution_error = None;
                    }
                    Err(SubstrateError::Timeout { message, .. }) => {
                        // A live route remains selected; retry transient
                        // apiserver resolution at the slow cadence through the
                        // caller's readiness deadline. Identity/UID changes
                        // stay terminal and never enter this arm.
                        selected_pod_resolution_error = Some(message);
                    }
                    Err(error) => return Err(error),
                }
            }
            let resolved_pod_ip = if resolve_legacy {
                self.resolve_pod_ip(sandbox_id).await?
            } else {
                selected_route_pod_ip.or(pre_resolved_pod_ip)
            };
            if let Some(pod_ip) = resolved_pod_ip {
                resolved_ip_seen = true;
                if connection
                    .as_ref()
                    .is_none_or(|(connected_ip, _)| *connected_ip != pod_ip)
                {
                    let connect_started_at = Instant::now();
                    let client = Self::pod_worker_client(
                        pod_ip,
                        self.k8s.sandbox_proxy_port,
                        START_WAIT_CONNECT_TIMEOUT.min(remaining_ready_window(deadline)),
                    )
                    .await;
                    if client.is_some() {
                        record_api_wait_ready_latency(
                            sandbox_id,
                            metric_identity,
                            "node_api_connect",
                            "success",
                            connect_started_at,
                            None,
                        );
                    }
                    connection = client.map(|client| (pod_ip, client));
                    if connection.is_none() && selected_route_identity.is_some() {
                        // Before retrying a failed authenticated connection,
                        // revalidate the live Pod UID/IP and selected route.
                        selected_route_pod_ip = None;
                    }
                }
                // A failed TCP connect to the sandbox pod proxy is NOT a
                // node-mgr signal: the proxy can be down because the shim's
                // LaunchSandbox is hung on a wedged sbx-mgr just as easily
                // as on a stuck node-mgr. The deadline classification below
                // reports it as `proxy_unreachable` (via
                // `node_api_connected_at` staying `None`) without naming a
                // service, and the create path's defer-cleanup decision
                // keys off the `Timeout` variant itself.
                let mut reset_connection = false;
                if let Some((_, client)) = connection.as_mut() {
                    if node_api_connected_at.is_none() {
                        node_api_connected_at = Some(Instant::now());
                        record_api_wait_ready_latency(
                            sandbox_id,
                            metric_identity,
                            "node_api_first_connect",
                            "success",
                            started_at,
                            None,
                        );
                        record_api_wait_ready_latency(
                            sandbox_id,
                            metric_identity,
                            "placement",
                            "success",
                            started_at,
                            None,
                        );
                    }

                    let probe_started_at = Instant::now();
                    // No probe outlives the wait's deadline, so a short wait,
                    // such as a Native create's, ends when it says.
                    let probe_timeout =
                        START_WAIT_COMMAND_PROBE_TIMEOUT.min(remaining_ready_window(deadline));
                    let probe = client.spaced_wait_ready(wait_ready_lifecycle_request(
                        SpacedWaitReadyRequest {
                            sandbox_id: sandbox_id.to_string(),
                            timeout: Some(duration_to_proto(probe_timeout)),
                        },
                    ));
                    match timeout(probe_timeout, probe).await {
                        Ok(Ok(_)) => {
                            record_api_wait_ready_latency(
                                sandbox_id,
                                metric_identity,
                                "command_probe",
                                "success",
                                probe_started_at,
                                None,
                            );
                            record_api_wait_ready_latency(
                                sandbox_id,
                                metric_identity,
                                "total",
                                "success",
                                started_at,
                                None,
                            );
                            if let Some(node_api_connected_at) = node_api_connected_at {
                                record_api_wait_ready_latency(
                                    sandbox_id,
                                    metric_identity,
                                    "command_ready_after_placement",
                                    "success",
                                    node_api_connected_at,
                                    Some("placement"),
                                );
                            }
                            if let (Some(route_identity), Some(selected_pod_ip)) =
                                (selected_route_identity, selected_route_pod_ip)
                            {
                                return self
                                    .selected_wake_binding(
                                        sandbox_id,
                                        route_identity,
                                        selected_pod_ip,
                                    )
                                    .await;
                            }
                            let execution = self
                                .store
                                .active_execution_status(sandbox_id)
                                .await?
                                .ok_or_else(|| SubstrateError::Unavailable {
                                message: "sandbox has no active Kubernetes execution".to_string(),
                            })?;
                            return Ok(ExecutionBinding {
                                execution_object_id: execution.pod_name,
                                runtime_endpoint: Self::endpoint_for_pod_ip(
                                    pod_ip,
                                    self.k8s.sandbox_proxy_port,
                                )?,
                                execution_generation: execution_generation_to_u64(
                                    execution.generation,
                                )?,
                            });
                        }
                        Ok(Err(err))
                            if err.code() == Code::FailedPrecondition
                                && (err.message().contains("not started")
                                    || err.message().contains("sandbox is starting")
                                    || err.message().contains("wait for start to complete")) => {}
                        Ok(Err(err)) if err.code() == Code::Unavailable => {
                            saw_unavailable_probe = true;
                            reset_connection = true;
                        }
                        Ok(Err(err)) => {
                            record_api_wait_ready_error(
                                sandbox_id,
                                metric_identity,
                                "command_probe",
                                "grpc_error",
                                grpc_code_tag(err.code()),
                            );
                            return Err(SubstrateError::Failed {
                                message: format!("sandbox failed before start completed: {err}"),
                            });
                        }
                        Err(_) => {
                            // Per-probe deadline elapsed: connected to the
                            // proxy but `spaced_wait_ready` didn't respond
                            // in time. Not a node-mgr signal — the probe
                            // hung rather than returning `Unavailable` — so
                            // the eventual deadline reports `guest_not_ready`
                            // without naming a service.
                            reset_connection = true;
                        }
                    }
                }
                if reset_connection {
                    // Tonic channels reconnect internally. Once a probe fails,
                    // retaining the channel could silently reconnect to a
                    // reassigned Pod IP without rechecking the immutable UID.
                    // Rebuild legacy/pre-resolved transports too, matching the
                    // pre-cache behavior instead of burning the full deadline
                    // on one half-open channel.
                    connection = None;
                    if selected_route_identity.is_some() {
                        selected_route_pod_ip = None;
                    }
                }
            }

            if Instant::now() >= deadline {
                if metric_identity.op == "create" {
                    crate::metrics::sandbox::api::create_command_ready_timeout(
                        sandbox_id, template,
                    );
                }
                let phase = if !resolved_ip_seen {
                    WaitReadyTimeoutPhase::PodNeverReady
                } else if node_api_connected_at.is_none() {
                    WaitReadyTimeoutPhase::ProxyUnreachable
                } else {
                    WaitReadyTimeoutPhase::GuestNotReady
                };
                let mut error = command_ready_timeout_error(phase, saw_unavailable_probe);
                if let (SubstrateError::Timeout { message, .. }, Some(resolution_error)) =
                    (&mut error, selected_pod_resolution_error.as_deref())
                {
                    message.push_str(&format!("; last pod resolution error: {resolution_error}"));
                }
                return Err(error);
            }

            let delay = poll_backoff.next_delay();
            // Recompute after connection/probe handling: either path may have
            // invalidated a previously selected IP in this same iteration.
            // The slow clamp must apply immediately or a brownout produces an
            // uncached Pod GET and several store reads every 250 ms.
            let waiting_for_selected_pod_ip =
                selected_route_identity.is_some() && selected_route_pod_ip.is_none();
            let delay = if waiting_for_selected_pod_ip {
                delay
                    .max(START_WAIT_SLOW_POLL_INTERVAL)
                    .min(deadline.saturating_duration_since(Instant::now()))
            } else {
                delay
            };
            sleep(delay).await;
        }
    }

    pub(super) async fn poll_connected_client_until_command_ready(
        &self,
        client: &mut NodeApiClient,
        sandbox_id: SandboxId,
        metric_identity: crate::metrics::sandbox::api::SandboxApiMetricIdentity,
        ready_timeout: Duration,
        binding: ExecutionBinding,
        template: Option<&str>,
    ) -> Result<ExecutionBinding, SubstrateError> {
        let probes = match Self::probe_connected_client_until_command_ready(
            client,
            sandbox_id,
            metric_identity,
            ready_timeout,
        )
        .await?
        {
            ConnectedCommandReadiness::Ready => return Ok(binding),
            ConnectedCommandReadiness::TimedOut(probes) => probes,
        };
        if metric_identity.op == "create" {
            crate::metrics::sandbox::api::create_command_ready_timeout(sandbox_id, template);
        }
        // The caller reached the node for the adoption's setup and Wake, so
        // the timeout names the guest's phase. A probe that could not reach
        // the node also ends in `DeadlineExceeded`; the warning carries what
        // the probes returned. Keep it out of the message: a transport
        // signature there would make the timeout reclaimable and spend
        // another readiness budget on the same pod.
        tracing::warn!(
            sandbox_id = %sandbox_id,
            deadline_exceeded_probes = probes.deadline_exceeded,
            last_probe_code = ?probes.last_status.as_ref().map(tonic::Status::code),
            last_probe_message = probes.last_status.as_ref().map(tonic::Status::message),
            "pooled sandbox command readiness wait timed out"
        );
        Err(command_ready_timeout_error(
            WaitReadyTimeoutPhase::GuestNotReady,
            probes.saw_unavailable,
        ))
    }

    /// Probes the connected node until the guest reports command readiness
    /// or `ready_timeout` passes. Starts no probe once the deadline has
    /// passed: one with no budget left would end before it reached the node.
    pub(super) async fn probe_connected_client_until_command_ready(
        client: &mut NodeApiClient,
        sandbox_id: SandboxId,
        metric_identity: crate::metrics::sandbox::api::SandboxApiMetricIdentity,
        ready_timeout: Duration,
    ) -> Result<ConnectedCommandReadiness, SubstrateError> {
        let started_at = Instant::now();
        let deadline = started_at + ready_timeout;
        let mut poll_backoff = CommandReadyPollBackoff::new(started_at, deadline);
        let node_api_connected_at = Instant::now();
        let mut probes = SwallowedCommandProbes::default();

        record_api_wait_ready_latency(
            sandbox_id,
            metric_identity,
            "node_api_first_connect",
            "success",
            started_at,
            None,
        );
        record_api_wait_ready_latency(
            sandbox_id,
            metric_identity,
            "placement",
            "success",
            started_at,
            None,
        );

        loop {
            let probe_started_at = Instant::now();
            if probe_started_at >= deadline {
                return Ok(ConnectedCommandReadiness::TimedOut(probes));
            }

            let probe_timeout = (START_WAIT_COMMAND_PROBE_TIMEOUT
                + START_WAIT_COMMAND_PROBE_CLIENT_MARGIN)
                .min(deadline.saturating_duration_since(probe_started_at));
            let mut worker_client = RetryingWorkerApiClient::new(client);
            let probe = worker_client.spaced_wait_ready_with_metadata(
                wait_ready_lifecycle_request(SpacedWaitReadyRequest {
                    sandbox_id: sandbox_id.to_string(),
                    timeout: Some(duration_to_proto(START_WAIT_COMMAND_PROBE_TIMEOUT)),
                }),
                probe_timeout,
            );
            match timeout(probe_timeout, probe).await {
                Ok(Ok(_)) => {
                    record_api_wait_ready_latency(
                        sandbox_id,
                        metric_identity,
                        "command_probe",
                        "success",
                        probe_started_at,
                        None,
                    );
                    record_api_wait_ready_latency(
                        sandbox_id,
                        metric_identity,
                        "total",
                        "success",
                        started_at,
                        None,
                    );
                    record_api_wait_ready_latency(
                        sandbox_id,
                        metric_identity,
                        "command_ready_after_placement",
                        "success",
                        node_api_connected_at,
                        Some("placement"),
                    );
                    return Ok(ConnectedCommandReadiness::Ready);
                }
                Ok(Err(err))
                    if err.code() == Code::FailedPrecondition
                        && (err.message().contains("not started")
                            || err.message().contains("sandbox is starting")
                            || err.message().contains("wait for start to complete")) =>
                {
                    probes.last_status = Some(err);
                }
                Ok(Err(err)) if err.code() == Code::Unavailable => {
                    probes.saw_unavailable = true;
                    probes.last_status = Some(err);
                }
                // Not ready yet, like the outer timeout below: the readiness
                // deadline, not one probe, decides when the guest has failed
                // to start. Three sources end a probe this way: the client's
                // per-probe deadline, which ends a probe for a guest that is
                // not ready because the node keeps waiting for it; the
                // retrying client running out of its budget while the node
                // refuses connections; and the node's own expired wait.
                Ok(Err(err)) if err.code() == Code::DeadlineExceeded => {
                    probes.deadline_exceeded += 1;
                    probes.last_status = Some(err);
                }
                Ok(Err(err)) => {
                    record_api_wait_ready_error(
                        sandbox_id,
                        metric_identity,
                        "command_probe",
                        "grpc_error",
                        grpc_code_tag(err.code()),
                    );
                    return Err(SubstrateError::Failed {
                        message: format!("sandbox failed before start completed: {err}"),
                    });
                }
                // The same bound as the client's deadline, which usually
                // fires first.
                Err(_) => probes.deadline_exceeded += 1,
            }

            sleep(poll_backoff.next_delay()).await;
        }
    }

    pub(super) async fn ensure_active_execution_pod_proxy_reachable(
        &self,
        metric_identity: crate::metrics::sandbox::api::SandboxApiMetricIdentity,
        sandbox_id: SandboxId,
        // Forwarded to `wait_for_pod_proxy_reachable`; see its doc.
        phase_deadline: Instant,
    ) -> Result<(), SubstrateError> {
        let execution = self
            .store
            .active_execution_status(sandbox_id)
            .await?
            .ok_or_else(|| SubstrateError::Unavailable {
                message: "sandbox has no active Kubernetes execution".to_string(),
            })?;

        if execution.pod_ip.is_some() {
            return Ok(());
        }

        self.wait_for_pod_proxy_reachable(
            metric_identity,
            sandbox_id,
            PodProxyWaitTarget {
                pod_name: &execution.pod_name,
                pod_uid: execution.pod_uid.as_ref().map(PodUid::as_str),
                generation: execution.generation,
            },
            PodProxyWaitPhase::Wake,
            phase_deadline,
        )
        .instrument(tracing::info_span!(
            "substrate.k8s.wait_wake_pod_proxy_reachable",
            sandbox_id = %sandbox_id,
            pod_name = %execution.pod_name,
            namespace = %self.k8s.sandbox_namespace,
        ))
        .await?;
        Ok(())
    }
}

/// How [`KubernetesSubstrate::probe_connected_client_until_command_ready`]
/// ended.
pub(super) enum ConnectedCommandReadiness {
    Ready,
    /// The readiness deadline passed first.
    TimedOut(SwallowedCommandProbes),
}

/// What the readiness probes the poll swallowed returned, for the warning at
/// the deadline. A node that stops answering and a guest that never reports
/// both end every probe at its deadline, which the timeout's phase cannot
/// tell apart.
#[derive(Debug, Default)]
pub(super) struct SwallowedCommandProbes {
    /// See `poll_until_command_ready`: set only by a probe that genuinely
    /// returned gRPC `Unavailable`, so the timeout message names node-mgr
    /// only when a probe actually implicated it.
    pub(super) saw_unavailable: bool,
    /// Probes that ended in `DeadlineExceeded`, counting those the outer
    /// timeout ended without a status.
    pub(super) deadline_exceeded: usize,
    /// The latest status a probe returned.
    pub(super) last_status: Option<tonic::Status>,
}

mod runtime_probe;
pub(super) use runtime_probe::{
    PodProxyWaitPhase, PodProxyWaitTarget, RuntimeAnswer, node_sandboxes, runtime_answer,
};
use runtime_probe::{node_reported_address, serves_target};

#[cfg(test)]
mod node_reported_address_tests;
