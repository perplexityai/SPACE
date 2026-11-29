//! Kubernetes `Node` lookup and `sandbox_k8s_executions` / `sandboxes` node
//! placement persistence for resolved sandbox pods.

use super::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::controllers::substrate::kubernetes) enum NodePlacementObservation {
    Observed(Option<(NodeId, bool)>),
    DeadlineElapsed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::controllers::substrate::kubernetes) enum CompatibleNodePlacementObservation {
    Observed(Option<(NodeId, Option<time::OffsetDateTime>)>),
    DeadlineElapsed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::controllers::substrate::kubernetes) enum UncachedNodeReachability {
    ReachableInternalIp,
    ExistsWithoutInternalIp,
    NotFound,
}

enum NodeLookup<'a> {
    Observed(Option<ResolvedNodePlacement<'a>>),
    DeadlineElapsed,
}

struct ResolvedNodePlacement<'a> {
    node_name: &'a str,
    node: Arc<Node>,
    node_id: NodeId,
    role: SpaceNodeRole,
    address: String,
    instance_id: Option<pplx_space_k8s_node_id::Ec2InstanceId>,
}

impl KubernetesSubstrate {
    /// `retry` states what the calling operation's retry would do; see
    /// [`PlacementRetryDisposition`]. It is a parameter because this helper
    /// serves both `create` (whose retry mints a new sandbox) and
    /// `start`/`wake`/`access` (whose retry converges).
    ///
    /// Shared readiness helpers (`wait_ready`'s `watch_until_pod_ip_assigned`
    /// and `resolve_pod_ip_for_readiness`) serve both `create` readiness and
    /// `wake` readiness and therefore pass `RetryDuplicatesExecution` to demote
    /// DB `LockContention` after pod creation while keeping `Unavailable`
    /// intact: `wake` retries converge, `create_execution` demotes
    /// `Unavailable` in `cleanup_failed_create_pod` only when pod deletion is
    /// not accepted, and `create_join` demotes `Unavailable` at its own
    /// non-cleaning caller boundary.
    pub(in crate::controllers::substrate::kubernetes) async fn remember_pod_node_placement(
        &self,
        sandbox_id: SandboxId,
        pod: &SandboxPodView,
        retry: PlacementRetryDisposition,
    ) -> Result<Option<NodeId>, SubstrateError> {
        self.remember_pod_node_placement_classified(sandbox_id, pod, retry)
            .await
            .map_err(|err| {
                let err = err.into_substrate_error();
                match retry {
                    PlacementRetryDisposition::RetryConverges => err,
                    PlacementRetryDisposition::RetryDuplicatesExecution => {
                        err.demoted_after_side_effect()
                    }
                }
            })
    }

    pub(in crate::controllers::substrate::kubernetes) async fn remember_pod_node_placement_classified(
        &self,
        sandbox_id: SandboxId,
        pod: &SandboxPodView,
        retry: PlacementRetryDisposition,
    ) -> Result<Option<NodeId>, PodNodePlacementError> {
        let NodeLookup::Observed(Some(resolved)) =
            self.lookup_pod_node_placement(pod, None).await?
        else {
            return Ok(None);
        };
        let node_uid = resolved.node.metadata.uid.as_deref().ok_or_else(|| {
            PodNodePlacementError::Substrate(SubstrateError::Failed {
                message: format!("Kubernetes node {} has no metadata.uid", resolved.node_name),
            })
        })?;
        self.store
            .persist_pod_node_placement_after_pod_exists(
                PodNodePlacement {
                    sandbox_id,
                    node_name: resolved.node_name,
                    node_uid,
                    node_id: resolved.node_id,
                    role: resolved.role,
                    address: Some(resolved.address.as_str()),
                    instance_id: resolved.instance_id.as_ref(),
                },
                retry,
            )
            .await
            .map_err(PodNodePlacementError::Substrate)?;
        Ok(Some(resolved.node_id))
    }

    pub(in crate::controllers::substrate::kubernetes) async fn remember_pod_node_placement_if_generation_compatible_pod_uid_classified(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        expected_pod_uid: Option<&str>,
        expected_unrecorded_updated_at: Option<time::OffsetDateTime>,
        pod: &SandboxPodView,
        retry: PlacementRetryDisposition,
    ) -> Result<Option<(NodeId, bool)>, PodNodePlacementError> {
        match self
            .remember_pod_node_placement_if_generation_compatible_pod_uid_until_deadline(
                sandbox_id,
                generation,
                expected_pod_uid,
                expected_unrecorded_updated_at,
                pod,
                None,
                retry,
            )
            .await?
        {
            NodePlacementObservation::Observed(observed) => Ok(observed),
            NodePlacementObservation::DeadlineElapsed => Ok(None),
        }
    }

    pub(in crate::controllers::substrate::kubernetes) async fn remember_pod_node_placement_if_generation_pod_uid_with_node_lookup_deadline(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        expected_pod_uid: Option<&str>,
        pod: &SandboxPodView,
        node_lookup_deadline: Option<Instant>,
        retry: PlacementRetryDisposition,
    ) -> Result<NodePlacementObservation, PodNodePlacementError> {
        match self
            .remember_pod_node_placement_fenced_with_deadlines(
                sandbox_id,
                generation,
                expected_pod_uid,
                None,
                false,
                pod,
                node_lookup_deadline,
                None,
                retry,
            )
            .await?
        {
            CompatibleNodePlacementObservation::Observed(observed) => Ok(
                NodePlacementObservation::Observed(observed.map(|(id, ts)| (id, ts.is_some()))),
            ),
            CompatibleNodePlacementObservation::DeadlineElapsed => {
                Ok(NodePlacementObservation::DeadlineElapsed)
            }
        }
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "generation, expected pod UID, pre-materialization updated_at fence, pod view, deadline, and retry disposition are distinct"
    )]
    pub(in crate::controllers::substrate::kubernetes) async fn remember_pod_node_placement_if_generation_compatible_pod_uid_with_node_lookup_deadline(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        expected_pod_uid: Option<&str>,
        expected_unrecorded_updated_at: Option<time::OffsetDateTime>,
        pod: &SandboxPodView,
        node_lookup_deadline: Option<Instant>,
        retry: PlacementRetryDisposition,
    ) -> Result<CompatibleNodePlacementObservation, PodNodePlacementError> {
        self.remember_pod_node_placement_fenced_with_deadlines(
            sandbox_id,
            generation,
            expected_pod_uid,
            expected_unrecorded_updated_at,
            true,
            pod,
            node_lookup_deadline,
            None,
            retry,
        )
        .await
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "generation, expected pod UID, pre-materialization updated_at fence, pod view, operation deadline, and retry disposition are distinct"
    )]
    pub(in crate::controllers::substrate::kubernetes) async fn remember_pod_node_placement_if_generation_compatible_pod_uid_until_deadline(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        expected_pod_uid: Option<&str>,
        expected_unrecorded_updated_at: Option<time::OffsetDateTime>,
        pod: &SandboxPodView,
        operation_deadline: Option<Instant>,
        retry: PlacementRetryDisposition,
    ) -> Result<NodePlacementObservation, PodNodePlacementError> {
        match self
            .remember_pod_node_placement_fenced_with_deadlines(
                sandbox_id,
                generation,
                expected_pod_uid,
                expected_unrecorded_updated_at,
                true,
                pod,
                operation_deadline,
                operation_deadline,
                retry,
            )
            .await?
        {
            CompatibleNodePlacementObservation::Observed(observed) => Ok(
                NodePlacementObservation::Observed(observed.map(|(id, ts)| (id, ts.is_some()))),
            ),
            CompatibleNodePlacementObservation::DeadlineElapsed => {
                Ok(NodePlacementObservation::DeadlineElapsed)
            }
        }
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "shared helper keeps exact and unrecorded-UID-compatible placement fences aligned across node-lookup and end-to-end deadlines"
    )]
    async fn remember_pod_node_placement_fenced_with_deadlines(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        expected_pod_uid: Option<&str>,
        expected_unrecorded_updated_at: Option<time::OffsetDateTime>,
        allow_unrecorded_pod_uid: bool,
        pod: &SandboxPodView,
        node_lookup_deadline: Option<Instant>,
        operation_deadline: Option<Instant>,
        retry: PlacementRetryDisposition,
    ) -> Result<CompatibleNodePlacementObservation, PodNodePlacementError> {
        if let Some(deadline) = operation_deadline
            && Instant::now() >= deadline
        {
            return Ok(CompatibleNodePlacementObservation::DeadlineElapsed);
        }
        let op = async {
            let resolved = match self
                .lookup_pod_node_placement(pod, node_lookup_deadline)
                .await?
            {
                NodeLookup::Observed(Some(resolved)) => resolved,
                NodeLookup::Observed(None) => {
                    return Ok(CompatibleNodePlacementObservation::Observed(None));
                }
                NodeLookup::DeadlineElapsed => {
                    return Ok(CompatibleNodePlacementObservation::DeadlineElapsed);
                }
            };
            let node_uid = resolved.node.metadata.uid.as_deref().ok_or_else(|| {
                PodNodePlacementError::Substrate(SubstrateError::Failed {
                    message: format!("Kubernetes node {} has no metadata.uid", resolved.node_name),
                })
            })?;
            let placement = PodNodePlacement {
                sandbox_id,
                node_name: resolved.node_name,
                node_uid,
                node_id: resolved.node_id,
                role: resolved.role,
                address: Some(resolved.address.as_str()),
                instance_id: resolved.instance_id.as_ref(),
            };
            let matched = if allow_unrecorded_pod_uid {
                self.store
                    .persist_pod_node_placement_if_generation_compatible_pod_uid_after_pod_exists(
                        placement,
                        generation,
                        expected_pod_uid,
                        expected_unrecorded_updated_at,
                        retry,
                    )
                    .await
            } else {
                self.store
                    .persist_pod_node_placement_if_generation_pod_uid_after_pod_exists(
                        placement,
                        generation,
                        expected_pod_uid,
                        retry,
                    )
                    .await
                    .map(|updated| updated.then_some(time::OffsetDateTime::UNIX_EPOCH))
            }
            .map_err(PodNodePlacementError::Substrate)?;
            Ok(CompatibleNodePlacementObservation::Observed(Some((
                resolved.node_id,
                matched,
            ))))
        };
        match operation_deadline {
            Some(deadline) => match tokio::time::timeout_at(deadline, op).await {
                Ok(result) => result,
                Err(_) => Ok(CompatibleNodePlacementObservation::DeadlineElapsed),
            },
            None => op.await,
        }
    }

    async fn lookup_pod_node_placement<'a>(
        &self,
        pod: &'a SandboxPodView,
        readiness_deadline: Option<Instant>,
    ) -> Result<NodeLookup<'a>, PodNodePlacementError> {
        let Some(node_name) = assigned_pod_node_name(pod) else {
            return Ok(NodeLookup::Observed(None));
        };
        // Watcher-backed cache is the warm path when its Node snapshot already
        // carries `metadata.uid` and `InternalIP`. Fall back to a bounded API
        // GET when the reflector hasn't populated this Node yet or still holds
        // an older address-less snapshot — startup/watch-lag races must not
        // misclassify a live scheduled pod as `NodeUnreachable`.
        let cached_usable_node = self.k8s.caches.node_by_name(node_name).filter(|node| {
            node.metadata.uid.as_deref().is_some() && k8s_node_internal_ip(node).is_some()
        });
        let node = match cached_usable_node {
            Some(node) => node,
            None => {
                let (effective_deadline, caller_clamped_by_phase) =
                    if let Some(outer_deadline) = readiness_deadline {
                        let now = Instant::now();
                        if now >= outer_deadline {
                            return Ok(NodeLookup::DeadlineElapsed);
                        }
                        let get_deadline = now + self.budgets.readiness_pod_get;
                        (
                            outer_deadline.min(get_deadline),
                            outer_deadline <= get_deadline,
                        )
                    } else {
                        (Instant::now() + self.budgets.readiness_pod_get, false)
                    };
                let client = self.k8s.client.clone();
                let get_timeout = self.budgets.readiness_pod_get;
                let owned_node_name = node_name.to_string();
                let coalescer = Arc::clone(&self.k8s.node_get_coalescer);
                let coalesced = self
                    .k8s
                    .node_get_coalescer
                    .primary
                    .join_or_start(
                        owned_node_name.clone(),
                        effective_deadline,
                        move || async move {
                            let flight_seq = coalescer.next_flight_seq();
                            match fetch_node_for_placement(client, &owned_node_name, get_timeout)
                                .await
                            {
                                Ok(fetched) => Ok((flight_seq, std::sync::Arc::new(fetched))),
                                Err(err) => Err((flight_seq, err)),
                            }
                        },
                    )
                    .await;
                match coalesced {
                    Ok(pplx_space_work_coalescer::WorkOutcome::Owned((_, node))) => node,
                    Ok(pplx_space_work_coalescer::WorkOutcome::Joined((_, node)))
                        if k8s_node_internal_ip(&node).is_some() =>
                    {
                        node
                    }
                    Ok(pplx_space_work_coalescer::WorkOutcome::Joined((flight_seq, _))) => {
                        let Some(node) = self
                            .confirm_joined_cold_node_lookup(
                                node_name,
                                flight_seq,
                                readiness_deadline,
                            )
                            .await?
                        else {
                            return Ok(NodeLookup::DeadlineElapsed);
                        };
                        node
                    }
                    Ok(pplx_space_work_coalescer::WorkOutcome::Failed {
                        role: pplx_space_work_coalescer::Role::Joiner,
                        error,
                    }) if matches!(&error.1, PodNodePlacementError::NodeUnreachable(_)) => {
                        let flight_seq = error.0;
                        let Some(node) = self
                            .confirm_joined_cold_node_lookup(
                                node_name,
                                flight_seq,
                                readiness_deadline,
                            )
                            .await?
                        else {
                            return Ok(NodeLookup::DeadlineElapsed);
                        };
                        node
                    }
                    Ok(pplx_space_work_coalescer::WorkOutcome::Failed { error, .. }) => {
                        return Err(error.1.clone());
                    }
                    Err(pplx_space_work_coalescer::JoinError::DeadlineElapsed)
                        if caller_clamped_by_phase =>
                    {
                        tracing::debug!(node_name, "readiness node GET hit phase deadline");
                        return Ok(NodeLookup::DeadlineElapsed);
                    }
                    Err(
                        pplx_space_work_coalescer::JoinError::DeadlineElapsed
                        | pplx_space_work_coalescer::JoinError::RunAbandoned,
                    ) => {
                        tracing::warn!(
                            node_name,
                            timeout_ms = self.budgets.readiness_pod_get.as_millis(),
                            "bounded Kubernetes node GET timed out; failing fast"
                        );
                        return Err(PodNodePlacementError::Substrate(kube_api_unavailable(
                            &format!("failed to query Kubernetes node {node_name}"),
                            format_args!(
                                "node read timed out after {:?}",
                                self.budgets.readiness_pod_get
                            ),
                        )));
                    }
                }
            }
        };
        if node.metadata.uid.as_deref().is_none() {
            return Err(PodNodePlacementError::Substrate(SubstrateError::Failed {
                message: format!("Kubernetes node {node_name} has no metadata.uid"),
            }));
        }
        let role = SpaceNodeRole::Worker;
        let node_id = space_k8s_node_id(node_name, role.as_str());
        let instance_id = k8s_node_instance_id(&node);
        let address = k8s_node_internal_ip(&node).ok_or_else(|| {
            PodNodePlacementError::NodeUnreachable(SubstrateError::Unavailable {
                message: format!(
                    "Kubernetes node {node_name} has no InternalIP; cannot authenticate node-local reconciliation"
                ),
            })
        })?;
        Ok(NodeLookup::Observed(Some(ResolvedNodePlacement {
            node_name,
            node,
            node_id,
            role,
            address,
            instance_id,
        })))
    }

    /// Re-verify a cold `Node` observation for a coalesced joiner whose shared
    /// flight started before this caller arrived (either returning an
    /// address-less `Node` before `InternalIP` was published or a `404`
    /// `NodeUnreachable` before kubelet registered the `Node`). Coalesces per
    /// `(node_name, flight_seq)` so concurrent joiners of the same incomplete
    /// primary flight share one confirmation `GET /api/v1/nodes/{name}`.
    pub(in crate::controllers::substrate::kubernetes) async fn confirm_joined_cold_node_lookup(
        &self,
        node_name: &str,
        flight_seq: u64,
        readiness_deadline: Option<Instant>,
    ) -> Result<Option<std::sync::Arc<Node>>, PodNodePlacementError> {
        let (effective_deadline, caller_clamped_by_phase) =
            if let Some(outer_deadline) = readiness_deadline {
                let now = Instant::now();
                if now >= outer_deadline {
                    return Ok(None);
                }
                let get_deadline = now + self.budgets.readiness_pod_get;
                (
                    outer_deadline.min(get_deadline),
                    outer_deadline <= get_deadline,
                )
            } else {
                (Instant::now() + self.budgets.readiness_pod_get, false)
            };
        let client = self.k8s.client.clone();
        let get_timeout = self.budgets.readiness_pod_get;
        let owned_node_name = node_name.to_string();
        let coalesced = self
            .k8s
            .node_get_coalescer
            .confirm
            .join_or_start(
                (owned_node_name.clone(), flight_seq),
                effective_deadline,
                move || async move {
                    let fetched =
                        fetch_node_for_placement(client, &owned_node_name, get_timeout).await?;
                    Ok(std::sync::Arc::new(fetched))
                },
            )
            .await;
        match coalesced {
            Ok(
                pplx_space_work_coalescer::WorkOutcome::Owned(node)
                | pplx_space_work_coalescer::WorkOutcome::Joined(node),
            ) => Ok(Some(node)),
            Ok(pplx_space_work_coalescer::WorkOutcome::Failed { ref error, .. })
                if matches!(
                    error.as_ref(),
                    PodNodePlacementError::Substrate(
                        SubstrateError::Unavailable { .. } | SubstrateError::Timeout { .. }
                    )
                ) && readiness_deadline.is_some_and(|outer| Instant::now() >= outer) =>
            {
                tracing::debug!(
                    node_name,
                    "readiness node confirmation GET hit phase deadline"
                );
                Ok(None)
            }
            Ok(pplx_space_work_coalescer::WorkOutcome::Failed { error, .. }) => {
                Err((*error).clone())
            }
            Err(pplx_space_work_coalescer::JoinError::DeadlineElapsed)
                if caller_clamped_by_phase =>
            {
                tracing::debug!(
                    node_name,
                    "readiness node confirmation GET hit phase deadline"
                );
                Ok(None)
            }
            Err(
                pplx_space_work_coalescer::JoinError::DeadlineElapsed
                | pplx_space_work_coalescer::JoinError::RunAbandoned,
            ) => {
                tracing::warn!(
                    node_name,
                    timeout_ms = self.budgets.readiness_pod_get.as_millis(),
                    "bounded Kubernetes node confirmation GET timed out; failing fast"
                );
                Err(PodNodePlacementError::Substrate(kube_api_unavailable(
                    &format!("failed to query Kubernetes node {node_name}"),
                    format_args!(
                        "node read timed out after {:?}",
                        self.budgets.readiness_pod_get
                    ),
                )))
            }
        }
    }

    /// Re-check a `Node` directly from the apiserver after a final Pod read on
    /// unfenced no-runtime teardown so a `Node` that acquired an `InternalIP`
    /// concurrently routes through worker cleanup, an existing `Node` still
    /// lacking an `InternalIP` defers teardown rather than deleting a scheduled
    /// pod blindly, and only a `404` `Node` proceeds to direct pod `DELETE`.
    pub(in crate::controllers::substrate::kubernetes) async fn uncached_node_reachability(
        &self,
        node_name: &str,
    ) -> Result<UncachedNodeReachability, SubstrateError> {
        match fetch_node_for_placement(
            self.k8s.client.clone(),
            node_name,
            self.budgets.readiness_pod_get,
        )
        .await
        {
            Ok(node) if k8s_node_internal_ip(&node).is_some() => {
                Ok(UncachedNodeReachability::ReachableInternalIp)
            }
            Ok(_) => Ok(UncachedNodeReachability::ExistsWithoutInternalIp),
            Err(PodNodePlacementError::NodeUnreachable(_)) => {
                Ok(UncachedNodeReachability::NotFound)
            }
            Err(PodNodePlacementError::Substrate(err)) => Err(err),
        }
    }
}

async fn fetch_node_for_placement(
    client: kube::Client,
    node_name: &str,
    get_timeout: Duration,
) -> Result<Node, PodNodePlacementError> {
    let nodes: Api<Node> = Api::all(client);
    let raw_fetched = timeout(get_timeout, nodes.get(node_name))
        .await
        .map_err(|_| {
            tracing::warn!(
                node_name = %node_name,
                timeout_ms = get_timeout.as_millis(),
                "bounded Kubernetes node GET timed out; failing fast"
            );
            PodNodePlacementError::Substrate(kube_api_unavailable(
                &format!("failed to query Kubernetes node {node_name}"),
                format_args!("node read timed out after {get_timeout:?}"),
            ))
        })?;
    raw_fetched.map_err(|err| match err {
        kube::Error::Api(resp) if resp.code == 404 => {
            PodNodePlacementError::NodeUnreachable(SubstrateError::Unavailable {
                message: format!(
                    "Kubernetes node {node_name} no longer exists; cannot preserve node-local sandbox placement"
                ),
            })
        }
        err if is_kube_api_throttling_error(&err) => {
            PodNodePlacementError::Substrate(kube_api_unavailable(
                &format!("failed to query Kubernetes node {node_name}"),
                format_args!("throttling: {err}"),
            ))
        }
        err if super::super::is_transient_kube_read_error(&err) => {
            PodNodePlacementError::Substrate(kube_api_unavailable(
                &format!("failed to query Kubernetes node {node_name}"),
                format_args!("transient failure: {err}"),
            ))
        }
        other => PodNodePlacementError::Substrate(SubstrateError::Failed {
            message: format!("failed to query Kubernetes node {node_name}: {other}"),
        }),
    })
}
