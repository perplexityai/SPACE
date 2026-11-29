//! Unfenced teardown resolution, bound-node runtime verification, and
//! generation-scoped post-teardown cleanup.

use super::*;
use crate::controllers::substrate::kubernetes::pod_ops::{
    UncachedNodeReachability, UnfencedPodResolution, retry_kube_throttling,
};
use crate::controllers::substrate::kubernetes::support::{
    NoReachableRuntimeDeleteFence, NoRuntimeNodeCheck,
};
use crate::controllers::substrate::kubernetes::wait_ready::node_sandboxes;
use pplx_space_sbx_mgr_client::proto::SandboxLifecycleState;

pub(super) struct UnfencedLiveTarget {
    pub(super) generation: i64,
    pub(super) pod_name: PodName,
    pub(super) pod_uid: Option<PodUid>,
    pub(super) tracked_pod_uid: Option<PodUid>,
    pub(super) tracked_updated_at: Option<time::OffsetDateTime>,
}

#[derive(Default)]
pub(super) struct UnfencedAbsentTarget {
    pub(super) checked_generation: Option<i64>,
    pub(super) checked_pod_name: Option<String>,
    pub(super) checked_pod_uid: Option<PodUid>,
    pub(super) checked_updated_at: Option<time::OffsetDateTime>,
    pub(super) retire_checked_generation: bool,
}

pub(super) enum UnfencedTeardownTarget {
    LiveRuntime {
        pod_ip: Option<PodIp>,
        target: UnfencedLiveTarget,
    },
    Absent(UnfencedAbsentTarget),
}

pub(super) enum NoRuntimeNodeRevalidation {
    DeletePod,
    RouteLiveIp {
        pod_ip: PodIp,
        target: UnfencedLiveTarget,
    },
    RoutePreconnectedWorker {
        worker: Box<(String, RuntimeClient)>,
        target: UnfencedLiveTarget,
    },
}

pub(super) enum NoRuntimePodStep {
    Deleted(FencedPodDeleteOutcome),
    RouteLiveIp {
        pod_ip: PodIp,
        target: UnfencedLiveTarget,
    },
    RoutePreconnectedWorker {
        worker: Box<(String, RuntimeClient)>,
        target: UnfencedLiveTarget,
    },
}

pub(super) enum UnfencedPostCleanupOutcome {
    RetryPrecondition,
    Finished(RetireExecutionOutcome),
}

impl KubernetesSubstrate {
    /// The address an unfenced teardown stops and deletes the active
    /// execution's runtime at (see [`Self::confirmed_runtime`]).
    pub(super) async fn confirmed_unfenced_runtime(
        &self,
        sandbox_id: SandboxId,
        mode: ExecutionTeardown,
        stop_route: RetireStopRoute,
        freshness: FenceReadFreshness,
    ) -> Result<UnfencedTeardownTarget, ResolvePodInstanceError> {
        let (pod, tracked_pod_uid, tracked_updated_at) = match self
            .resolve_pod_instance_settled_classified(
                sandbox_id,
                freshness == FenceReadFreshness::MustBeAuthoritative,
            )
            .await
        {
            Ok(UnfencedPodResolution::Live {
                instance,
                tracked_pod_uid,
                tracked_updated_at,
            }) => (instance, tracked_pod_uid, tracked_updated_at),
            Ok(UnfencedPodResolution::Absent {
                checked_generation,
                checked_pod_name,
                checked_pod_uid,
                checked_updated_at,
                retire_checked_generation,
            }) => {
                return Ok(UnfencedTeardownTarget::Absent(UnfencedAbsentTarget {
                    checked_generation,
                    checked_pod_name,
                    checked_pod_uid,
                    checked_updated_at,
                    retire_checked_generation,
                }));
            }
            Err(ResolvePodInstanceError::InFlightExecution { generation }) => {
                return Err(ResolvePodInstanceError::Substrate(
                    unfenced_teardown_fence_lost_error(
                        mode,
                        format!(
                            "sandbox {sandbox_id} generation {generation} execution create is still in flight after pod delete conflict; retry teardown"
                        ),
                    ),
                ));
            }
            Err(ResolvePodInstanceError::FenceLost { message }) => {
                return Err(ResolvePodInstanceError::Substrate(
                    unfenced_teardown_fence_lost_error(mode, message),
                ));
            }
            Err(err) => return Err(err),
        };
        let node_name = match pod.source {
            PodIpSource::Published => None,
            PodIpSource::NodeReported => self
                .store
                .active_execution_status(sandbox_id)
                .await?
                .and_then(|active| active.k8s_node_name),
        };
        let target = PodProxyWaitTarget {
            pod_name: &pod.pod_name,
            pod_uid: pod.pod_uid.as_ref().map(PodUid::as_str),
            generation: pod.generation,
        };
        let confirmed_ip = self
            .confirmed_runtime(
                sandbox_id,
                (pod.ip, pod.source),
                &target,
                node_name.as_deref(),
                mode,
                stop_route,
            )
            .await?;
        let pod_name = PodName::parse(&pod.pod_name).map_err(|err| {
            ResolvePodInstanceError::Substrate(SubstrateError::Failed {
                message: format!("invalid resolved sandbox pod name {}: {err}", pod.pod_name),
            })
        })?;
        match confirmed_ip {
            Some(pod_ip) => Ok(UnfencedTeardownTarget::LiveRuntime {
                pod_ip: Some(pod_ip),
                target: UnfencedLiveTarget {
                    generation: pod.generation,
                    pod_name,
                    pod_uid: pod.pod_uid,
                    tracked_pod_uid,
                    tracked_updated_at,
                },
            }),
            None => match pod.pod_uid {
                Some(pod_uid) => Err(ResolvePodInstanceError::NoReachableRuntime {
                    err: SubstrateError::Unavailable {
                        message: format!(
                            "node-reported runtime address {} no longer serves sandbox pod {pod_name}",
                            pod.ip
                        ),
                    },
                    pod_fence: Some(Box::new(NoReachableRuntimeDeleteFence {
                        generation: pod.generation,
                        pod_name,
                        pod_uid,
                        tracked_pod_uid,
                        tracked_updated_at,
                        resource_version: None,
                        node_check: None,
                    })),
                }),
                None => Err(ResolvePodInstanceError::Substrate(
                    unfenced_teardown_fence_lost_error(
                        mode,
                        format!(
                            "node-reported runtime address {} no longer serves sandbox pod {pod_name}, and the pod has no UID for fenced teardown",
                            pod.ip
                        ),
                    ),
                )),
            },
        }
    }

    /// Re-run bound-node/worker reachability checks on every throttling retry
    /// before issuing a UID+`resourceVersion` preconditioned pod `DELETE`, so a
    /// `Node` or worker that becomes reachable during `429` backoff routes
    /// through worker cleanup rather than deleting a now-live pod.
    pub(super) async fn delete_or_reroute_no_runtime_pod(
        &self,
        sandbox_id: SandboxId,
        mode: ExecutionTeardown,
        target_pod: &NoReachableRuntimeDeleteFence,
    ) -> Result<NoRuntimePodStep, SubstrateError> {
        retry_kube_throttling("delete_no_runtime_pod_on_teardown", || async {
            match self
                .revalidate_no_runtime_pod_fence(sandbox_id, mode, target_pod)
                .await
            {
                Ok(NoRuntimeNodeRevalidation::DeletePod) => delete_sandbox_pod_fenced(
                    &self.k8s,
                    &target_pod.pod_name,
                    &target_pod.pod_uid,
                    target_pod.resource_version.as_ref(),
                )
                .await
                .map(|outcome| Ok(NoRuntimePodStep::Deleted(outcome))),
                Ok(NoRuntimeNodeRevalidation::RouteLiveIp { pod_ip, target }) => {
                    Ok(Ok(NoRuntimePodStep::RouteLiveIp { pod_ip, target }))
                }
                Ok(NoRuntimeNodeRevalidation::RoutePreconnectedWorker { worker, target }) => {
                    Ok(Ok(NoRuntimePodStep::RoutePreconnectedWorker {
                        worker,
                        target,
                    }))
                }
                Err(err) => Ok(Err(err)),
            }
        })
        .await
        .map_err(|err| SubstrateError::Failed {
            message: format!(
                "failed to delete sandbox pod {} without reachable runtime: {err}",
                target_pod.pod_name
            ),
        })?
    }

    pub(super) async fn revalidate_no_runtime_pod_fence(
        &self,
        sandbox_id: SandboxId,
        mode: ExecutionTeardown,
        target_pod: &NoReachableRuntimeDeleteFence,
    ) -> Result<NoRuntimeNodeRevalidation, SubstrateError> {
        let bound_node_to_probe = match &target_pod.node_check {
            Some(NoRuntimeNodeCheck::NodeUnreachableAtResolve {
                node_name,
                published_pod_ip,
            }) => {
                match self
                    .uncached_node_reachability(node_name)
                    .await
                    .map_err(|err| {
                        unfenced_teardown_fence_lost_error(
                            mode,
                            format!(
                                "{err} while re-checking node {node_name} for sandbox pod {}; keeping execution tracked for retry",
                                target_pod.pod_name
                            ),
                        )
                    })?
                {
                    UncachedNodeReachability::ReachableInternalIp => {
                        if let Some(pod_ip) = *published_pod_ip {
                            return Ok(NoRuntimeNodeRevalidation::RouteLiveIp {
                                pod_ip,
                                target: UnfencedLiveTarget {
                                    generation: target_pod.generation,
                                    pod_name: target_pod.pod_name.clone(),
                                    pod_uid: Some(target_pod.pod_uid.clone()),
                                    tracked_pod_uid: target_pod.tracked_pod_uid.clone(),
                                    tracked_updated_at: target_pod.tracked_updated_at,
                                },
                            });
                        }
                        Some(node_name.as_str())
                    }
                    UncachedNodeReachability::ExistsWithoutInternalIp => {
                        return Err(unfenced_teardown_fence_lost_error(
                            mode,
                            format!(
                                "Kubernetes node {node_name} for sandbox pod {} exists without an InternalIP; keeping execution tracked until worker reachability settles",
                                target_pod.pod_name
                            ),
                        ));
                    }
                    UncachedNodeReachability::NotFound => None,
                }
            }
            Some(NoRuntimeNodeCheck::BoundWithoutPodIp { node_name }) => Some(node_name.as_str()),
            None => None,
        };
        let Some(node_name) = bound_node_to_probe else {
            return Ok(NoRuntimeNodeRevalidation::DeletePod);
        };

        let (endpoint_addr, mut client) = self
            .teardown_node_worker(node_name)
            .await
            .map_err(|cause| {
                unfenced_teardown_fence_lost_error(
                    mode,
                    format!(
                        "{cause} while checking bound IP-less sandbox pod {} on node {node_name}; keeping execution tracked for retry",
                        target_pod.pod_name
                    ),
                )
            })?;
        let Some(sandboxes) = node_sandboxes(
            &mut client,
            sandbox_id,
            self.budgets.teardown_worker_connect,
        )
        .await
        else {
            return Err(unfenced_teardown_fence_lost_error(
                mode,
                format!(
                    "node-api on {node_name} did not confirm sandbox state for bound IP-less pod {}; keeping execution tracked for retry",
                    target_pod.pod_name
                ),
            ));
        };
        let sandbox_id_str = sandbox_id.to_string();
        let Some(info) = sandboxes
            .iter()
            .find(|info| info.sandbox_id == sandbox_id_str)
        else {
            return Ok(NoRuntimeNodeRevalidation::DeletePod);
        };
        let successor_owns_node = info
            .execution_generation
            .is_some_and(|generation| generation > target_pod.generation)
            || (info
                .execution_generation
                .is_none_or(|generation| generation == target_pod.generation)
                && info
                    .pod_uid
                    .as_deref()
                    .is_some_and(|uid| uid != target_pod.pod_uid.as_str()));
        if successor_owns_node {
            return Err(unfenced_teardown_fence_lost_error(
                mode,
                format!(
                    "node-api on {node_name} reported a newer execution for sandbox {sandbox_id} while checking bound IP-less pod {}; keeping execution tracked for retry",
                    target_pod.pod_name
                ),
            ));
        }
        let predecessor_owns_node = info
            .execution_generation
            .is_some_and(|generation| generation < target_pod.generation);
        let exact_match = info.execution_generation == Some(target_pod.generation)
            && info.pod_uid.as_deref() == Some(target_pod.pod_uid.as_str());
        if !exact_match
            && !predecessor_owns_node
            && info.lifecycle() == SandboxLifecycleState::Suspending
        {
            return Err(SubstrateError::suspend_in_flight(sandbox_id));
        }
        let route_to_worker = if mode.sends_sandbox_delete() {
            true
        } else if predecessor_owns_node {
            false
        } else if exact_match {
            true
        } else {
            matches!(
                info.lifecycle(),
                SandboxLifecycleState::Creating
                    | SandboxLifecycleState::Created
                    | SandboxLifecycleState::Starting
                    | SandboxLifecycleState::Started
                    | SandboxLifecycleState::Pausing
                    | SandboxLifecycleState::Paused
                    | SandboxLifecycleState::Resuming
                    | SandboxLifecycleState::Checkpointing
                    | SandboxLifecycleState::Restoring
            )
        };
        if route_to_worker {
            Ok(NoRuntimeNodeRevalidation::RoutePreconnectedWorker {
                worker: Box::new((endpoint_addr, client)),
                target: UnfencedLiveTarget {
                    generation: target_pod.generation,
                    pod_name: target_pod.pod_name.clone(),
                    pod_uid: Some(target_pod.pod_uid.clone()),
                    tracked_pod_uid: target_pod.tracked_pod_uid.clone(),
                    tracked_updated_at: target_pod.tracked_updated_at,
                },
            })
        } else {
            Ok(NoRuntimeNodeRevalidation::DeletePod)
        }
    }

    pub(super) async fn finish_unfenced_live_teardown(
        &self,
        sandbox_id: SandboxId,
        mode: ExecutionTeardown,
        placement_clock: PlacementClock,
        allow_precondition_retry: bool,
        live: UnfencedLiveTarget,
    ) -> Result<UnfencedPostCleanupOutcome, SubstrateError> {
        if let Some(ref pod_uid) = live.pod_uid {
            match retry_kube_throttling("delete_live_pod_on_unfenced_teardown", || {
                delete_sandbox_pod_fenced(&self.k8s, &live.pod_name, pod_uid, None)
            })
            .await
            .map_err(|err| SubstrateError::Failed {
                message: format!(
                    "failed to delete sandbox pod {} after worker teardown: {err}",
                    live.pod_name
                ),
            })? {
                FencedPodDeleteOutcome::Deleted | FencedPodDeleteOutcome::NotFound => {}
                FencedPodDeleteOutcome::PreconditionFailed if allow_precondition_retry => {
                    return Ok(UnfencedPostCleanupOutcome::RetryPrecondition);
                }
                FencedPodDeleteOutcome::PreconditionFailed => {
                    return Err(unfenced_teardown_fence_lost_error(
                        mode,
                        format!(
                            "Kubernetes sandbox pod {} UID changed concurrently during unfenced teardown; retry teardown",
                            live.pod_name
                        ),
                    ));
                }
            }
        } else {
            self.delete_tracked_pods(vec![live.pod_name.to_string()])
                .await?;
        }
        self.delete_tracked_pods(
            self.store
                .tracked_execution_pod_names_before_generation(sandbox_id, live.generation)
                .await?,
        )
        .await?;
        if !self
            .store
            .forget_pod_tracking_if_generation_and_pod_uid(
                sandbox_id,
                live.generation,
                live.tracked_pod_uid.as_ref().map(PodUid::as_str),
                live.tracked_updated_at,
                placement_clock,
            )
            .await?
        {
            return self
                .classify_unfenced_lost_tracking_release(sandbox_id, mode, live.pod_name.as_str())
                .await
                .map(UnfencedPostCleanupOutcome::Finished);
        }
        Ok(UnfencedPostCleanupOutcome::Finished(
            RetireExecutionOutcome::Retired,
        ))
    }

    pub(super) async fn finish_unfenced_absent_teardown(
        &self,
        sandbox_id: SandboxId,
        mode: ExecutionTeardown,
        placement_clock: PlacementClock,
        absent: UnfencedAbsentTarget,
    ) -> Result<RetireExecutionOutcome, SubstrateError> {
        let UnfencedAbsentTarget {
            checked_generation,
            checked_pod_name,
            checked_pod_uid,
            checked_updated_at,
            retire_checked_generation,
        } = absent;
        match checked_generation {
            Some(generation) if retire_checked_generation => {
                let pod_name = checked_pod_name
                    .unwrap_or_else(|| K8sStore::execution_pod_name(sandbox_id, generation));
                if checked_pod_uid.is_none()
                    && let Some(materialized) = self
                        .fetch_sandbox_pod_bounded(
                            &pod_name,
                            "failed to re-verify absent unfenced sandbox pod",
                        )
                        .await
                        .map_err(|err| {
                            unfenced_teardown_fence_lost_error(
                                mode,
                                format!(
                                    "failed to re-verify absent unfenced sandbox pod {pod_name}: {err}"
                                ),
                            )
                        })?
                {
                    if let Err(error) = self
                        .store
                        .persist_watched_pod_metadata(
                            sandbox_id,
                            generation,
                            None,
                            checked_updated_at.map(Some),
                            materialized.uid(),
                            materialized.pod_ip(),
                            materialized.client_id().as_ref(),
                        )
                        .await
                    {
                        tracing::warn!(
                            sandbox_id = %sandbox_id,
                            generation,
                            pod_name = %pod_name,
                            %error,
                            "failed to record the uid of a pod that materialized during absent unfenced teardown; teardown will keep deferring until it lands"
                        );
                    }
                    return Err(unfenced_teardown_fence_lost_error(
                        mode,
                        format!(
                            "sandbox pod {pod_name} materialized concurrently during absent unfenced teardown; retry teardown"
                        ),
                    ));
                }
                self.delete_tracked_pods(
                    self.store
                        .tracked_execution_pod_names_before_generation(sandbox_id, generation)
                        .await?,
                )
                .await?;
                if !self
                    .store
                    .forget_pod_tracking_if_generation_and_pod_uid(
                        sandbox_id,
                        generation,
                        checked_pod_uid.as_ref().map(PodUid::as_str),
                        checked_updated_at,
                        placement_clock,
                    )
                    .await?
                {
                    return self
                        .classify_unfenced_lost_tracking_release(sandbox_id, mode, &pod_name)
                        .await;
                }
            }
            checked_gen => {
                let inactive = self.store.inactive_execution_pod_names(sandbox_id).await?;
                if !inactive.is_empty() {
                    self.delete_tracked_pods(inactive).await?;
                }
                let cleared = if let Some(generation) = checked_gen
                    && self
                        .store
                        .active_execution_status(sandbox_id)
                        .await?
                        .is_some_and(|row| {
                            row.generation == generation && is_suspended_lifecycle(&row.lifecycle)
                        }) {
                    self.store
                        .forget_pod_tracking_if_generation_and_pod_uid(
                            sandbox_id,
                            generation,
                            checked_pod_uid.as_ref().map(PodUid::as_str),
                            checked_updated_at,
                            placement_clock,
                        )
                        .await?
                } else {
                    self.store
                        .forget_pod_tracking_if_no_active_execution(sandbox_id, placement_clock)
                        .await?
                };
                if !cleared {
                    return self
                        .classify_unfenced_lost_tracking_release(
                            sandbox_id,
                            mode,
                            "absent-execution teardown",
                        )
                        .await;
                }
            }
        }
        Ok(RetireExecutionOutcome::Retired)
    }

    pub(super) async fn classify_unfenced_lost_tracking_release(
        &self,
        sandbox_id: SandboxId,
        mode: ExecutionTeardown,
        context: &str,
    ) -> Result<RetireExecutionOutcome, SubstrateError> {
        if self
            .store
            .active_execution_status(sandbox_id)
            .await?
            .is_none_or(|row| is_suspended_lifecycle(&row.lifecycle))
        {
            return Ok(RetireExecutionOutcome::Retired);
        }
        Err(unfenced_teardown_fence_lost_error(
            mode,
            format!(
                "sandbox {sandbox_id} teardown ({context}) lost its execution fence to a concurrent successor; keeping execution tracking"
            ),
        ))
    }
}
