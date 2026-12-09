//! Unfenced runtime resolution and post-teardown pod-tracking cleanup.

use super::*;

pub(super) enum UnfencedNodeCheck {
    Absent,
    Consistent(Option<String>),
    Conflicting,
}

impl KubernetesSubstrate {
    pub(super) async fn check_unfenced_execution_node(
        &self,
        sandbox_id: SandboxId,
        resolved: Option<&(i64, Option<PodUid>, Option<String>)>,
    ) -> Result<UnfencedNodeCheck, SubstrateError> {
        let Some((g, r_uid, r_node)) = resolved else {
            return Ok(UnfencedNodeCheck::Conflicting);
        };
        let Some(active) = self.store.active_execution_status(sandbox_id).await? else {
            return Ok(UnfencedNodeCheck::Absent);
        };
        let ok = active.generation == *g
            && !crate::is_suspended_lifecycle(&active.lifecycle)
            && !active.records_stopped_runtime_upgrade
            && (active.pod_uid.is_none() || active.pod_uid.as_ref() == r_uid.as_ref())
            && (active.k8s_node_name.is_none()
                || r_node.is_none()
                || active.k8s_node_name.as_ref() == r_node.as_ref());
        Ok(if ok {
            UnfencedNodeCheck::Consistent(active.k8s_node_name.or_else(|| r_node.clone()))
        } else {
            UnfencedNodeCheck::Conflicting
        })
    }

    /// The address an unfenced teardown stops and deletes the active
    /// execution's runtime at (see [`Self::confirmed_runtime`]).
    pub(super) async fn confirmed_unfenced_runtime(
        &self,
        sandbox_id: SandboxId,
        mode: ExecutionTeardown,
        stop_route: RetireStopRoute,
        unfenced_resolved: &mut Option<(i64, Option<PodUid>, Option<String>)>,
    ) -> Result<Option<PodIp>, SubstrateError> {
        let Some(pod) = self.resolve_pod_instance_settled(sandbox_id).await? else {
            return Ok(None);
        };
        *unfenced_resolved = Some((pod.generation, pod.pod_uid.clone(), pod.node_name.clone()));
        let node_name = match pod.source {
            PodIpSource::Published => None,
            PodIpSource::NodeReported => {
                match self
                    .check_unfenced_execution_node(sandbox_id, unfenced_resolved.as_ref())
                    .await?
                {
                    UnfencedNodeCheck::Absent => return Ok(None),
                    UnfencedNodeCheck::Consistent(node) => node,
                    UnfencedNodeCheck::Conflicting => {
                        return Err(SubstrateError::Failed {
                            message: format!(
                                "observed pod for sandbox {sandbox_id} conflicts with active execution; \
                                 keeping execution tracked for retry"
                            ),
                        });
                    }
                }
            }
        };
        let pod_name = K8sStore::execution_pod_name(sandbox_id, pod.generation);
        let target = PodProxyWaitTarget {
            pod_name: &pod_name,
            pod_uid: pod.pod_uid.as_ref().map(PodUid::as_str),
            generation: pod.generation,
        };
        self.confirmed_runtime(
            sandbox_id,
            (pod.ip, pod.source),
            &target,
            node_name.as_deref(),
            mode,
            stop_route,
        )
        .await
    }

    pub(super) async fn finish_unfenced_teardown(
        &self,
        sandbox_id: SandboxId,
        placement_clock: PlacementClock,
    ) -> Result<RetireExecutionOutcome, SubstrateError> {
        self.delete_tracked_pods(self.store.tracked_execution_pod_names(sandbox_id).await?)
            .await?;

        self.store
            .forget_pod_tracking(sandbox_id, placement_clock)
            .await?;

        Ok(RetireExecutionOutcome::Retired)
    }
}
