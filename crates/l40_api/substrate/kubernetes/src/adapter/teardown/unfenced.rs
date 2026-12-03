//! Unfenced runtime resolution and post-teardown pod-tracking cleanup.

use super::*;

impl KubernetesSubstrate {
    /// The address an unfenced teardown stops and deletes the active
    /// execution's runtime at (see [`Self::confirmed_runtime`]).
    pub(super) async fn confirmed_unfenced_runtime(
        &self,
        sandbox_id: SandboxId,
        mode: ExecutionTeardown,
        stop_route: RetireStopRoute,
    ) -> Result<Option<PodIp>, SubstrateError> {
        let Some(pod) = self.resolve_pod_instance_settled(sandbox_id).await? else {
            return Ok(None);
        };
        let node_name = match pod.source {
            PodIpSource::Published => None,
            PodIpSource::NodeReported => self
                .store
                .active_execution_status(sandbox_id)
                .await?
                .and_then(|active| active.k8s_node_name),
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
