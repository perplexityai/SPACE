//! Node eligibility: readiness, schedulability, placement-block and
//! network-slot predicates, the network-slot preflight, preservable-create
//! node resolution, and node-api endpoint resolution.

use super::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NetworkSlotCapacityPreflight {
    Available,
    Full,
    Unknown,
}

fn node_ready(node: &Node) -> bool {
    node.status
        .as_ref()
        .and_then(|status| status.conditions.as_deref())
        .and_then(|conditions| {
            conditions
                .iter()
                .find(|condition| condition.type_ == "Ready")
        })
        .map(|condition| condition.status == "True")
        .unwrap_or(false)
}

pub(crate) fn node_schedulable(node: &Node) -> bool {
    !node
        .spec
        .as_ref()
        .and_then(|spec| spec.unschedulable)
        .unwrap_or(false)
        && node_ready(node)
}

/// True when a node is not hard-blocked from new sandbox placement. Mirrors the
/// required node anti-affinity that `build_sandbox_pod` stamps on every sandbox
/// pod (`NotIn` the blocked value): a node labelled
/// `ssd-placement-blocked=true` is unschedulable for sandboxes, so it must not
/// count toward eligible start capacity. A missing label or any other value
/// leaves the node eligible — matching `NotIn`, which is satisfied by nodes
/// that lack the key.
pub(crate) fn node_not_placement_blocked(node: &Node) -> bool {
    node.metadata
        .labels
        .as_ref()
        .and_then(|labels| labels.get(pplx_space_sandbox_pod::SSD_PLACEMENT_BLOCKED_LABEL))
        .map(|value| value != pplx_space_sandbox_pod::SSD_PLACEMENT_BLOCKED_VALUE)
        .unwrap_or(true)
}

/// True when a node's node-local SPACE service pods (node-ctl,
/// volume-manager, …) are known **not** to be `Ready` — the cluster-singleton
/// writer has labelled it `node-services-ready=false`.
///
/// The inverse of the soft `NotIn` preference `build_sandbox_pod` stamps: a
/// missing label or any other value reads as ready, so an unlabeled node (no
/// writer deployed, node just joined) is never treated as degraded.
pub(crate) fn node_services_not_ready(node: &Node) -> bool {
    node.metadata
        .labels
        .as_ref()
        .and_then(|labels| labels.get(pplx_space_sandbox_pod::NODE_SERVICES_READY_LABEL))
        .is_some_and(|value| value == pplx_space_sandbox_pod::NODE_SERVICES_NOT_READY_VALUE)
}

fn node_network_slot_capacity(node: &Node) -> Option<u64> {
    let status = node.status.as_ref()?;
    let advertised = status
        .capacity
        .as_ref()
        .and_then(|capacity| capacity.get(pplx_space_sandbox_pod::SANDBOX_NETWORK_SLOTS_RESOURCE))
        .and_then(quantity_as_u64)?;
    if advertised == 0 {
        return None;
    }

    status
        .allocatable
        .as_ref()
        .and_then(|allocatable| {
            allocatable.get(pplx_space_sandbox_pod::SANDBOX_NETWORK_SLOTS_RESOURCE)
        })
        .and_then(quantity_as_u64)
        .or(Some(advertised))
}

/// Whether `node` has a network slot free for one more sandbox pod. `held`
/// is what a pod the caller will reuse instead of creating already holds
/// there: it's counted in the node's requests but takes no new slot.
pub(crate) fn node_network_slot_available(
    node: &Node,
    network_slots: &NodeNetworkSlots,
    held: u64,
) -> bool {
    let Some(node_name) = node.metadata.name.as_deref() else {
        return false;
    };
    let Some(capacity) = node_network_slot_capacity(node) else {
        return false;
    };
    network_slots.requested_on(node_name).saturating_sub(held) < capacity
}

pub(crate) fn network_slot_capacity_preflight(
    nodes: &[std::sync::Arc<Node>],
    network_slots: &NodeNetworkSlots,
    config: &SandboxPodConfigValues,
) -> NetworkSlotCapacityPreflight {
    let selector = config.base_node_selector();
    let mut saw_capacity_node = false;
    for node in nodes {
        let Some(node_name) = node.metadata.name.as_deref() else {
            continue;
        };
        if !node_schedulable(node) || !selector.matches(node) {
            continue;
        }
        let Some(capacity) = node_network_slot_capacity(node) else {
            continue;
        };
        saw_capacity_node = true;

        if network_slots.requested_on(node_name) < capacity {
            return NetworkSlotCapacityPreflight::Available;
        }
    }

    if saw_capacity_node {
        NetworkSlotCapacityPreflight::Full
    } else {
        NetworkSlotCapacityPreflight::Unknown
    }
}

/// Headroom over nodes the caller already filtered to the start-eligible set.
///
/// A node that doesn't advertise the slot resource, or advertises none, adds
/// no headroom: every sandbox pod requests one slot, so kube-scheduler can't
/// place one there. Such a node is still reported, because it usually means
/// node-ctl isn't advertising the node-manager's slot capacity on the Node,
/// which the metric should show
/// whether or not the cluster is full.
pub(crate) fn network_slot_headroom(
    eligible_nodes: &[std::sync::Arc<Node>],
    network_slots: &NodeNetworkSlots,
) -> pplx_space_substrate::NetworkSlotHeadroom {
    use pplx_space_substrate::NetworkSlotHeadroom;
    let slotless_nodes = eligible_nodes
        .iter()
        .any(|node| node_network_slot_capacity(node).is_none());
    if eligible_nodes
        .iter()
        .any(|node| node_network_slot_available(node, network_slots, 0))
    {
        NetworkSlotHeadroom::Available { slotless_nodes }
    } else {
        NetworkSlotHeadroom::Full { slotless_nodes }
    }
}

impl KubernetesSubstrate {
    /// Resolve the node a slow-create pod can be preserved on, or `None` if it
    /// isn't usefully preservable. Used by the slow-create preserve path to
    /// decide whether returning the sandbox as `started` would actually let a
    /// client retry converge.
    ///
    /// Preservable requires the execution to have advanced past `creating`,
    /// carry a persisted pod IP, be scheduled, be non-terminal/non-deleting,
    /// AND have a sandbox proxy that currently accepts TCP. The proxy check is
    /// the load-bearing one: the execution flips to `state = 'running'` the
    /// moment a pod IP is assigned — *before* the proxy ever accepts a
    /// connection — so "has an IP" alone does not mean the runtime is
    /// reachable. Without the live proxy probe, a create whose proxy never came
    /// up (guest wedged, node-mgr stuck) would be marked the non-sweepable
    /// `started` state and returned as Running forever, since there is no later
    /// readiness finalizer. Requiring a live proxy means a preserved create can
    /// actually be reached by the client's data-plane retry; anything else
    /// falls through to teardown, exactly as before this change.
    pub(crate) async fn preservable_create_node(
        &self,
        sandbox_uuid: SandboxId,
        pod_name: &str,
    ) -> Option<NodeId> {
        self.preservable_create_node_with_pod(sandbox_uuid, pod_name, None)
            .await
    }

    pub(crate) async fn preservable_create_node_with_pod(
        &self,
        sandbox_uuid: SandboxId,
        pod_name: &str,
        observed_pod: Option<Arc<SandboxPodView>>,
    ) -> Option<NodeId> {
        let row = self
            .store
            .active_execution_status(sandbox_uuid)
            .await
            .ok()
            .flatten()?;
        if row.pod_name != pod_name
            || execution_pod_create_in_flight(row.state)
            || row.pod_ip.is_none()
        {
            return None;
        }
        let pod = resolve_preservable_pod(
            observed_pod,
            self.lookup_sandbox_pod(pod_name),
            row.pod_uid.as_ref(),
            || async {
                fetch_sandbox_pod_uncached(&self.k8s, pod_name)
                    .await
                    .ok()
                    .flatten()
            },
        )
        .await?;
        assigned_pod_node_name(&pod)?;
        if pod.is_deleting() || terminal_pod_phase(&pod).is_some() {
            return None;
        }
        // Live evidence the runtime is reachable — not merely that an IP was
        // assigned. The same identity probe the create proxy-reachable loop
        // uses: the node behind the address must report this execution.
        let (pod_ip, source) =
            current_pod_ip_with_source(&pod, row.pod_uid.as_ref(), row.pod_ip.as_deref())
                .ok()
                .flatten()?;
        let target = PodProxyWaitTarget {
            pod_name,
            pod_uid: row.pod_uid.as_ref().map(PodUid::as_str),
            generation: row.generation,
        };
        let reachable = self
            .probe_pod_proxy(
                sandbox_uuid,
                pod_ip,
                source,
                &target,
                Instant::now() + START_WAIT_CONNECT_TIMEOUT,
            )
            .await;
        if !reachable {
            return None;
        }
        self.remember_fenced_pod_node_placement(
            sandbox_uuid,
            &pod,
            Some(crate::store::ExpectedExecutionPod(
                row.generation,
                row.pod_fence(),
                pod.uid(),
            )),
            PlacementRetryDisposition::RetryDuplicatesExecution,
        )
        .await
        .ok()
        .flatten()
    }

    pub fn try_resolve_node_api_endpoint(
        &self,
        target: &NodeApiTarget<'_>,
    ) -> Result<String, SubstrateError> {
        let k8s_node_name = target
            .substrate_node_id
            .ok_or_else(|| SubstrateError::NotFound {
                message: "k8s node row missing substrate_node_id".to_string(),
            })?;

        let pod = self
            .k8s
            .caches
            .ready_node_api_pod_on(k8s_node_name, target.role.as_str())
            .ok_or_else(|| SubstrateError::Unavailable {
                message: format!(
                    "no ready node-api pod for role {} on k8s node {k8s_node_name}",
                    target.role
                ),
            })?;

        let raw_ip = caches::pod_ip(&pod).ok_or_else(|| SubstrateError::Unavailable {
            message: format!("node-api pod on k8s node {k8s_node_name} has no pod IP yet"),
        })?;

        let ip: IpAddr = raw_ip.parse().map_err(|err| SubstrateError::Failed {
            message: format!(
                "node-api pod on k8s node {k8s_node_name} has invalid pod IP {raw_ip}: {err}"
            ),
        })?;
        // Prefer the port advertised by the node-api pod itself so worker and
        // builder DaemonSets configured with different ports each get dialed
        // correctly. Fall back to the configured global default when a pod is
        // missing the annotation and legacy named port.
        let port = caches::pod_node_api_port(&pod).unwrap_or(self.k8s.node_api_port);
        Ok(SocketAddr::new(ip, port).to_string())
    }
}

async fn resolve_preservable_pod<F, Fut>(
    observed_pod: Option<Arc<SandboxPodView>>,
    cached_pod: Option<Arc<SandboxPodView>>,
    row_pod_uid: Option<&PodUid>,
    fetch_uncached: F,
) -> Option<Arc<SandboxPodView>>
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = Option<Arc<SandboxPodView>>>,
{
    if let Some(pod) = observed_pod
        && row_pod_uid.is_none_or(|u| Some(u.as_str()) == pod.uid())
    {
        return Some(pod);
    }
    match cached_pod {
        // Trust the cached pod only when it shows a node assignment and a
        // published IP. The reflector can observe the scheduling update
        // (`nodeName`) before the later `podIP`, and a published IP the
        // cache has not seen supersedes the row's node-reported one; fall
        // through to the authoritative GET in that window.
        Some(pod)
            if assigned_pod_node_name(&pod).is_some()
                && assigned_pod_ip(&pod).ok().flatten().is_some()
                && row_pod_uid.is_none_or(|u| Some(u.as_str()) == pod.uid()) =>
        {
            Some(pod)
        }
        _ => fetch_uncached().await,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use k8s_openapi::api::core::v1::{Pod, PodSpec, PodStatus};
    use kube::api::ObjectMeta;

    use super::*;

    fn pod_view(uid: &str, node_name: Option<&str>, pod_ip: Option<&str>) -> Arc<SandboxPodView> {
        Arc::new(SandboxPodView::from(Pod {
            metadata: ObjectMeta {
                name: Some("sbx-pod".to_string()),
                uid: Some(uid.to_string()),
                ..Default::default()
            },
            spec: Some(PodSpec {
                node_name: node_name.map(str::to_string),
                ..Default::default()
            }),
            status: Some(PodStatus {
                pod_ip: pod_ip.map(str::to_string),
                ..Default::default()
            }),
        }))
    }

    #[tokio::test]
    async fn preservable_pod_reuses_recovery_observation_when_reflector_stale_and_second_get_stalls()
     {
        let stale_reflector_pod = pod_view("uid-1", None, None);
        let recovery_get_pod = pod_view("uid-1", Some("worker-node-1"), Some("10.0.0.25"));
        let row_uid = PodUid::try_from("uid-1".to_string()).expect("valid pod uid");
        let second_get_called = AtomicBool::new(false);

        let resolved = tokio::time::timeout(
            Duration::from_millis(50),
            resolve_preservable_pod(
                Some(recovery_get_pod),
                Some(stale_reflector_pod),
                Some(&row_uid),
                || {
                    second_get_called.store(true, Ordering::SeqCst);
                    std::future::pending::<Option<Arc<SandboxPodView>>>()
                },
            ),
        )
        .await
        .expect("should not stall on second uncached GET")
        .expect("should return recovery pod observation");

        assert_eq!(assigned_pod_node_name(&resolved), Some("worker-node-1"));
        assert_eq!(resolved.pod_ip(), Some("10.0.0.25"));
        assert!(!second_get_called.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn preservable_pod_fetches_uncached_when_reflector_stale_and_no_recovery_observation() {
        let stale_reflector_pod = pod_view("uid-1", Some("worker-node-1"), None);
        let live_pod = pod_view("uid-1", Some("worker-node-1"), Some("10.0.0.30"));
        let row_uid = PodUid::try_from("uid-1".to_string()).expect("valid pod uid");

        let resolved =
            resolve_preservable_pod(None, Some(stale_reflector_pod), Some(&row_uid), || async {
                Some(live_pod)
            })
            .await
            .expect("should return live uncached pod");

        assert_eq!(resolved.pod_ip(), Some("10.0.0.30"));
    }
}
