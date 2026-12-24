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

/// Whether `node` satisfies
/// [`pplx_space_sandbox_pod::egress_forward_rules_requirement`], which a Pod
/// whose policy has egress forward rules carries.
pub(crate) fn node_publishes_egress_forward_rules(node: &Node) -> bool {
    node.metadata
        .labels
        .as_ref()
        .is_some_and(pplx_space_sandbox_pod::node_publishes_egress_forward_rules)
}

/// Whether `node` is in a node group `placement` admits, which the Pod's
/// required node-group term places it on. `None` admits every node.
pub(crate) fn node_in_node_group(node: &Node, placement: Option<&NodeGroupPlacement>) -> bool {
    placement.is_none_or(|placement| {
        node_group_label(node).is_some_and(|group| placement.admits_group(group))
    })
}

/// Whether `node` publishes `environment` when the Pod requires it. An
/// environment the Pod only records (`required: false`), or none, admits
/// every node.
pub(crate) fn node_publishes_required_environment(
    node: &Node,
    environment: Option<&pplx_space_sandbox_pod::PodEnvironment>,
) -> bool {
    environment
        .filter(|environment| environment.required)
        .is_none_or(|environment| {
            node.metadata.labels.as_ref().is_some_and(|labels| {
                pplx_space_sandbox_pod::node_publishes_environment(labels, &environment.reference)
            })
        })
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
    egress_forward_rules: bool,
) -> NetworkSlotCapacityPreflight {
    let selector = config.base_node_selector();
    let mut saw_capacity_node = false;
    for node in nodes {
        let Some(node_name) = node.metadata.name.as_deref() else {
            continue;
        };
        if !node_schedulable(node)
            || !selector.matches(node)
            || (egress_forward_rules && !node_publishes_egress_forward_rules(node))
        {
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
    /// Checks that a Pod for `sandbox_id` whose policy has egress forward
    /// rules has a node to run on, from the Node cache, before the Pod's
    /// execution is claimed or a Pod is deleted for it. Both refusals are
    /// `Unavailable`, which the caller retries. Pinned to `pinned_node` (a
    /// local-only restore or a stopped start), a cached node that doesn't
    /// publish the label refuses, with a message that names the node; a node
    /// the cache doesn't have keeps the pin, with kubelet's affinity check as
    /// the backstop. Unpinned, it refuses when no schedulable sandbox node
    /// publishes the label in the node group `node_group_placement` admits,
    /// with the `environment` the Pod requires and, with the SSD-headroom-tier
    /// affinity on, without `ssd-placement-blocked`. Those are only some of
    /// the Pod's constraints, so a pass here doesn't mean the Pod fits:
    /// [`Self::egress_forward_rules_pod_placement`] decides that from the
    /// rendered Pod before it's sent. A cold Node cache passes.
    pub(crate) fn egress_forward_rules_placement(
        &self,
        sandbox_id: SandboxId,
        pinned_node: Option<&str>,
        node_group_placement: Option<&NodeGroupPlacement>,
        environment: Option<&pplx_space_sandbox_pod::PodEnvironment>,
    ) -> Result<(), SubstrateError> {
        if !self.k8s.caches.nodes_ready() {
            return Ok(());
        }
        if let Some(node_name) = pinned_node {
            return match self.k8s.caches.node_by_name(node_name) {
                Some(node) if !node_publishes_egress_forward_rules(&node) => {
                    Err(SubstrateError::Unavailable {
                        message: format!(
                            "sandbox {sandbox_id}'s network policy has egress forward rules, and \
                             it can only run on node {node_name}, which doesn't publish the {} \
                             node label",
                            pplx_space_sandbox_pod::EGRESS_FORWARD_RULES_NODE_LABEL
                        ),
                    })
                }
                _ => Ok(()),
            };
        }
        let config = &self.k8s.sandbox_pod_config;
        let selector = config.base_node_selector();
        // An unpinned Pod carries the `ssd-placement-blocked` NotIn term
        // whenever the SSD-headroom-tier affinity is on, so a blocked node
        // doesn't count then. A pinned Pod is bound by node name and carries
        // no such term.
        let exclude_placement_blocked = config.ssd_headroom_tier_affinity;
        let labeled = self.k8s.caches.nodes.state().iter().any(|node| {
            node_schedulable(node)
                && selector.matches(node)
                && (!exclude_placement_blocked || node_not_placement_blocked(node))
                && node_in_node_group(node, node_group_placement)
                && node_publishes_required_environment(node, environment)
                && node_publishes_egress_forward_rules(node)
        });
        if labeled {
            Ok(())
        } else {
            Err(SubstrateError::Unavailable {
                message: format!(
                    "sandbox {sandbox_id}'s network policy has egress forward rules, and no \
                     schedulable sandbox node it can run on publishes the {} node label",
                    pplx_space_sandbox_pod::EGRESS_FORWARD_RULES_NODE_LABEL
                ),
            })
        }
    }

    /// Checks that `pod`, rendered for `sandbox_id` whose policy has egress
    /// forward rules, has a cached node that publishes the label and that the
    /// Pod's `nodeSelector` and required node affinity admit. A Pod bound by
    /// `spec.nodeName` checks that node: a cached node without the label, or
    /// one those constraints don't admit, refuses with a message that names
    /// it, and a node the cache doesn't have passes, with kubelet's affinity
    /// check as the backstop. Any other Pod refuses unless a ready, uncordoned
    /// node publishes the label and
    /// [`pplx_space_sandbox_pod::pod_node_affinity_admits`] admits it. Taints
    /// aren't evaluated, because the API server can add tolerations the
    /// rendered Pod doesn't carry. Refusals are `Unavailable`, which the
    /// caller retries. A cold Node cache passes.
    pub(crate) fn egress_forward_rules_pod_placement(
        &self,
        sandbox_id: SandboxId,
        pod: &Pod,
    ) -> Result<(), SubstrateError> {
        if !self.k8s.caches.nodes_ready() {
            return Ok(());
        }
        let Some(spec) = pod.spec.as_ref() else {
            return Ok(());
        };
        let label = pplx_space_sandbox_pod::EGRESS_FORWARD_RULES_NODE_LABEL;
        if let Some(node_name) = spec.node_name.as_deref() {
            let Some(node) = self.k8s.caches.node_by_name(node_name) else {
                return Ok(());
            };
            let reason = if !node_publishes_egress_forward_rules(&node) {
                format!("which doesn't publish the {label} node label")
            } else if !pplx_space_sandbox_pod::pod_node_affinity_admits(spec, &node) {
                "which the Pod's node selector or required node affinity doesn't admit".to_string()
            } else {
                return Ok(());
            };
            return Err(SubstrateError::Unavailable {
                message: format!(
                    "sandbox {sandbox_id}'s network policy has egress forward rules, and it can \
                     only run on node {node_name}, {reason}"
                ),
            });
        }
        let fits = self.k8s.caches.nodes.state().iter().any(|node| {
            node_schedulable(node)
                && node_publishes_egress_forward_rules(node)
                && pplx_space_sandbox_pod::pod_node_affinity_admits(spec, node)
        });
        if fits {
            Ok(())
        } else {
            Err(SubstrateError::Unavailable {
                message: format!(
                    "sandbox {sandbox_id}'s network policy has egress forward rules, and no \
                     schedulable sandbox node the Pod's node affinity admits publishes the \
                     {label} node label"
                ),
            })
        }
    }

    /// The nodes a warm-pool claim takes a slot on. A claim whose policy has
    /// egress forward rules takes slots only on the cached nodes that publish
    /// [`pplx_space_sandbox_pod::EGRESS_FORWARD_RULES_NODE_LABEL`]; with a
    /// cold Node cache that set is empty and the claim misses. Any other claim
    /// is `None`, which takes a slot on any node.
    pub(crate) fn pool_claim_slot_nodes(&self, egress_forward_rules: bool) -> Option<Vec<String>> {
        egress_forward_rules.then(|| {
            if !self.k8s.caches.nodes_ready() {
                return Vec::new();
            }
            self.k8s
                .caches
                .nodes
                .state()
                .iter()
                .filter(|node| node_publishes_egress_forward_rules(node))
                .filter_map(|node| node.metadata.name.clone())
                .collect()
        })
    }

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
        if let Some(cached) = cached_pod
            && cached.uid() == pod.uid()
            && (cached.is_deleting() || terminal_pod_phase(&cached).is_some())
        {
            return Some(cached);
        }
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
mod tests;
