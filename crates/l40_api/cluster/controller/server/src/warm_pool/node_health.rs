//! Worker-node health and scheduling eligibility for a warm-pool reconcile pass.
//!
//! [`NodeHealthSnapshot`] snapshots the shared `Node` reflector once per pass to
//! evict unclaimed slots off `Cordoned` or `NotReady` workers and fail open
//! when `> 50%` of the fleet or a config's candidate worker set is not-ready.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use k8s_openapi::api::core::v1::Node;
use kube::runtime::reflector::Store;
use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_sandbox_pod::{
    NODE_SERVICES_NOT_READY_VALUE, NODE_SERVICES_READY_LABEL, NodeGroupPlacement,
    SSD_PLACEMENT_BLOCKED_LABEL, SSD_PLACEMENT_BLOCKED_VALUE, SandboxPodConfigValues,
    node_group_label, node_publishes_environment,
};

/// Maximum `NotReady` share (`0.5`, matching `pplx_space_api`) before warm-pool
/// readiness eviction and required `node-services-ready` affinity fail open.
const MAX_NOT_READY_NODE_SERVICES_FRACTION: f64 = 0.5;

/// Why an open warm-pool slot's host node requires eviction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum UnhealthyNodeReason {
    /// `node.spec.unschedulable == Some(true)` (draining or operator-cordoned).
    Cordoned,
    /// Kubelet `Ready != True` or `node-services-ready=false` when
    /// `node_services_ready_affinity` is enabled and within the fail-open cap.
    NotReady,
}

/// Scoped node-health parameters shared by eviction and warming promotion.
#[derive(Clone, Copy)]
pub(super) struct NodeEvictionScope<'a> {
    pub(super) node_health: &'a NodeHealthSnapshot,
    pub(super) allow_not_ready_eviction: bool,
    pub(super) placement: Option<&'a NodeGroupPlacement>,
    pub(super) required_environment: Option<&'a EnvironmentReference>,
}

impl<'a> NodeEvictionScope<'a> {
    #[cfg(test)]
    pub(super) fn unobserved(node_health: &'a NodeHealthSnapshot) -> Self {
        Self {
            node_health,
            allow_not_ready_eviction: false,
            placement: None,
            required_environment: None,
        }
    }

    pub(super) fn has_evictable_nodes(&self, pod_config: &SandboxPodConfigValues) -> bool {
        self.node_health
            .has_evictable_nodes(pod_config, self.allow_not_ready_eviction)
    }

    pub(super) fn reason(
        &self,
        node_name: &str,
        pod_config: &SandboxPodConfigValues,
    ) -> Option<UnhealthyNodeReason> {
        self.node_health.eviction_reason(
            node_name,
            pod_config,
            self.allow_not_ready_eviction,
            self.placement,
            self.required_environment,
        )
    }
}

/// Per-pass snapshot of worker-node health and readiness fail-open state.
#[derive(Debug, Default)]
pub(super) struct NodeHealthSnapshot {
    nodes_by_name: HashMap<String, Arc<Node>>,
    /// Uncordoned, untainted workers matching `base_node_selector()`, including kubelet-`NotReady`.
    eligible_workers: Vec<Arc<Node>>,
    fleet_trusts_services_signal: bool,
    fleet_trusts_not_ready_eviction: bool,
    cordoned_by_name: HashSet<String>,
}

impl NodeHealthSnapshot {
    pub(super) fn empty() -> Self {
        Self::default()
    }

    pub(super) fn capture(node_store: &Store<Node>, pod_config: &SandboxPodConfigValues) -> Self {
        let all_nodes = node_store.state();
        if all_nodes.is_empty() {
            return Self::empty();
        }

        let selector = pod_config.base_node_selector();
        // Exclude non-workers, cordoned/SSD-blocked nodes, and untolerated taints.
        let eligible_workers: Vec<Arc<Node>> = all_nodes
            .iter()
            .filter(|node| {
                selector.matches(node) && node_is_schedulable_base_worker(node, pod_config)
            })
            .cloned()
            .collect();

        let schedulable = eligible_workers
            .iter()
            .filter(|n| node_kubelet_ready(n))
            .count();
        let not_ready_services = eligible_workers
            .iter()
            .filter(|n| node_kubelet_ready(n) && node_services_not_ready(n))
            .count();
        let fleet_trusts_services_signal =
            population_within_not_ready_cap(not_ready_services, schedulable);
        let not_ready_eviction = eligible_workers
            .iter()
            .filter(|n| node_is_not_ready_for_eviction(n))
            .count();
        let fleet_trusts_not_ready_eviction = pod_config.node_services_ready_affinity
            && population_within_not_ready_cap(not_ready_eviction, eligible_workers.len());
        if pod_config.node_services_ready_affinity {
            if not_ready_services > 0 && !fleet_trusts_services_signal {
                tracing::warn!(
                    not_ready = not_ready_services,
                    schedulable,
                    "node-services-ready=false > 50% of worker fleet; failing warm-pool readiness open"
                );
            } else if not_ready_eviction > 0 && !fleet_trusts_not_ready_eviction {
                tracing::warn!(
                    not_ready = not_ready_eviction,
                    eligible = eligible_workers.len(),
                    "NotReady workers > 50% of eligible worker fleet; failing warm-pool eviction open"
                );
            }
        }

        let mut nodes_by_name = HashMap::with_capacity(all_nodes.len());
        let mut cordoned_by_name = HashSet::new();
        for node in &all_nodes {
            let Some(name) = node.metadata.name.as_deref() else {
                continue;
            };
            if node_is_cordoned(node) {
                cordoned_by_name.insert(name.to_string());
            }
            nodes_by_name.insert(name.to_string(), Arc::clone(node));
        }

        Self {
            nodes_by_name,
            eligible_workers,
            fleet_trusts_services_signal,
            fleet_trusts_not_ready_eviction,
            cordoned_by_name,
        }
    }

    pub(super) fn has_not_ready_eviction_candidates(
        &self,
        pod_config: &SandboxPodConfigValues,
    ) -> bool {
        pod_config.node_services_ready_affinity
            && self.fleet_trusts_not_ready_eviction
            && self
                .nodes_by_name
                .values()
                .any(|node| node_is_not_ready_for_eviction(node))
    }

    pub(super) fn has_evictable_nodes(
        &self,
        pod_config: &SandboxPodConfigValues,
        allow_not_ready_eviction: bool,
    ) -> bool {
        !self.cordoned_by_name.is_empty()
            || (allow_not_ready_eviction && self.has_not_ready_eviction_candidates(pod_config))
    }

    /// Eviction classification for `node_name` (`Cordoned` unconditionally;
    /// `NotReady` when affinity is active and within fleet + candidate caps).
    pub(super) fn eviction_reason(
        &self,
        node_name: &str,
        pod_config: &SandboxPodConfigValues,
        allow_not_ready_eviction: bool,
        placement: Option<&NodeGroupPlacement>,
        required_environment: Option<&EnvironmentReference>,
    ) -> Option<UnhealthyNodeReason> {
        if self.cordoned_by_name.contains(node_name) {
            return Some(UnhealthyNodeReason::Cordoned);
        }
        if !pod_config.node_services_ready_affinity
            || !allow_not_ready_eviction
            || !self.fleet_trusts_not_ready_eviction
        {
            return None;
        }
        let node = self.nodes_by_name.get(node_name)?;
        if !node_is_not_ready_for_eviction(node) {
            return None;
        }
        let candidates = self.candidate_workers(placement, required_environment);
        if candidates.is_empty() {
            return None;
        }
        let candidate_not_ready = candidates
            .iter()
            .filter(|candidate| node_is_not_ready_for_eviction(candidate))
            .count();
        if !population_within_not_ready_cap(candidate_not_ready, candidates.len()) {
            return None;
        }
        Some(UnhealthyNodeReason::NotReady)
    }

    /// Keeps `node_services_ready_affinity` enabled only while fleet and
    /// candidate `node-services-ready=false` shares stay within `<= 0.5`.
    pub(super) fn effective_pool_pod_config(
        &self,
        base: &SandboxPodConfigValues,
        placement: Option<&NodeGroupPlacement>,
        required_environment: Option<&EnvironmentReference>,
    ) -> SandboxPodConfigValues {
        let mut effective = base.clone();
        effective.node_services_ready_affinity = base.node_services_ready_affinity
            && self.trusts_services_signal_for(placement, required_environment);
        effective
    }

    fn trusts_services_signal_for(
        &self,
        placement: Option<&NodeGroupPlacement>,
        required_environment: Option<&EnvironmentReference>,
    ) -> bool {
        if !self.fleet_trusts_services_signal {
            return false;
        }
        if placement.is_none() && required_environment.is_none() {
            return true;
        }
        let schedulable_candidates: Vec<&Node> = self
            .eligible_workers
            .iter()
            .map(Arc::as_ref)
            .filter(|node| {
                node_kubelet_ready(node)
                    && node_matches_config_scope(node, placement, required_environment)
            })
            .collect();
        let not_ready = schedulable_candidates
            .iter()
            .filter(|candidate| node_services_not_ready(candidate))
            .count();
        population_within_not_ready_cap(not_ready, schedulable_candidates.len())
    }

    fn candidate_workers(
        &self,
        placement: Option<&NodeGroupPlacement>,
        required_environment: Option<&EnvironmentReference>,
    ) -> Vec<&Node> {
        self.eligible_workers
            .iter()
            .map(Arc::as_ref)
            .filter(|node| node_matches_config_scope(node, placement, required_environment))
            .collect()
    }
}

fn population_within_not_ready_cap(not_ready: usize, population: usize) -> bool {
    population > 0 && (not_ready as f64) <= MAX_NOT_READY_NODE_SERVICES_FRACTION * population as f64
}

fn node_is_schedulable_base_worker(node: &Node, pod_config: &SandboxPodConfigValues) -> bool {
    !node_is_cordoned(node)
        && (!pod_config.ssd_headroom_tier_affinity || node_not_ssd_placement_blocked(node))
        && node_allows_pooled_pod_taints(node)
}

/// Exclude untolerated `NoSchedule`/`NoExecute` taints while keeping built-in kubelet
/// readiness taints on `Ready != True` workers in `eligible_workers` for the eviction cap.
fn node_allows_pooled_pod_taints(node: &Node) -> bool {
    let kubelet_ready = node_kubelet_ready(node);
    let taints = node
        .spec
        .as_ref()
        .and_then(|s| s.taints.as_deref())
        .unwrap_or_default();
    taints.iter().all(|t| match t.effect.as_str() {
        "NoSchedule" | "NoExecute" => {
            !kubelet_ready
                && matches!(
                    t.key.as_str(),
                    "node.kubernetes.io/not-ready" | "node.kubernetes.io/unreachable"
                )
        }
        _ => true,
    })
}

fn node_is_not_ready_for_eviction(node: &Node) -> bool {
    !node_kubelet_ready(node) || node_services_not_ready(node)
}

fn node_matches_config_scope(
    node: &Node,
    placement: Option<&NodeGroupPlacement>,
    required_environment: Option<&EnvironmentReference>,
) -> bool {
    if let Some(p) = placement
        && !node_group_label(node).is_some_and(|g| p.admits_group(g))
    {
        return false;
    }
    if let Some(env) = required_environment
        && !node
            .metadata
            .labels
            .as_ref()
            .is_some_and(|l| node_publishes_environment(l, env))
    {
        return false;
    }
    true
}

/// True when `node.spec.unschedulable` is explicitly `true` (cordoned/draining).
pub(super) fn node_is_cordoned(node: &Node) -> bool {
    node.spec.as_ref().and_then(|s| s.unschedulable) == Some(true)
}

/// True when kubelet `Ready == "True"` (`NodeStatusNeverUpdated` reads as not-ready).
pub(super) fn node_kubelet_ready(node: &Node) -> bool {
    node.status
        .as_ref()
        .and_then(|s| s.conditions.as_deref())
        .is_some_and(|cs| cs.iter().any(|c| c.type_ == "Ready" && c.status == "True"))
}

/// True when `node_service_readiness` stamped `node-services-ready=false`.
pub(super) fn node_services_not_ready(node: &Node) -> bool {
    node.metadata
        .labels
        .as_ref()
        .and_then(|l| l.get(NODE_SERVICES_READY_LABEL))
        .is_some_and(|v| v == NODE_SERVICES_NOT_READY_VALUE)
}

fn node_not_ssd_placement_blocked(node: &Node) -> bool {
    node.metadata
        .labels
        .as_ref()
        .and_then(|l| l.get(SSD_PLACEMENT_BLOCKED_LABEL))
        .is_none_or(|v| v != SSD_PLACEMENT_BLOCKED_VALUE)
}
