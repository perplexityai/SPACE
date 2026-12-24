//! Worker-node health, scheduling eligibility, and network-slot headroom for a
//! warm-pool reconcile pass.
//!
//! [`NodeHealthSnapshot`] snapshots the shared `Node` and `SandboxPodView`
//! reflectors once per pass to:
//! 1. Evict unclaimed slots off `Cordoned` or `NotReady` workers.
//! 2. Fail open when `> 50%` of the fleet or a config's candidate worker set is
//!    not-ready.
//! 3. Evict unclaimed slots of a config whose template policy has egress
//!    forward rules off workers that have gone without the forward-rules label
//!    for [`FORWARD_RULES_LABEL_ABSENCE_WAIT`].
//! 4. Cap warm-pool pod creation to remaining per-worker
//!    `space.pplx.net/network-slots` headroom via single-pass greedy
//!    subtraction ([`NodeHealthSnapshot::reserve_slot_budget`]) in rotated
//!    config order.

use std::cmp::Reverse;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use k8s_openapi::api::core::v1::Node;
use kube::runtime::reflector::Store;
use pplx_space_control_plane::controllers::substrate::kubernetes::{
    SandboxPodView, quantity_as_u64,
};
use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_sandbox_pod::{
    NODE_SERVICES_NOT_READY_VALUE, NODE_SERVICES_READY_LABEL, NodeGroupPlacement,
    SANDBOX_NETWORK_SLOTS_RESOURCE, SSD_PLACEMENT_BLOCKED_LABEL, SSD_PLACEMENT_BLOCKED_VALUE,
    SandboxPodConfigValues, node_group_label, node_publishes_egress_forward_rules,
    node_publishes_environment,
};

/// The network slots the pod store's live Pods request, by bound node, and
/// those of unbound Pods not being deleted.
fn pod_slot_usage(pod_store: &Store<SandboxPodView>) -> PodSlotUsage {
    let mut usage = PodSlotUsage::default();
    for pod in &pod_store.state() {
        if pod.is_terminal() {
            continue;
        }
        let slots = pod.network_slot_request().max(1);
        match pod.node_name().filter(|n| !n.is_empty()) {
            Some(node_name) => {
                let used = usage.used_by_node.entry(node_name.to_string()).or_insert(0);
                *used = used.saturating_add(slots);
            }
            None if !pod.is_deleting() => {
                usage.unbound = usage.unbound.saturating_add(slots);
            }
            None => {}
        }
    }
    usage
}

/// Maximum `NotReady` share (`0.5`, matching `pplx_space_control_plane`) before warm-pool
/// readiness eviction and required `node-services-ready` affinity fail open.
const MAX_NOT_READY_NODE_SERVICES_FRACTION: f64 = 0.5;

/// How long a worker must be seen without the egress forward-rules label, on
/// every pass, before the slots of a forward-rules config on it are evicted.
pub(super) const FORWARD_RULES_LABEL_ABSENCE_WAIT: Duration = Duration::from_secs(5 * 60);

/// Most slots one config evicts off workers without the forward-rules label
/// in one pass.
pub(super) const MAX_UNLABELED_NODE_EVICTIONS_PER_CONFIG: usize = 2;

/// Why an open warm-pool slot's host node requires eviction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum UnhealthyNodeReason {
    /// `node.spec.unschedulable == Some(true)` (draining or operator-cordoned).
    Cordoned,
    /// Kubelet `Ready != True` or `node-services-ready=false` when
    /// `node_services_ready_affinity` is enabled and within the fail-open cap.
    NotReady,
    /// The worker has gone without the egress forward-rules label for
    /// [`FORWARD_RULES_LABEL_ABSENCE_WAIT`] while the config's template policy
    /// has forward rules.
    ForwardRulesLabelMissing,
}

/// Scoped node-health parameters shared by eviction and warming promotion.
#[derive(Clone, Copy)]
pub(super) struct NodeEvictionScope<'a> {
    pub(super) node_health: &'a NodeHealthSnapshot,
    pub(super) allow_not_ready_eviction: bool,
    pub(super) placement: Option<&'a NodeGroupPlacement>,
    pub(super) required_environment: Option<&'a EnvironmentReference>,
    /// Whether the config's template policy has egress forward rules, so its
    /// candidate workers are only those that publish the forward-rules label.
    pub(super) egress_forward_rules: bool,
    /// Whether slots may be evicted off workers without the forward-rules
    /// label: the policy has forward rules and the config's placement and
    /// environment were read this pass.
    pub(super) allow_unlabeled_eviction: bool,
}

impl<'a> NodeEvictionScope<'a> {
    #[cfg(test)]
    pub(super) fn unobserved(node_health: &'a NodeHealthSnapshot) -> Self {
        Self {
            node_health,
            allow_not_ready_eviction: false,
            placement: None,
            required_environment: None,
            egress_forward_rules: false,
            allow_unlabeled_eviction: false,
        }
    }

    pub(super) fn has_evictable_nodes(&self, pod_config: &SandboxPodConfigValues) -> bool {
        self.node_health
            .has_evictable_nodes(pod_config, self.allow_not_ready_eviction)
            || (self.allow_unlabeled_eviction
                && self.node_health.has_unlabeled_eviction_candidates())
    }

    /// Takes how many open slots this config may evict this pass off workers
    /// that have gone without the forward-rules label for
    /// [`FORWARD_RULES_LABEL_ABSENCE_WAIT`]: at most
    /// [`MAX_UNLABELED_NODE_EVICTIONS_PER_CONFIG`], and no more than the free
    /// network slots on ready, schedulable workers in the config's scope that
    /// publish the label, less what other configs took this pass, so the
    /// refill can rebuild each one. What the budget doesn't spend goes back
    /// when it's dropped.
    pub(super) fn take_unlabeled_eviction_budget(
        &self,
        pod_config: &SandboxPodConfigValues,
    ) -> UnlabeledEvictionBudget<'a> {
        if !self.allow_unlabeled_eviction || !self.node_health.has_unlabeled_eviction_candidates() {
            return UnlabeledEvictionBudget::none();
        }
        let left = self.node_health.take_labeled_rebuild_room(
            pod_config,
            self.placement,
            self.required_environment,
            MAX_UNLABELED_NODE_EVICTIONS_PER_CONFIG,
        );
        UnlabeledEvictionBudget {
            node_health: Some(self.node_health),
            left,
        }
    }

    /// Whether this pass already builds no slots: the pod cache is marked
    /// cold or the worker slot budget is incomplete.
    pub(super) fn pass_refills_blocked(&self) -> bool {
        self.node_health.is_pod_cache_cold() || self.node_health.is_budget_incomplete()
    }

    /// Whether `node_name` has gone without the forward-rules label for
    /// [`FORWARD_RULES_LABEL_ABSENCE_WAIT`].
    pub(super) fn is_long_unlabeled(&self, node_name: &str) -> bool {
        self.node_health.is_long_unlabeled_worker(node_name)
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
            self.egress_forward_rules,
        )
    }
}

/// The evictions one config may still make off long-unlabeled workers this
/// pass. Dropping it gives what it didn't spend back to the pass's shared
/// labeled-worker room.
pub(super) struct UnlabeledEvictionBudget<'a> {
    node_health: Option<&'a NodeHealthSnapshot>,
    left: usize,
}

impl UnlabeledEvictionBudget<'_> {
    /// A budget of zero that holds no room.
    pub(super) fn none() -> Self {
        Self {
            node_health: None,
            left: 0,
        }
    }

    pub(super) fn left(&self) -> usize {
        self.left
    }

    /// Charges one eviction to the budget.
    pub(super) fn spend(&mut self) {
        self.left = self.left.saturating_sub(1);
    }

    /// Returns one charged eviction that fenced nothing.
    pub(super) fn refund(&mut self) {
        self.left = self.left.saturating_add(1);
    }
}

impl Drop for UnlabeledEvictionBudget<'_> {
    fn drop(&mut self) {
        if let Some(node_health) = self.node_health {
            node_health.give_back_labeled_rebuild_room(self.left);
        }
    }
}

/// When each base worker was first seen without the egress forward-rules
/// label, kept by the reconciler across passes. The entry is dropped when a
/// pass sees the label, does not see the node, or sees a new node UID under
/// the same name, so the wait restarts. It is held in memory only: a new
/// controller process starts with no entries and waits the full
/// [`FORWARD_RULES_LABEL_ABSENCE_WAIT`] again.
#[derive(Debug, Default)]
pub(super) struct ForwardRulesLabelAbsence {
    since: HashMap<String, (Option<String>, Instant)>,
}

impl ForwardRulesLabelAbsence {
    /// Records `workers` as observed at `now` and returns the names of those
    /// that have been without the label on every pass for at least
    /// [`FORWARD_RULES_LABEL_ABSENCE_WAIT`].
    fn observe<'a>(
        &mut self,
        workers: impl IntoIterator<Item = &'a Node>,
        now: Instant,
    ) -> HashSet<String> {
        let mut seen = HashMap::new();
        for node in workers {
            let Some(name) = node.metadata.name.as_deref() else {
                continue;
            };
            let labeled = node
                .metadata
                .labels
                .as_ref()
                .is_some_and(node_publishes_egress_forward_rules);
            if labeled {
                continue;
            }
            let uid = node.metadata.uid.clone();
            let since = match self.since.get(name) {
                Some((known_uid, since)) if *known_uid == uid => *since,
                _ => now,
            };
            seen.insert(name.to_string(), (uid, since));
        }
        self.since = seen;
        self.since
            .iter()
            .filter(|(_, (_, since))| {
                now.saturating_duration_since(*since) >= FORWARD_RULES_LABEL_ABSENCE_WAIT
            })
            .map(|(name, _)| name.clone())
            .collect()
    }
}

/// Surviving `warming` pod without `k8s_node_name` in Postgres observed during a pass.
#[derive(Debug, Clone)]
pub(super) struct UnboundWarmingSlot {
    pub(super) pod_name: String,
    pub(super) requested_slots: u64,
    pub(super) required_environment: Option<EnvironmentReference>,
    /// Whether the rendered pod carries a required `node-services-ready`
    /// affinity term, narrowing its candidate workers even if fail-open later
    /// engages on a subsequent pass.
    pub(super) requires_node_services_ready: bool,
    /// True when placement or required-environment scope couldn't be resolved
    /// for an unbound pod; conservatively reserves headroom across every worker
    /// instead of freezing peer configs via `budget_incomplete`.
    pub(super) unscoped: bool,
    /// Whether the rendered pod requires the egress forward-rules node label,
    /// narrowing its candidate workers to nodes that publish it.
    pub(super) requires_egress_forward_rules: bool,
}

#[derive(Debug)]
struct WorkerSlotHeadroom {
    node: Arc<Node>,
    name: String,
    free_slots: u64,
}

/// Network slots each node's Pods request, and those of unbound Pods not
/// being deleted, read from the pod store once per pass.
#[derive(Debug, Default)]
struct PodSlotUsage {
    used_by_node: HashMap<String, u64>,
    unbound: u64,
}

/// The pass's labeled-worker room for evictions off long-unlabeled workers:
/// the pod store's usage, read on first use, and the room configs have taken.
#[derive(Debug, Default)]
struct LabeledRoomState {
    usage: Option<PodSlotUsage>,
    reserved: u64,
}

#[derive(Debug, Default)]
struct SlotBudgetState {
    workers: Option<Vec<WorkerSlotHeadroom>>,
    pending_unbound: Vec<(Option<NodeGroupPlacement>, Vec<UnboundWarmingSlot>)>,
    charged_unbound_pods: HashSet<String>,
    bound_or_inactive_pods: HashSet<String>,
}

/// Per-pass worker-node eviction snapshot paired with single-pass per-worker
/// `space.pplx.net/network-slots` headroom subtraction.
#[derive(Default)]
pub(super) struct NodeHealthSnapshot {
    captured_nodes: Arc<[Arc<Node>]>,
    nodes_by_name: HashMap<String, Arc<Node>>,
    eligible_workers: Vec<Arc<Node>>,
    fleet_trusts_services_signal: bool,
    fleet_trusts_not_ready_eviction: bool,
    cordoned_by_name: HashSet<String>,
    /// Base workers without the forward-rules label for at least
    /// [`FORWARD_RULES_LABEL_ABSENCE_WAIT`], set by
    /// [`Self::record_forward_rules_label_absence`].
    long_unlabeled_workers: HashSet<String>,
    pod_store: Option<Store<SandboxPodView>>,
    labeled_room: Mutex<LabeledRoomState>,
    budget_state: Mutex<SlotBudgetState>,
    budget_incomplete: AtomicBool,
    pod_cache_cold: AtomicBool,
}

impl NodeHealthSnapshot {
    fn lock_budget(&self) -> std::sync::MutexGuard<'_, SlotBudgetState> {
        self.budget_state.lock().expect("budget poisoned")
    }

    #[cfg(test)]
    pub(super) fn empty() -> Self {
        Self::default()
    }

    pub(super) fn capture(
        node_store: &Store<Node>,
        pod_store: &Store<SandboxPodView>,
        pod_config: &SandboxPodConfigValues,
    ) -> Self {
        let pod_store = Some(pod_store.clone());
        let captured_nodes: Arc<[Arc<Node>]> = node_store.state().into();
        if captured_nodes.is_empty() {
            return Self {
                pod_store,
                ..Self::default()
            };
        }

        let selector = pod_config.base_node_selector();
        // Exclude non-workers, cordoned/SSD-blocked nodes, and untolerated taints.
        let eligible_workers: Vec<Arc<Node>> = captured_nodes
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

        let mut nodes_by_name = HashMap::with_capacity(captured_nodes.len());
        let mut cordoned_by_name = HashSet::new();
        for node in captured_nodes.iter() {
            let Some(name) = node.metadata.name.as_deref() else {
                continue;
            };
            if node_is_cordoned(node) {
                cordoned_by_name.insert(name.to_string());
            }
            nodes_by_name.insert(name.to_string(), Arc::clone(node));
        }

        Self {
            captured_nodes,
            nodes_by_name,
            eligible_workers,
            fleet_trusts_services_signal,
            fleet_trusts_not_ready_eviction,
            cordoned_by_name,
            pod_store,
            ..Self::default()
        }
    }

    /// Records this snapshot's base workers in `absence` at `now` and keeps
    /// the ones that have been without the forward-rules label for at least
    /// [`FORWARD_RULES_LABEL_ABSENCE_WAIT`].
    pub(super) fn record_forward_rules_label_absence(
        &mut self,
        absence: &mut ForwardRulesLabelAbsence,
        pod_config: &SandboxPodConfigValues,
        now: Instant,
    ) {
        let selector = pod_config.base_node_selector();
        self.long_unlabeled_workers = absence.observe(
            self.captured_nodes
                .iter()
                .map(Arc::as_ref)
                .filter(|node| selector.matches(node)),
            now,
        );
    }

    /// Whether a worker has gone without the forward-rules label for
    /// [`FORWARD_RULES_LABEL_ABSENCE_WAIT`] while some eligible worker
    /// publishes it. Without both, no slot can move off an unlabeled worker,
    /// so the pass skips the reads and the eviction for it.
    pub(super) fn has_unlabeled_eviction_candidates(&self) -> bool {
        !self.long_unlabeled_workers.is_empty()
            && self.eligible_workers.iter().any(|node| {
                node.metadata
                    .labels
                    .as_ref()
                    .is_some_and(node_publishes_egress_forward_rules)
            })
    }

    /// Whether `node_name` has gone without the forward-rules label for
    /// [`FORWARD_RULES_LABEL_ABSENCE_WAIT`].
    pub(super) fn is_long_unlabeled_worker(&self, node_name: &str) -> bool {
        self.long_unlabeled_workers.contains(node_name)
    }

    /// Takes up to `most` of [`Self::labeled_rebuild_room`] not yet taken
    /// this pass, in one step under the pass's lock, so configs reconciling
    /// in parallel can't take the same room. The taken count is one for all
    /// labeled workers, whatever each config's scope: a config may get less
    /// than its own scope has free, never more.
    fn take_labeled_rebuild_room(
        &self,
        pod_config: &SandboxPodConfigValues,
        placement: Option<&NodeGroupPlacement>,
        required_environment: Option<&EnvironmentReference>,
        most: usize,
    ) -> usize {
        let mut state = self.labeled_room.lock().expect("labeled room poisoned");
        let room =
            self.labeled_rebuild_room(&mut state, pod_config, placement, required_environment);
        let taken = usize::try_from(room.saturating_sub(state.reserved))
            .unwrap_or(usize::MAX)
            .min(most);
        state.reserved = state
            .reserved
            .saturating_add(u64::try_from(taken).unwrap_or(u64::MAX));
        taken
    }

    fn give_back_labeled_rebuild_room(&self, unspent: usize) {
        let mut state = self.labeled_room.lock().expect("labeled room poisoned");
        state.reserved = state
            .reserved
            .saturating_sub(u64::try_from(unspent).unwrap_or(u64::MAX));
    }

    /// Free `space.pplx.net/network-slots` on ready, schedulable workers in
    /// the given scope that publish the forward-rules label: each worker's
    /// capacity less the Pods bound to it, less every unbound Pod not being
    /// deleted. `0` with no such worker; unbounded when no worker advertises
    /// network slots, as the slot budget is.
    ///
    /// Every unbound Pod is subtracted, whichever scope it belongs to and
    /// whether or not it requires the label, so the room is a low estimate: it
    /// can only keep a slot that could have moved, never retire one the
    /// refill can't rebuild.
    fn labeled_rebuild_room(
        &self,
        state: &mut LabeledRoomState,
        pod_config: &SandboxPodConfigValues,
        placement: Option<&NodeGroupPlacement>,
        required_environment: Option<&EnvironmentReference>,
    ) -> u64 {
        let eff = self.effective_pool_pod_config(pod_config, placement, required_environment, true);
        let candidates: Vec<&Arc<Node>> = self
            .eligible_workers
            .iter()
            .filter(|node| {
                node_can_schedule_pool_config(node, &eff, placement, required_environment, true)
            })
            .collect();
        if candidates.is_empty() {
            return 0;
        }
        let selector = pod_config.base_node_selector();
        let Some(pod_store) = self.pod_store.as_ref().filter(|_| {
            self.captured_nodes
                .iter()
                .any(|n| selector.matches(n) && node_network_slot_capacity(n).is_some())
        }) else {
            return u64::MAX;
        };
        let usage = state.usage.get_or_insert_with(|| pod_slot_usage(pod_store));
        candidates
            .iter()
            .map(|node| {
                let used = node
                    .metadata
                    .name
                    .as_deref()
                    .and_then(|name| usage.used_by_node.get(name))
                    .copied()
                    .unwrap_or(0);
                node_network_slot_capacity(node)
                    .unwrap_or(0)
                    .saturating_sub(used)
            })
            .fold(0, u64::saturating_add)
            .saturating_sub(usage.unbound)
    }

    pub(super) fn mark_budget_incomplete(&self) {
        self.budget_incomplete.store(true, Ordering::Release);
    }

    pub(super) fn is_budget_incomplete(&self) -> bool {
        self.budget_incomplete.load(Ordering::Acquire)
    }

    pub(super) fn mark_pod_cache_cold(&self) {
        self.pod_cache_cold.store(true, Ordering::Release);
    }

    pub(super) fn is_pod_cache_cold(&self) -> bool {
        self.pod_cache_cold.load(Ordering::Acquire)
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
        egress_forward_rules: bool,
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
        if !self.scope_within_not_ready_cap(placement, required_environment, false) {
            return None;
        }
        // For a forward-rules config judging a host that publishes the label,
        // the labeled workers in scope must also be within the cap.
        let labeled_host = egress_forward_rules
            && node
                .metadata
                .labels
                .as_ref()
                .is_some_and(node_publishes_egress_forward_rules);
        if labeled_host && !self.scope_within_not_ready_cap(placement, required_environment, true) {
            return None;
        }
        Some(UnhealthyNodeReason::NotReady)
    }

    /// Whether the candidate workers in scope, or only those that publish
    /// the forward-rules label, are non-empty and within the NotReady cap.
    fn scope_within_not_ready_cap(
        &self,
        placement: Option<&NodeGroupPlacement>,
        required_environment: Option<&EnvironmentReference>,
        labeled_only: bool,
    ) -> bool {
        let candidates = self.candidate_workers(placement, required_environment, labeled_only);
        let not_ready = candidates
            .iter()
            .filter(|candidate| node_is_not_ready_for_eviction(candidate))
            .count();
        population_within_not_ready_cap(not_ready, candidates.len())
    }

    /// Keeps `node_services_ready_affinity` enabled only while fleet and
    /// candidate `node-services-ready=false` shares stay within `<= 0.5`.
    pub(super) fn effective_pool_pod_config(
        &self,
        base: &SandboxPodConfigValues,
        placement: Option<&NodeGroupPlacement>,
        required_environment: Option<&EnvironmentReference>,
        egress_forward_rules: bool,
    ) -> SandboxPodConfigValues {
        let mut effective = base.clone();
        effective.node_services_ready_affinity = base.node_services_ready_affinity
            && self.trusts_services_signal_for(
                placement,
                required_environment,
                egress_forward_rules,
            );
        effective
    }

    fn trusts_services_signal_for(
        &self,
        placement: Option<&NodeGroupPlacement>,
        required_environment: Option<&EnvironmentReference>,
        egress_forward_rules: bool,
    ) -> bool {
        if !self.fleet_trusts_services_signal {
            return false;
        }
        if placement.is_none() && required_environment.is_none() && !egress_forward_rules {
            return true;
        }
        let schedulable_candidates: Vec<&Node> = self
            .eligible_workers
            .iter()
            .map(Arc::as_ref)
            .filter(|node| {
                node_kubelet_ready(node)
                    && node_matches_config_scope(
                        node,
                        placement,
                        required_environment,
                        egress_forward_rules,
                    )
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
        egress_forward_rules: bool,
    ) -> Vec<&Node> {
        self.eligible_workers
            .iter()
            .map(Arc::as_ref)
            .filter(|node| {
                node_matches_config_scope(
                    node,
                    placement,
                    required_environment,
                    egress_forward_rules,
                )
            })
            .collect()
    }

    pub(super) fn tracks_slot_budget(&self) -> bool {
        self.pod_store.is_some()
    }

    /// Queue surviving unbound warming pods before `finalize_pass_creates`
    /// initializes worker headroom so post-observation budget initialization
    /// reconciles them against a single `pod_store` snapshot.
    pub(super) fn charge_unbound_warming_pods(
        &self,
        pods: &[UnboundWarmingSlot],
        placement: Option<&NodeGroupPlacement>,
    ) {
        if pods.is_empty() || !self.tracks_slot_budget() {
            return;
        }
        let mut state = self.lock_budget();
        debug_assert!(
            state.workers.is_none(),
            "unbound warming slots must be queued before worker headroom is initialized"
        );
        state
            .pending_unbound
            .push((placement.cloned(), pods.to_vec()));
    }

    fn apply_unbound_warming_pods(
        &self,
        state: &mut SlotBudgetState,
        pods: &[UnboundWarmingSlot],
        pod_config: &SandboxPodConfigValues,
        placement: Option<&NodeGroupPlacement>,
    ) {
        for pod in pods {
            if pod.pod_name.is_empty()
                || state.bound_or_inactive_pods.contains(&pod.pod_name)
                || !state.charged_unbound_pods.insert(pod.pod_name.clone())
            {
                continue;
            }
            let req_slots = pod.requested_slots.max(1);
            let workers = state
                .workers
                .as_mut()
                .expect("initialized before apply_unbound_warming_pods");
            if pod.unscoped {
                for worker in workers.iter_mut() {
                    worker.free_slots = worker.free_slots.saturating_sub(req_slots);
                }
                continue;
            }
            let req_env = pod.required_environment.as_ref();
            let mut eff = pod_config.clone();
            eff.node_services_ready_affinity = pod.requires_node_services_ready;
            let mut cand: Vec<&mut WorkerSlotHeadroom> = workers
                .iter_mut()
                .filter(|w| {
                    node_can_schedule_pool_config(
                        &w.node,
                        &eff,
                        placement,
                        req_env,
                        pod.requires_egress_forward_rules,
                    )
                })
                .collect();
            subtract_pod_slots(&mut cand, req_slots);
        }
    }

    #[cfg(test)]
    pub(super) fn available_network_slots(
        &self,
        pc: &SandboxPodConfigValues,
        pl: Option<&NodeGroupPlacement>,
        req: Option<&EnvironmentReference>,
    ) -> Option<u64> {
        self.reserve_slot_budget(0, pc, pl, req, false).1
    }

    /// Greedily subtract up to `desired` `space.pplx.net/network-slots` across
    /// matching candidate workers, returning `(granted, available_before)` (with
    /// `None` failing open when no base-matching node advertises `network-slots`).
    /// With `egress_forward_rules`, only workers that publish the forward-rules
    /// label are candidates.
    ///
    /// Intentional design: warm-pool slots are best-effort pre-warmed inventory
    /// reconciled every `5s` (misses fall back to cold create). Single-pass greedy
    /// subtraction from the freest candidate worker paired with `5s`
    /// `config_reconcile_cursor` rotation bounds `Pending` pod over-creation
    /// without multi-commodity max-flow, per-attempt refund guards, or same-tick
    /// retry waves.
    pub(super) fn reserve_slot_budget(
        &self,
        desired: usize,
        pc: &SandboxPodConfigValues,
        pl: Option<&NodeGroupPlacement>,
        req: Option<&EnvironmentReference>,
        egress_forward_rules: bool,
    ) -> (usize, Option<u64>) {
        let mut state = self.lock_budget();
        if !self.ensure_budget_initialized(&mut state, pc) {
            return (desired, None);
        }
        let eff = self.effective_pool_pod_config(pc, pl, req, egress_forward_rules);
        let workers = state
            .workers
            .as_mut()
            .expect("initialized by ensure_budget_initialized");
        let mut cand: Vec<&mut WorkerSlotHeadroom> = workers
            .iter_mut()
            .filter(|w| node_can_schedule_pool_config(&w.node, &eff, pl, req, egress_forward_rules))
            .collect();
        let avail = cand
            .iter()
            .map(|w| w.free_slots)
            .fold(0, u64::saturating_add);
        let granted = usize::try_from(u64::try_from(desired).unwrap_or(u64::MAX).min(avail))
            .unwrap_or(desired);
        for _ in 0..granted {
            subtract_pod_slots(&mut cand, 1);
        }
        (granted, Some(avail))
    }

    fn ensure_budget_initialized(
        &self,
        state: &mut SlotBudgetState,
        pc: &SandboxPodConfigValues,
    ) -> bool {
        let Some(pod_store) = self.pod_store.as_ref() else {
            return false;
        };
        let sel = pc.base_node_selector();
        if !self
            .captured_nodes
            .iter()
            .any(|n| sel.matches(n) && node_network_slot_capacity(n).is_some())
        {
            return false;
        }
        if state.workers.is_some() {
            return true;
        }
        let mut used_by_node: HashMap<&str, u64> = HashMap::new();
        let pods = pod_store.state();
        for pod in &pods {
            let has_node = pod.node_name().is_some_and(|n| !n.is_empty());
            if !pod.name().is_empty() && (has_node || pod.is_deleting() || pod.is_terminal()) {
                state.bound_or_inactive_pods.insert(pod.name().to_owned());
            }
            if !pod.is_terminal()
                && let Some(node_name) = pod.node_name().filter(|n| !n.is_empty())
            {
                let used = used_by_node.entry(node_name).or_insert(0);
                *used = used.saturating_add(pod.network_slot_request().max(1));
            }
        }
        state.workers = Some(
            schedulable_ready_workers(&self.captured_nodes, pc)
                .into_iter()
                .filter_map(|node| {
                    let name = node.metadata.name.as_deref()?.to_owned();
                    let free_slots = node_network_slot_capacity(node)
                        .unwrap_or(0)
                        .saturating_sub(used_by_node.get(name.as_str()).copied().unwrap_or(0));
                    Some(WorkerSlotHeadroom {
                        node: Arc::clone(node),
                        name,
                        free_slots,
                    })
                })
                .collect(),
        );
        let mut pending: Vec<_> = std::mem::take(&mut state.pending_unbound)
            .into_iter()
            .flat_map(|(pl, pods)| pods.into_iter().map(move |pod| (pl.clone(), pod)))
            .collect();
        pending.sort_by(|(pl_a, a), (pl_b, b)| {
            (
                self.unbound_replay_key(state, a, pc, pl_a.as_ref()),
                &a.pod_name,
            )
                .cmp(&(
                    self.unbound_replay_key(state, b, pc, pl_b.as_ref()),
                    &b.pod_name,
                ))
        });
        for (placement, pod) in pending {
            self.apply_unbound_warming_pods(
                state,
                std::slice::from_ref(&pod),
                pc,
                placement.as_ref(),
            );
        }
        true
    }

    fn unbound_replay_key(
        &self,
        state: &SlotBudgetState,
        pod: &UnboundWarmingSlot,
        pc: &SandboxPodConfigValues,
        pl: Option<&NodeGroupPlacement>,
    ) -> usize {
        if pod.unscoped {
            return 0;
        }
        let req = pod.required_environment.as_ref();
        let mut eff = pc.clone();
        eff.node_services_ready_affinity = pod.requires_node_services_ready;
        1 + state.workers.as_ref().map_or(0, |ws| {
            ws.iter()
                .filter(|w| {
                    node_can_schedule_pool_config(
                        &w.node,
                        &eff,
                        pl,
                        req,
                        pod.requires_egress_forward_rules,
                    )
                })
                .count()
        })
    }
}

fn pick_freest<'a, 'b>(
    cand: &'a mut [&'b mut WorkerSlotHeadroom],
    min_slots: u64,
) -> Option<&'a mut &'b mut WorkerSlotHeadroom> {
    cand.iter_mut()
        .filter(|w| w.free_slots >= min_slots)
        .min_by(|a, b| {
            (Reverse(a.free_slots), a.name.as_str()).cmp(&(Reverse(b.free_slots), b.name.as_str()))
        })
}

fn subtract_pod_slots(cand: &mut [&mut WorkerSlotHeadroom], slots: u64) {
    if let Some(worker) = pick_freest(cand, slots) {
        worker.free_slots -= slots;
        return;
    }
    let mut rem = slots;
    while rem > 0
        && let Some(worker) = pick_freest(cand, 1)
    {
        let take = worker.free_slots.min(rem);
        worker.free_slots -= take;
        rem -= take;
    }
}

fn schedulable_ready_workers<'a>(
    all_nodes: &'a [Arc<Node>],
    pc: &SandboxPodConfigValues,
) -> Vec<&'a Arc<Node>> {
    let sel = pc.base_node_selector();
    let mut workers: Vec<&Arc<Node>> = all_nodes
        .iter()
        .filter(|n| {
            sel.matches(n) && node_is_schedulable_base_worker(n, pc) && node_kubelet_ready(n)
        })
        .collect();
    workers.sort_by(|l, r| l.metadata.name.cmp(&r.metadata.name));
    workers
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
    egress_forward_rules: bool,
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
    !egress_forward_rules
        || node
            .metadata
            .labels
            .as_ref()
            .is_some_and(node_publishes_egress_forward_rules)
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

fn node_can_schedule_pool_config(
    node: &Node,
    eff: &SandboxPodConfigValues,
    pl: Option<&NodeGroupPlacement>,
    req: Option<&EnvironmentReference>,
    egress_forward_rules: bool,
) -> bool {
    node_is_schedulable_base_worker(node, eff)
        && node_kubelet_ready(node)
        && (!eff.node_services_ready_affinity || !node_services_not_ready(node))
        && node_matches_config_scope(node, pl, req, egress_forward_rules)
}

/// Allocatable `space.pplx.net/network-slots` on `node` (`Some(0)` when
/// `status.allocatable` omits a resource present in `status.capacity`), falling
/// back to `status.capacity` when `status.allocatable` is absent, or `None`
/// when unadvertised/invalid.
fn node_network_slot_capacity(node: &Node) -> Option<u64> {
    let st = node.status.as_ref()?;
    let key = SANDBOX_NETWORK_SLOTS_RESOURCE;
    let cap = st
        .capacity
        .as_ref()
        .and_then(|c| c.get(key))
        .and_then(quantity_as_u64);
    match st.allocatable.as_ref() {
        Some(alloc) => alloc.get(key).map_or(cap.map(|_| 0), quantity_as_u64),
        None => cap,
    }
}
