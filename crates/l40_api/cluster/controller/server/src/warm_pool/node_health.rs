//! Worker-node health, scheduling eligibility, and network-slot headroom for a
//! warm-pool reconcile pass.
//!
//! [`NodeHealthSnapshot`] snapshots the shared `Node` and `SandboxPodView`
//! reflectors once per pass to:
//! 1. Evict unclaimed slots off `Cordoned` or `NotReady` workers.
//! 2. Fail open when `> 50%` of the fleet or a config's candidate worker set is
//!    not-ready.
//! 3. Track which workers have published, or gone without, the egress
//!    forward-rules label for [`FORWARD_RULES_LABEL_WAIT`], which decides when
//!    a config's slots move to labeled workers.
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
    SandboxPodKey, SandboxPodView, quantity_as_u64,
};
use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_sandbox_pod::{
    NODE_SERVICES_NOT_READY_VALUE, NODE_SERVICES_READY_LABEL, NodeGroupPlacement,
    SANDBOX_NETWORK_SLOTS_RESOURCE, SANDBOX_POOL_ROLE_WARM, SSD_PLACEMENT_BLOCKED_LABEL,
    SSD_PLACEMENT_BLOCKED_VALUE, SandboxPodConfigValues, node_group_label,
    node_publishes_egress_forward_rules, node_publishes_environment,
};

/// Maximum `NotReady` share (`0.5`, matching `pplx_space_control_plane`) before warm-pool
/// readiness eviction and required `node-services-ready` affinity fail open.
const MAX_NOT_READY_NODE_SERVICES_FRACTION: f64 = 0.5;

/// How long a worker's forward-rules label must be seen unchanged, on every
/// pass, before a config builds slots beyond its target to move to or from it.
pub(super) const FORWARD_RULES_LABEL_WAIT: Duration = Duration::from_secs(5 * 60);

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
    /// Whether the config's template policy has egress forward rules, so its
    /// refill builds slots only on workers that publish the forward-rules
    /// label.
    pub(super) egress_forward_rules: bool,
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
            self.egress_forward_rules,
        )
    }
}

/// Budget granted for move creates beyond a config's target, together with the
/// settled forward-rules worker names that those move Pods must target.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(super) struct MoveBudgetGrant {
    pub(super) granted: usize,
    pub(super) settled_workers: Vec<String>,
}

/// Since when each base worker has published, or gone without, the egress
/// forward-rules label, kept by the reconciler across passes. An entry starts
/// over when the label changes, a pass does not see the node, or the node has
/// a new UID. It is held in memory only, so a new controller process starts
/// every wait over.
#[derive(Debug, Default)]
pub(super) struct ForwardRulesLabelAges {
    since: HashMap<String, LabelAge>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct LabelAge {
    uid: Option<String>,
    labeled: bool,
    since: Instant,
}

impl ForwardRulesLabelAges {
    fn observe<'a>(&mut self, workers: impl IntoIterator<Item = &'a Node>, now: Instant) {
        let mut seen = HashMap::new();
        for node in workers {
            let Some(name) = node.metadata.name.clone() else {
                continue;
            };
            let uid = node.metadata.uid.clone();
            let labeled = node_has_forward_rules_label(node);
            let since = self
                .since
                .get(&name)
                .filter(|age| age.uid == uid && age.labeled == labeled)
                .map_or(now, |age| age.since);
            seen.insert(
                name,
                LabelAge {
                    uid,
                    labeled,
                    since,
                },
            );
        }
        self.since = seen;
    }

    /// Workers with the label, or without it, for the whole
    /// [`FORWARD_RULES_LABEL_WAIT`] at `now`.
    fn settled(&self, labeled: bool, now: Instant) -> HashSet<String> {
        self.since
            .iter()
            .filter(|(_, age)| {
                age.labeled == labeled
                    && now.saturating_duration_since(age.since) >= FORWARD_RULES_LABEL_WAIT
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
    /// Allowed Kubernetes node names when every required node-affinity term
    /// pins `metadata.name` via `matchFields`.
    pub(super) required_node_names: Option<Vec<String>>,
}

#[derive(Debug)]
struct WorkerSlotHeadroom {
    node: Arc<Node>,
    name: String,
    free_slots: u64,
}

#[derive(Debug, Default)]
struct SlotBudgetState {
    workers: Option<Vec<WorkerSlotHeadroom>>,
    pending_unbound: Vec<(Option<NodeGroupPlacement>, Vec<UnboundWarmingSlot>)>,
    charged_unbound_pods: HashSet<String>,
    bound_or_inactive_pods: HashSet<String>,
    /// Keys ([`pod_key`]) of the Pods whose slots were subtracted from their
    /// worker's capacity.
    counted_pods: HashSet<String>,
    /// Slots requested by each Pod outside the warm pool that had no node, by
    /// [`pod_key`].
    unbound_other_pods: HashMap<String, u64>,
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
    /// Base workers that don't publish the forward-rules label. This and the
    /// two sets below are filled by [`Self::record_forward_rules_labels`].
    unlabeled_workers: HashSet<String>,
    /// The unlabeled workers that have been so for the whole
    /// [`FORWARD_RULES_LABEL_WAIT`].
    long_unlabeled_workers: HashSet<String>,
    /// Workers that have published the label for the whole
    /// [`FORWARD_RULES_LABEL_WAIT`].
    long_labeled_workers: HashSet<String>,
    pod_store: Option<Store<SandboxPodView>>,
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

    /// Records this snapshot's base workers in `ages` at `now` and keeps which
    /// of them lack the forward-rules label and which have kept or lacked it
    /// for the whole [`FORWARD_RULES_LABEL_WAIT`].
    pub(super) fn record_forward_rules_labels(
        &mut self,
        ages: &mut ForwardRulesLabelAges,
        pod_config: &SandboxPodConfigValues,
        now: Instant,
    ) {
        let selector = pod_config.base_node_selector();
        ages.observe(
            self.captured_nodes
                .iter()
                .map(Arc::as_ref)
                .filter(|node| selector.matches(node)),
            now,
        );
        self.unlabeled_workers = ages
            .since
            .iter()
            .filter(|(_, age)| !age.labeled)
            .map(|(name, _)| name.clone())
            .collect();
        self.long_unlabeled_workers = ages.settled(false, now);
        self.long_labeled_workers = ages.settled(true, now);
    }

    /// Whether `node_name` is a base worker without the forward-rules label.
    pub(super) fn is_unlabeled_worker(&self, node_name: &str) -> bool {
        self.unlabeled_workers.contains(node_name)
    }

    /// Whether `node_name` has gone without the forward-rules label for the
    /// whole [`FORWARD_RULES_LABEL_WAIT`].
    pub(super) fn is_long_unlabeled_worker(&self, node_name: &str) -> bool {
        self.long_unlabeled_workers.contains(node_name)
    }

    /// Whether an eligible worker in `placement` publishes the forward-rules
    /// label.
    pub(super) fn has_labeled_worker(&self, placement: Option<&NodeGroupPlacement>) -> bool {
        !self.candidate_workers(placement, None, true).is_empty()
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
        let labeled_host = egress_forward_rules && node_has_forward_rules_label(node);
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
                    pod_allows_worker(pod, &w.name)
                        && node_can_schedule_pool_config(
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
        self.reserve_within_room(desired, pc, pl, req, egress_forward_rules, false)
            .map_or((desired, None), |(granted, avail, _)| {
                (granted, Some(avail))
            })
    }

    /// Reserves up to `desired` slots beyond a forward-rules config's target.
    /// They take only free network slots of workers that have published the
    /// label for the whole [`FORWARD_RULES_LABEL_WAIT`], less the slots held
    /// for Pods outside the warm pool, and return the settled worker names
    /// those move Pods must target. Empty when no worker's free network slots
    /// are known.
    pub(super) fn reserve_move_budget(
        &self,
        desired: usize,
        pc: &SandboxPodConfigValues,
        pl: Option<&NodeGroupPlacement>,
        req: Option<&EnvironmentReference>,
    ) -> MoveBudgetGrant {
        self.reserve_within_room(desired, pc, pl, req, true, true)
            .map_or_else(MoveBudgetGrant::default, |(granted, _, settled_workers)| {
                MoveBudgetGrant {
                    granted,
                    settled_workers,
                }
            })
    }

    /// Reserves up to `desired` slots from the free network slots of the
    /// workers that can schedule the config, and returns the grant, the free
    /// slots before it, and (for `for_move`) the settled candidate worker
    /// names. `None` when no worker's free network slots are known.
    fn reserve_within_room(
        &self,
        desired: usize,
        pc: &SandboxPodConfigValues,
        pl: Option<&NodeGroupPlacement>,
        req: Option<&EnvironmentReference>,
        egress_forward_rules: bool,
        for_move: bool,
    ) -> Option<(usize, u64, Vec<String>)> {
        let mut state = self.lock_budget();
        if !self.ensure_budget_initialized(&mut state, pc) {
            return None;
        }
        let held_back = if for_move {
            self.other_pod_slots(&state)
        } else {
            0
        };
        let eff = self.effective_pool_pod_config(pc, pl, req, egress_forward_rules);
        let workers = state.workers.as_mut()?;
        let mut cand: Vec<&mut WorkerSlotHeadroom> = workers
            .iter_mut()
            .filter(|w| node_can_schedule_pool_config(&w.node, &eff, pl, req, egress_forward_rules))
            .filter(|w| !for_move || self.long_labeled_workers.contains(&w.name))
            .collect();
        let avail = cand
            .iter()
            .map(|w| w.free_slots)
            .fold(0, u64::saturating_add);
        let room = avail.saturating_sub(held_back);
        let granted = usize::try_from(u64::try_from(desired).unwrap_or(u64::MAX).min(room))
            .unwrap_or(desired);
        let settled_workers = if for_move && granted > 0 {
            let mut names: Vec<String> = cand.iter().map(|w| w.name.clone()).collect();
            names.sort();
            names
        } else {
            Vec::new()
        };
        for _ in 0..granted {
            subtract_pod_slots(&mut cand, 1);
        }
        Some((granted, avail, settled_workers))
    }

    /// Network slots requested by Pods outside the warm pool that the budget
    /// did not subtract: those without a node when it was initialized, and
    /// the active ones the Pod store has gained since. Each counts once.
    fn other_pod_slots(&self, state: &SlotBudgetState) -> u64 {
        let since = self.pod_store.as_ref().map_or(0, |store| {
            store
                .state()
                .iter()
                .filter(|pod| is_active_other_pod(pod))
                .filter(|pod| {
                    let key = pod_key(pod);
                    !state.counted_pods.contains(key) && !state.unbound_other_pods.contains_key(key)
                })
                .map(|pod| pod.network_slot_request().max(1))
                .fold(0, u64::saturating_add)
        });
        state
            .unbound_other_pods
            .values()
            .copied()
            .fold(since, u64::saturating_add)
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
                state.counted_pods.insert(pod_key(pod).to_owned());
            } else if is_active_other_pod(pod) {
                state
                    .unbound_other_pods
                    .insert(pod_key(pod).to_owned(), pod.network_slot_request().max(1));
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
                    pod_allows_worker(pod, &w.name)
                        && node_can_schedule_pool_config(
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

fn pod_allows_worker(pod: &UnboundWarmingSlot, worker_name: &str) -> bool {
    pod.required_node_names
        .as_deref()
        .is_none_or(|allowed| allowed.iter().any(|name| name == worker_name))
}

fn node_has_forward_rules_label(node: &Node) -> bool {
    node.metadata
        .labels
        .as_ref()
        .is_some_and(node_publishes_egress_forward_rules)
}

/// The Pod's UID, or its name when the view has none.
fn pod_key(pod: &SandboxPodView) -> &str {
    pod.uid()
        .filter(|uid| !uid.is_empty())
        .unwrap_or_else(|| pod.name())
}

/// A Pod outside the warm pool that is neither terminal nor being deleted.
fn is_active_other_pod(pod: &SandboxPodView) -> bool {
    !pod.is_terminal()
        && !pod.is_deleting()
        && pod.label(SandboxPodKey::PoolRole) != Some(SANDBOX_POOL_ROLE_WARM)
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
